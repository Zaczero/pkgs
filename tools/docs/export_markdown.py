"""Publish Markdown alternatives from the rendered documentation content."""

from __future__ import annotations

import gzip
import subprocess
import xml.etree.ElementTree as ET
from html import escape, unescape
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin

from bs4 import BeautifulSoup
from markdownify import MarkdownConverter

if TYPE_CHECKING:
    from bs4 import Tag
    from jinja2 import Environment
    from properdocs.config.defaults import ProperDocsConfig
    from properdocs.structure.files import Files
    from properdocs.structure.pages import Page

_PAGE_SOURCES: dict[str, Path] = {}
_NAV: Any = None


def on_nav(nav: Any, *, config: ProperDocsConfig, files: Files) -> Any:
    global _NAV
    _NAV = nav
    return nav


def _markdown_path(page: Page) -> str:
    return f'{page.url.rstrip("/") or "index"}.md'


def _code_language(element: Tag) -> str:
    for node in (element, element.parent, element.find('code')):
        if node is not None:
            for name in node.get('class', []):
                if name.startswith('language-'):
                    return name.removeprefix('language-')
    return ''


class _DocumentationConverter(MarkdownConverter):
    def convert_code(self, el, text, parent_tags):
        if 'td' in parent_tags or 'th' in parent_tags:
            text = text.replace('|', r'\|')
        return super().convert_code(el, text, parent_tags)


def _format_entry(page: Page, site_url: str) -> str:
    destination = _markdown_path(page)
    title = unescape(str(page.title))
    description = unescape(str(page.meta.get('description', ''))).strip()
    url = urljoin(site_url, destination)
    return f'- [{title}]({url}): {description}' if description else f'- [{title}]({url})'


def _collect_section_pages(items: list[Any], out: list[Page]) -> None:
    for item in items:
        if getattr(item, 'is_page', False):
            out.append(item)
        elif getattr(item, 'is_section', False):
            _collect_section_pages(item.children, out)


def on_env(
    env: Environment,
    *,
    config: ProperDocsConfig,
    files: Files,
) -> Environment:
    _PAGE_SOURCES.clear()
    docs_dir = Path(config.docs_dir).resolve()
    for file in files.documentation_pages():
        page = file.page
        if page is None or not page.content:
            continue
        source = docs_dir / file.src_path
        if source.is_file():
            _PAGE_SOURCES[page.canonical_url] = source

    index = [
        f'# {config.site_name}',
        '',
        f'> {config.site_description}',
    ]
    emitted: set[str] = set()

    if _NAV is not None:
        top_pages: list[Page] = []
        sections: list[tuple[str, list[Page]]] = []
        for item in _NAV.items:
            if getattr(item, 'is_page', False) and item.content:
                top_pages.append(item)
            elif getattr(item, 'is_section', False):
                pages: list[Page] = []
                _collect_section_pages(item.children, pages)
                pages = [p for p in pages if p.content]
                if pages:
                    sections.append((unescape(str(item.title)), pages))
        if top_pages:
            index.extend(['', '## Overview', ''])
            for page in top_pages:
                index.append(_format_entry(page, config.site_url))
                emitted.add(page.url)
        for heading, pages in sections:
            index.extend(['', f'## {heading}', ''])
            for page in pages:
                index.append(_format_entry(page, config.site_url))
                emitted.add(page.url)

    remaining = [
        file.page
        for file in files.documentation_pages()
        if file.page is not None and file.page.content and file.page.url not in emitted
    ]
    if remaining:
        index.extend(['', '## Documentation', ''])
        index.extend(_format_entry(page, config.site_url) for page in remaining)

    destination = Path(config.site_dir) / 'llms.txt'
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text('\n'.join(index) + '\n', encoding='utf-8')
    return env


def _git_lastmod(path: Path) -> str | None:
    result = subprocess.run(
        ['git', 'log', '-1', '--format=%cI', '--', str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    stamp = result.stdout.strip()
    return stamp or None


def on_post_build(*, config: ProperDocsConfig) -> None:
    sitemap = Path(config.site_dir) / 'sitemap.xml'
    if not sitemap.is_file():
        return
    ns = 'http://www.sitemaps.org/schemas/sitemap/0.9'
    ET.register_namespace('', ns)
    tree = ET.parse(sitemap)  # ruff: ignore[suspicious-xml-element-tree-usage] — locally generated sitemap.xml
    root = tree.getroot()
    for url_el in root.findall(f'{{{ns}}}url'):
        loc_el = url_el.find(f'{{{ns}}}loc')
        lastmod_el = url_el.find(f'{{{ns}}}lastmod')
        if loc_el is None or lastmod_el is None:
            continue
        source = _PAGE_SOURCES.get((loc_el.text or '').strip())
        stamp = _git_lastmod(source) if source is not None else None
        if stamp is not None:
            lastmod_el.text = stamp
        else:
            url_el.remove(lastmod_el)
    xml_bytes = ET.tostring(root, encoding='utf-8', xml_declaration=True) + b'\n'
    sitemap.write_bytes(xml_bytes)
    sitemap_gz = sitemap.with_suffix('.xml.gz')
    if sitemap_gz.is_file():
        sitemap_gz.write_bytes(gzip.compress(xml_bytes, mtime=0))


def on_post_page(output: str, *, page: Page, config: ProperDocsConfig) -> str:
    soup = BeautifulSoup(output, 'html.parser')
    article = soup.select_one('article.md-content__inner')
    if article is None:
        raise ValueError(f'Missing documentation article: {page.url}')
    for image in article.select('img[src$="#only-dark"]'):
        image.decompose()
    for image in article.select('img[src$="#only-light"]'):
        image['src'] = image['src'].removesuffix('#only-light')
    for tabs in article.select('.tabbed-set'):
        labels = tabs.select(':scope > .tabbed-labels > label')
        blocks = tabs.select(':scope > .tabbed-content > .tabbed-block')
        for label, block in zip(labels, blocks, strict=True):
            title = soup.new_tag('p')
            strong = soup.new_tag('strong')
            strong.string = label.get_text(' ', strip=True)
            title.append(strong)
            block.insert(0, title)
        for labels_container in tabs.select(':scope > .tabbed-labels'):
            labels_container.decompose()
    for element in article.select(
        '.headerlink, .doc-symbol, .md-content__button, script, style'
    ):
        element.decompose()
    for element in article.select('[href], [src]'):
        if element.has_attr('title'):
            element['title'] = ' '.join(element['title'].split())
        for attribute in ('href', 'src'):
            if element.has_attr(attribute):
                element[attribute] = urljoin(page.canonical_url, element[attribute])
    text = _DocumentationConverter(
        heading_style='ATX',
        bullets='-',
        code_language_callback=_code_language,
    ).convert_soup(article)
    destination = Path(config.site_dir) / _markdown_path(page)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        f'Source: {page.canonical_url}\n\n{text.strip()}\n', encoding='utf-8'
    )
    markdown_url = escape(urljoin(config.site_url, _markdown_path(page)), quote=True)
    index_url = escape(urljoin(config.site_url, 'llms.txt'), quote=True)
    links = (
        f'<link rel="alternate" type="text/markdown" href="{markdown_url}">\n'
        f'<link rel="describedby" type="text/plain" href="{index_url}">\n'
    )
    return output.replace('</head>', links + '</head>', 1)
