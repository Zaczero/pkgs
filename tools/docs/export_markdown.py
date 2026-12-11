"""Publish Markdown alternatives from the rendered documentation content."""

from __future__ import annotations

import gzip
import subprocess
import xml.etree.ElementTree as ET
from html import escape, unescape
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urljoin

from bs4 import BeautifulSoup
from bs4.element import NavigableString
from markdownify import MarkdownConverter

if TYPE_CHECKING:
    from bs4 import Tag
    from jinja2 import Environment
    from properdocs.config.defaults import ProperDocsConfig
    from properdocs.structure.files import Files
    from properdocs.structure.pages import Page

_PAGE_SOURCES: dict[str, Path] = {}
_GENERATED_URLS: set[str] = set()
_PACKAGE_ROOT: Path | None = None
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
            classes = node.get('class')
            if isinstance(classes, str):
                classes = classes.split()
            for name in classes or ():
                if name.startswith('language-'):
                    return name.removeprefix('language-')
    return ''


class _DocumentationConverter(MarkdownConverter):
    def convert_code(self, el: Any, text: str, parent_tags: Any) -> str:
        if 'td' in parent_tags or 'th' in parent_tags:
            text = text.replace('|', r'\|')
        return str(cast('Any', super()).convert_code(el, text, parent_tags))


def _format_entry(page: Page, site_url: str) -> str:
    destination = _markdown_path(page)
    title = unescape(str(page.title))
    description = unescape(str(page.meta.get('description', ''))).strip()
    url = urljoin(site_url, destination)
    return (
        f'- [{title}]({url}): {description}' if description else f'- [{title}]({url})'
    )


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
    global _PACKAGE_ROOT
    _PAGE_SOURCES.clear()
    _GENERATED_URLS.clear()
    docs_dir = Path(config.docs_dir).resolve()
    _PACKAGE_ROOT = docs_dir.parent
    site_url = config.site_url or ''
    for file in files.documentation_pages():
        page = file.page
        if page is None or not page.content or page.canonical_url is None:
            continue
        source = docs_dir / file.src_path
        if source.is_file():
            _PAGE_SOURCES[page.canonical_url] = source
        else:
            _GENERATED_URLS.add(page.canonical_url)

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
                index.append(_format_entry(page, site_url))
                emitted.add(page.url)
        for heading, pages in sections:
            index.extend(['', f'## {heading}', ''])
            for page in pages:
                index.append(_format_entry(page, site_url))
                emitted.add(page.url)

    remaining = [
        file.page
        for file in files.documentation_pages()
        if file.page is not None and file.page.content and file.page.url not in emitted
    ]
    if remaining:
        index.extend(['', '## Documentation', ''])
        index.extend(_format_entry(page, site_url) for page in remaining)

    destination = Path(config.site_dir) / 'llms.txt'
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text('\n'.join(index) + '\n', encoding='utf-8')
    return env


def _git_repo_root(start: Path) -> Path | None:
    for candidate in (start, *start.parents):
        if (candidate / '.git').exists():
            return candidate
    return None


def _batch_git_lastmods(
    package_root: Path,
    page_sources: dict[str, Path],
    *,
    need_generated: bool,
) -> tuple[dict[Path, str], str | None]:
    """Fetch per-file and generated-source commit timestamps in one ``git log`` call."""
    repo_root = _git_repo_root(package_root)
    if repo_root is None:
        return {}, None

    needed: dict[str, Path] = {}
    for source in page_sources.values():
        try:
            rel = source.resolve().relative_to(repo_root).as_posix()
        except ValueError:
            continue
        needed[rel] = source

    try:
        pkg_rel = package_root.resolve().relative_to(repo_root).as_posix()
    except ValueError:
        return {}, None

    generated_prefixes = tuple(
        f'{pkg_rel}/{sub}/'
        for sub in ('python', 'src', 'scripts', 'tools/docs')
        if (package_root / sub).exists()
    )
    want_generated = need_generated and bool(generated_prefixes)
    if not needed and not want_generated:
        return {}, None

    stamps: dict[Path, str] = {}
    generated_stamp: str | None = None
    process = subprocess.Popen(
        [
            'git',
            '-C',
            str(repo_root),
            '-c',
            'core.quotepath=false',
            'log',
            '--no-renames',
            '--format=%x1e%cI',
            '--name-only',
            '--',
            pkg_rel,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    assert process.stdout is not None
    current_stamp: str | None = None
    try:
        for raw_line in process.stdout:
            line = raw_line.rstrip('\r\n')
            if not line:
                continue
            if line.startswith('\x1e'):
                current_stamp = line[1:].strip() or None
                continue
            if current_stamp is None:
                continue
            if (source := needed.get(line)) is not None and source not in stamps:
                stamps[source] = current_stamp
            if (
                want_generated
                and generated_stamp is None
                and line.startswith(generated_prefixes)
            ):
                generated_stamp = current_stamp
            if len(stamps) == len(needed) and (
                not want_generated or generated_stamp is not None
            ):
                break
    finally:
        process.stdout.close()
        process.terminate()
        process.wait()

    return stamps, generated_stamp


def on_post_build(*, config: ProperDocsConfig) -> None:
    sitemap = Path(config.site_dir) / 'sitemap.xml'
    if not sitemap.is_file():
        return
    ns = 'http://www.sitemaps.org/schemas/sitemap/0.9'
    ET.register_namespace('', ns)
    tree = ET.parse(sitemap)  # ruff: ignore[suspicious-xml-element-tree-usage] — locally generated sitemap.xml
    root = tree.getroot()

    package_root = _PACKAGE_ROOT or Path(config.docs_dir).resolve().parent
    stamps, generated_stamp = _batch_git_lastmods(
        package_root,
        _PAGE_SOURCES,
        need_generated=bool(_GENERATED_URLS),
    )

    for url_el in root.findall(f'{{{ns}}}url'):
        loc_el = url_el.find(f'{{{ns}}}loc')
        lastmod_el = url_el.find(f'{{{ns}}}lastmod')
        if loc_el is None:
            continue
        loc = (loc_el.text or '').strip()
        source = _PAGE_SOURCES.get(loc)
        if source is not None:
            stamp = stamps.get(source)
        elif loc in _GENERATED_URLS:
            stamp = generated_stamp
        else:
            stamp = None

        if stamp is not None:
            if lastmod_el is None:
                lastmod_el = ET.SubElement(url_el, f'{{{ns}}}lastmod')
            lastmod_el.text = stamp
        elif lastmod_el is not None:
            url_el.remove(lastmod_el)

    ET.indent(tree, space='    ')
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
    # Markdown carries the alt text, not the surrounding HTML accessibility
    # attributes. A decorative image can explicitly opt out with alt="".
    if unnamed := article.select_one('img:not([alt])'):
        raise ValueError(
            f'{page.url}: image has no alt attribute: {unnamed.get("src")}'
        )
    site_url = config.site_url or ''
    canonical_url = page.canonical_url or ''
    for image in article.select('img[src$="#only-dark"]'):
        image.decompose()
    for image in article.select('img[src$="#only-light"]'):
        src = image.get('src')
        if isinstance(src, str):
            image['src'] = src.removesuffix('#only-light')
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
    # Layout that separates links visually has no whitespace in the markup, so
    # the Markdown would run them together. Buttons become one separated line
    # and a card map becomes a list with the title as the link.
    for button in article.select('p > .md-button'):
        if button.find_previous_sibling(class_='md-button') is not None:
            gap = button.previous_sibling
            if isinstance(gap, NavigableString) and not gap.strip():
                gap.extract()
            button.insert_before(' · ')
    for cards in article.select('nav.docs-map'):
        listing = soup.new_tag('ul')
        for card in cards.select(':scope > a[href]'):
            title = card.find('strong')
            if title is None:
                raise ValueError(f'{page.url}: docs-map card has no title')
            href = card['href']
            if not isinstance(href, str):
                raise TypeError(f'{page.url}: docs-map card href is not a string')
            link = soup.new_tag('a', href=href)
            link.string = title.get_text(' ', strip=True)
            title.decompose()
            item = soup.new_tag('li')
            item.append(link)
            item.append(f' — {" ".join(card.get_text(" ", strip=True).split())}')
            listing.append(item)
        cards.replace_with(listing)
    for element in article.select(
        '.headerlink, .doc-symbol, .md-content__button, script, style'
    ):
        element.decompose()
    for element in article.select('[href], [src]'):
        title_attr = element.get('title')
        if isinstance(title_attr, str):
            element['title'] = ' '.join(title_attr.split())
        for attribute in ('href', 'src'):
            value = element.get(attribute)
            if isinstance(value, str):
                element[attribute] = urljoin(canonical_url, value)
    text = _DocumentationConverter(
        heading_style='ATX',
        bullets='-',
        code_language_callback=_code_language,
    ).convert_soup(article)
    destination = Path(config.site_dir) / _markdown_path(page)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        f'Source: {canonical_url}\n\n{text.strip()}\n', encoding='utf-8'
    )
    markdown_url = escape(urljoin(site_url, _markdown_path(page)), quote=True)
    index_url = escape(urljoin(site_url, 'llms.txt'), quote=True)
    links = (
        f'<link rel="alternate" type="text/markdown" href="{markdown_url}">\n'
        f'<link rel="describedby" type="text/plain" href="{index_url}">\n'
    )
    return output.replace('</head>', links + '</head>', 1)
