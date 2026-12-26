"""Publish Markdown alternatives from the rendered documentation content."""

from __future__ import annotations

import gzip
import re
import subprocess
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from html import escape, unescape
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote, unquote, urldefrag, urljoin

from bs4 import BeautifulSoup, NavigableString, Tag
from markdownify import MarkdownConverter

if __package__ == 'tools.docs':
    from tools.docs.markdown_links import (
        collect_markdown_errors,
        compact_markdown,
        heading_slug,
    )
else:
    from markdown_links import collect_markdown_errors, compact_markdown, heading_slug

if TYPE_CHECKING:
    from collections.abc import Iterator

    from jinja2 import Environment
    from properdocs.config.defaults import ProperDocsConfig
    from properdocs.structure.files import Files
    from properdocs.structure.pages import Page

# Public sites built with this exporter, so every page has a Markdown version.
_DOCUMENTATION_SITES = (
    'https://gometry.monicz.dev/',
    'https://gres.monicz.dev/',
    'https://h2corn.monicz.dev/',
)
_MARKDOWN_URLS: dict[str, str] = {}
_PAGE_SOURCES: dict[str, Path] = {}
_GENERATED_URLS: set[str] = set()
_PACKAGE_ROOT: Path | None = None
_NAV: Any = None
_ARTICLES: dict[str, _Article] = {}
_SECTIONS: dict[tuple[str, str], str] = {}
_HEADINGS = ('h1', 'h2', 'h3', 'h4', 'h5', 'h6')
_PART_TARGET = 40_000
_ADMONITION_KINDS = frozenset({
    'abstract',
    'attention',
    'bug',
    'caution',
    'danger',
    'error',
    'example',
    'failure',
    'hint',
    'important',
    'info',
    'note',
    'question',
    'quote',
    'success',
    'tip',
    'warning',
})


def on_nav(nav: Any, *, config: ProperDocsConfig, files: Files) -> Any:
    global _NAV
    _NAV = nav
    return nav


def _markdown_path(page_url: str) -> str:
    return f'{page_url.rstrip("/").removesuffix(".html") or "index"}.md'


def _markdown_link(
    url: str, current: str, current_file: str | None = None, *, measure: bool = False
) -> str:
    """Resolve a page or a section after deciding which file owns its content."""
    target, fragment = urldefrag(url)
    markdown = _MARKDOWN_URLS.get(target)
    if fragment and markdown is not None:
        if measure:
            # Charge the longest form: a full URL to a different part. The
            # overview itself would exceed the limit before a 5th digit is needed.
            return f'{markdown.removesuffix(".md")}/part-9999.md#{fragment}'
        markdown = _SECTIONS.get((target, unquote(fragment)), markdown)
    if markdown is None and target.endswith('/'):
        for site in _DOCUMENTATION_SITES:
            if target.startswith(site):
                markdown = site + _markdown_path(target.removeprefix(site))
                break
    if markdown is None:
        return url
    if not fragment:
        return markdown
    if markdown == (current_file or _MARKDOWN_URLS.get(current)):
        return f'#{fragment}'
    return f'{markdown}#{fragment}'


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
    def __init__(self, canonical: str, markdown: str, *, measure: bool = False) -> None:
        super().__init__(
            heading_style='ATX',
            bullets='-',
            autolinks=False,
            code_language_callback=_code_language,
        )
        self.canonical = canonical
        self.markdown = markdown
        self.measure = measure

    def convert_a(self, el: Tag, text: str, parent_tags: Any) -> str:
        if href := el.get('href'):
            el = Tag(name='a', attrs=dict(el.attrs))
            el['href'] = _markdown_link(
                str(href), self.canonical, self.markdown, measure=self.measure
            )
        return str(cast('Any', super()).convert_a(el, text, parent_tags))

    def convert_pre(self, el: Tag, text: str, parent_tags: Any) -> str:
        # Use a fence longer than any run of backticks inside the example.
        fence = '`' * max(3, 1 + max(map(len, re.findall(r'`+', text)), default=0))
        return f'\n\n{fence}{_code_language(el)}\n{text.strip(chr(10))}\n{fence}\n\n'

    def process_tag(self, node: Tag, parent_tags: Any = None) -> str:
        result = str(cast('Any', super()).process_tag(node, parent_tags))
        if (anchor := node.get('id')) and (
            node.name not in _HEADINGS or anchor != heading_slug(result.strip())
        ):
            # The heading's own leading breaks are redundant after an anchor.
            gap = '\n\n' if result.strip() else ''
            return f'\n\n<a id="{escape(str(anchor), quote=True)}"></a>{gap}{result.lstrip(chr(10))}'
        return result

    def convert_code(self, el: Any, text: str, parent_tags: Any) -> str:
        if 'td' in parent_tags or 'th' in parent_tags:
            text = text.replace('|', r'\|')
        return str(cast('Any', super()).convert_code(el, text, parent_tags))


def _format_entry(page: Page, site_url: str) -> str:
    destination = _markdown_path(page.url)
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
    _MARKDOWN_URLS.clear()
    _PAGE_SOURCES.clear()
    _GENERATED_URLS.clear()
    _ARTICLES.clear()
    _SECTIONS.clear()
    docs_dir = Path(config.docs_dir).resolve()
    _PACKAGE_ROOT = docs_dir.parent
    site_url = config.site_url or ''
    for file in files.documentation_pages():
        page = file.page
        if page is None or not page.content or page.canonical_url is None:
            continue
        _MARKDOWN_URLS[page.canonical_url] = urljoin(site_url, _markdown_path(page.url))
        source = docs_dir / file.src_path
        if file.src_path == 'about/changelog.md':
            source = docs_dir.parents[1] / 'CHANGELOG.md'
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
    _write_articles(Path(config.site_dir), config.site_url or '')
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


def _prepare_article(
    article: Tag, soup: BeautifulSoup, page_url: str, canonical: str
) -> None:
    # Markdown carries the alt text, not the surrounding HTML accessibility
    # attributes. A decorative image can explicitly opt out with alt="".
    if unnamed := article.select_one('img:not([alt])'):
        raise ValueError(
            f'{page_url}: image has no alt attribute: {unnamed.get("src")}'
        )
    for image in article.select('img[src$="#only-dark"]'):
        image.decompose()
    for image in article.select('img[src$="#only-light"]'):
        src = image.get('src')
        if isinstance(src, str):
            image['src'] = src.removesuffix('#only-light')
    for block in article.select('.admonition, details'):
        classes = block.get('class', [])
        fallback = 'note' if 'admonition' in classes else 'details'
        kind = next((cls for cls in classes if cls in _ADMONITION_KINDS), fallback)
        label = kind.capitalize()
        title = block.select_one(':scope > .admonition-title, :scope > summary')
        if (
            title is not None
            and title.get_text(strip=True).casefold() == label.casefold()
        ):
            title.clear()
        if title is None:
            title = soup.new_tag('p')
            block.insert(0, title)
        title.name = 'p'
        strong = soup.new_tag('strong')
        if title.get_text(strip=True):
            strong.append(f'{label}: ')
            for child in list(title.contents):
                strong.append(child.extract())
        else:
            strong.string = label
        title.append(strong)
        block.name = 'blockquote'
    # Block semantics matter for layout-based figures: captions should not run
    # into the key or labels, and SVG accessibility text is the image equivalent.
    for svg in article.select('svg[role="img"][aria-label]'):
        description = soup.new_tag('p')
        description.string = str(svg['aria-label'])
        svg.replace_with(description)
    for caption in article.select('figcaption'):
        caption.name = 'p'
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
                raise ValueError(f'{page_url}: docs-map card has no title')
            href = card['href']
            if not isinstance(href, str):
                raise TypeError(f'{page_url}: docs-map card href is not a string')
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
                element[attribute] = urljoin(canonical, value)
    # Python-Markdown footnotes and authored bookmarks also use article IDs.
    # Keep anchors, but don't insert block markup inside inline text or code.
    for node in article.select('[id]'):
        if node.name in _HEADINGS or node.name == 'input':
            continue
        if node.name == 'li':
            # Before the row, an anchor would stop it from being a list item.
            node.insert(0, soup.new_tag('a', id=node.attrs.pop('id')))
            continue
        owner = node.find_parent(['p', 'pre', 'li', 'table']) or node
        if owner is node and node.name not in ('a', 'div', 'section'):
            owner = node.find_parent('div') or node
        anchor = soup.new_tag('div', id=node.attrs.pop('id'))
        if owner.name == 'li':
            owner.insert(0, anchor)
        else:
            owner.insert_before(anchor)


@dataclass
class _Section:
    blocks: list[Tag]

    @property
    def heading(self) -> Tag | None:
        return next((block for block in self.blocks if block.name in _HEADINGS), None)

    def summary(self) -> str:
        for block in self.blocks:
            for paragraph in [block] if block.name == 'p' else block.select('p'):
                text = ' '.join(paragraph.get_text().split())
                if text:
                    sentence = re.split(r'(?<=[.!?]) (?=[A-Z])', text, maxsplit=1)[0]
                    if len(sentence) > 160:
                        return sentence[:157].rsplit(' ', 1)[0] + '…'
                    return sentence
        return ''

    def ids(self) -> Iterator[str]:
        for block in self.blocks:
            if anchor := block.get('id'):
                yield str(anchor)
            yield from (str(node['id']) for node in block.select('[id]'))


@dataclass
class _Article:
    canonical: str
    path: str
    alias: str
    title: str
    article: Tag

    def sections(self) -> list[_Section]:
        def flow(parent: Tag) -> Iterator[Tag]:
            for child in parent.children:
                if not isinstance(child, Tag):
                    if child.strip():
                        paragraph = Tag(name='p')
                        paragraph.string = str(child)
                        yield paragraph
                elif child.name == 'div' and child.select_one(','.join(_HEADINGS)):
                    yield from flow(child)
                else:
                    yield child

        sections = [_Section([])]
        for block in flow(self.article):
            if block.name in _HEADINGS[1:]:
                sections.append(_Section([]))
            sections[-1].blocks.append(block)
        return sections

    def render(
        self,
        site_url: str,
        path: str,
        sections: list[_Section],
        *,
        measure: bool = False,
    ) -> str:
        converter = _DocumentationConverter(
            self.canonical, urljoin(site_url, path), measure=measure
        )
        return '\n\n'.join(
            text
            for section in sections
            for block in section.blocks
            if (text := converter.convert_soup(block).strip())
        )


def _entry(heading: Tag, part: str, summary: str) -> str:
    label = heading.get_text(' ', strip=True).replace('[', r'\[').replace(']', r'\]')
    if 'doc-heading' in heading.get('class', []):
        label = f'`{label}`'
    fragment = quote(str(heading.get('id', '')), safe='')
    target = f'{part}#{fragment}' if fragment else part
    return f'- [{label}]({target})' + (f' — {summary}' if summary else '')


def _write_articles(site: Path, base: str) -> None:
    """Plan the whole graph before rewriting links, regardless of render order."""
    plans = []
    reserved = {path for doc in _ARTICLES.values() for path in (doc.path, doc.alias)}
    for doc in _ARTICLES.values():
        converter = _DocumentationConverter(doc.canonical, urljoin(base, doc.path))
        header = f'- Web page: {doc.canonical}\n- All pages in Markdown: {urljoin(base, "llms.txt")}\n\n'
        if (
            len(compact_markdown(header + converter.convert_soup(doc.article).strip()))
            <= _PART_TARGET
        ):
            plans.append((doc, header, None))
            continue
        introduction, *sections = doc.sections()
        # Reserve the exact navigation size at the longest part number.
        target_size = _PART_TARGET - len(header + _part_header(doc, base, 9999))
        parts: list[list[_Section]] = []
        size = 0
        for section in sections:
            section_chars = len(doc.render(base, doc.path, [section], measure=True)) + 2
            if not parts or size + section_chars > target_size:
                parts.append([])
                size = 0
            parts[-1].append(section)
            size += section_chars
        chunks = []
        for number, part in enumerate(parts, 1):
            path = f'{doc.path.removesuffix(".md")}/part-{number}.md'
            if path in reserved:
                raise ValueError(f'Markdown part would overwrite {path}')
            reserved.add(path)
            for section in part:
                for anchor in section.ids():
                    _SECTIONS[doc.canonical, anchor] = urljoin(base, path)
            chunks.append((path, part))
        plans.append((doc, header, (introduction, chunks)))

    for doc, header, plan in plans:
        if plan is None:
            converter = _DocumentationConverter(doc.canonical, urljoin(base, doc.path))
            text = converter.convert_soup(doc.article).strip()
        else:
            introduction, chunks = plan
            text = doc.render(base, doc.path, [introduction])
            entries = []
            for number, (path, sections) in enumerate(chunks, 1):
                url = urljoin(base, path)
                entries.extend(['', f'### [Part {number}]({url})', ''])
                entries.extend(
                    _entry(heading, url, section.summary())
                    for section in sections
                    if (heading := section.heading) is not None
                )
                body = doc.render(base, path, sections)
                _write_document(
                    site, path, header + _part_header(doc, base, number) + body + '\n'
                )
            text += '\n\n## Section index\n' + '\n'.join(entries)
        for path in {doc.path, doc.alias}:
            _write_document(site, path, header + text + '\n')

    if errors := collect_markdown_errors(site, base):
        raise ValueError('Invalid Markdown export:\n' + '\n'.join(errors))


def _part_header(doc: _Article, base: str, number: int) -> str:
    overview = urljoin(base, doc.path)
    return (
        f'# {doc.title} — Part {number}\n\n[Overview and section index]({overview})\n\n'
    )


def _write_document(site: Path, path: str, document: str) -> None:
    destination = site / path
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(compact_markdown(document), encoding='utf-8')


def on_post_page(output: str, *, page: Page, config: ProperDocsConfig) -> str:
    soup = BeautifulSoup(output, 'html.parser')
    article = soup.select_one('article.md-content__inner')
    if article is None:
        raise ValueError(f'Missing documentation article: {page.url}')
    site_url = config.site_url or ''
    canonical = page.canonical_url or ''
    _prepare_article(article, soup, page.url, canonical)
    markdown_path = _markdown_path(page.url)
    alias = f'{page.url}index.md' if page.url.endswith('/') else markdown_path
    _ARTICLES[canonical] = _Article(
        canonical, markdown_path, alias, unescape(str(page.title)), article
    )
    markdown_url = escape(urljoin(site_url, markdown_path), quote=True)
    index_url = escape(urljoin(site_url, 'llms.txt'), quote=True)
    links = (
        f'<link rel="alternate" type="text/markdown" href="{markdown_url}">\n'
        f'<link rel="describedby" type="text/plain" href="{index_url}">\n'
    )
    return output.replace('</head>', links + '</head>', 1)
