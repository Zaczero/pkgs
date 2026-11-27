#!/usr/bin/env python3
"""Validate static caching, SEO, rendering, and agentic discovery outputs in a built site."""

from __future__ import annotations

import argparse
import json
import re
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from html.parser import HTMLParser
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    from collections.abc import Sequence

_MD_LINK_RE = re.compile(r'\]\((https?://[^)\s]+\.md)\)')
_MAX_SINGLE_LINE_SIGNATURE_CHARS = 120
_VOID_TAGS = frozenset({
    'area',
    'base',
    'br',
    'col',
    'embed',
    'hr',
    'img',
    'input',
    'link',
    'meta',
    'param',
    'source',
    'track',
    'wbr',
})


class _PageParser(HTMLParser):
    """Inspect head metadata, JSON-LD, API signatures, and code blocks in one pass."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, str] = {}
        self.canonical: str = ''
        self.markdown_alternates: list[str] = []
        self.jsonld: list[str] = []
        self.title: str = ''
        self.signatures: list[str] = []
        self.double_colon_leaks: list[str] = []
        self.bare_code_blocks: list[str] = []

        self._stack: list[tuple[str, frozenset[str]]] = []
        self._in_title = False
        self._in_jsonld = False
        self._buf: list[str] = []

        self._in_sig_pre = False
        self._sig_buf: list[str] = []

        self._in_p = False
        self._p_buf: list[str] = []
        self._pending_double_colon: str | None = None

        self._in_pre = False
        self._pre_has_highlight = False
        self._in_bare_code = False
        self._bare_code_buf: list[str] = []

    def _has_ancestor_class(self, class_name: str) -> bool:
        return any(class_name in classes for _, classes in self._stack)

    def _has_ancestor_class_prefix(self, prefix: str) -> bool:
        return any(
            cls.startswith(prefix) for _, classes in self._stack for cls in classes
        )

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag_lower = tag.lower()
        attr_map = {k.lower(): (v or '') for k, v in attrs}
        classes = frozenset(attr_map.get('class', '').split())

        if tag_lower == 'meta':
            key = (attr_map.get('property') or attr_map.get('name') or '').lower()
            if key and 'content' in attr_map:
                self.meta[key] = attr_map['content']
        elif tag_lower == 'link':
            rels = set(attr_map.get('rel', '').lower().split())
            href = attr_map.get('href', '').strip()
            if 'canonical' in rels and href and not self.canonical:
                self.canonical = href
            if (
                'alternate' in rels
                and attr_map.get('type', '').lower() == 'text/markdown'
                and href
            ):
                self.markdown_alternates.append(href)
        elif tag_lower == 'title':
            self._in_title = True
            self._buf = []
        elif (
            tag_lower == 'script'
            and attr_map.get('type', '').lower() == 'application/ld+json'
        ):
            self._in_jsonld = True
            self._buf = []

        if self._pending_double_colon is not None and tag_lower not in _VOID_TAGS:
            is_language_text = 'language-text' in classes
            is_bare_pre = tag_lower == 'pre' and not (
                'highlight' in classes
                or any(c.startswith('language-') for c in classes)
                or self._has_ancestor_class('highlight')
                or self._has_ancestor_class_prefix('language-')
            )
            if is_language_text or is_bare_pre:
                self.double_colon_leaks.append(self._pending_double_colon)
            self._pending_double_colon = None

        if tag_lower == 'p':
            self._in_p = True
            self._p_buf = []

        if tag_lower == 'pre':
            self._in_pre = True
            self._pre_has_highlight = (
                'highlight' in classes
                or 'mermaid' in classes
                or any(c.startswith('language-') for c in classes)
                or self._has_ancestor_class('highlight')
                or self._has_ancestor_class('mermaid')
                or self._has_ancestor_class_prefix('language-')
            )
            if 'doc-signature' in classes or self._has_ancestor_class('doc-signature'):
                self._in_sig_pre = True
                self._sig_buf = []
        elif tag_lower == 'code' and self._in_pre:
            code_highlighted = (
                self._pre_has_highlight
                or 'highlight' in classes
                or 'mermaid' in classes
                or any(c.startswith('language-') for c in classes)
            )
            if not code_highlighted:
                self._in_bare_code = True
                self._bare_code_buf = []

        if tag_lower not in _VOID_TAGS:
            self._stack.append((tag_lower, classes))

    def handle_endtag(self, tag: str) -> None:
        tag_lower = tag.lower()
        if tag_lower == 'title' and self._in_title:
            self.title = ''.join(self._buf).strip()
            self._in_title = False
        elif tag_lower == 'script' and self._in_jsonld:
            self.jsonld.append(''.join(self._buf).strip())
            self._in_jsonld = False
        elif tag_lower == 'p' and self._in_p:
            text = ' '.join(''.join(self._p_buf).split())
            if text.endswith('::'):
                self._pending_double_colon = text[-80:]
            self._in_p = False
            self._p_buf = []
        elif tag_lower == 'code' and self._in_bare_code:
            snippet = ' '.join(''.join(self._bare_code_buf).split())[:80]
            self.bare_code_blocks.append(snippet)
            self._in_bare_code = False
            self._bare_code_buf = []
        elif tag_lower == 'pre' and self._in_pre:
            if self._in_sig_pre:
                self.signatures.append(''.join(self._sig_buf).strip())
                self._in_sig_pre = False
                self._sig_buf = []
            self._in_pre = False
            self._pre_has_highlight = False

        for index in range(len(self._stack) - 1, -1, -1):
            if self._stack[index][0] == tag_lower:
                del self._stack[index:]
                break

    def handle_data(self, data: str) -> None:
        if self._in_title or self._in_jsonld:
            self._buf.append(data)
        if self._in_sig_pre:
            self._sig_buf.append(data)
        if self._in_p:
            self._p_buf.append(data)
        if self._in_bare_code:
            self._bare_code_buf.append(data)


def _parse_page(html: str) -> _PageParser:
    parser = _PageParser()
    parser.feed(html)
    parser.close()
    return parser


def _page_urls(rel: str, base: str) -> tuple[str, str]:
    """Return ``(canonical_url, markdown_rel_path)`` for a built HTML file."""
    if rel == 'index.html':
        return base, 'index.md'
    if rel.endswith('/index.html'):
        slug = rel.removesuffix('/index.html')
        return f'{base}{slug}/', f'{slug}.md'
    return f'{base}{rel}', f'{rel.removesuffix(".html")}.md'


def collect_discovery_errors(site: Path, site_url: str) -> list[str]:
    """Return caching, discovery, metadata, and rendering errors for *site*."""
    errors: list[str] = []
    base = site_url.rstrip('/') + '/'
    parsed_base = urlparse(base)

    def local_from_url(url: str) -> Path | None:
        parsed = urlparse(url)
        if parsed.scheme != parsed_base.scheme or parsed.netloc != parsed_base.netloc:
            return None
        if not parsed.path.startswith(parsed_base.path):
            return None
        rel = parsed.path.removeprefix(parsed_base.path)
        return site / rel

    # 1. _headers
    headers_path = site / '_headers'
    if not headers_path.is_file():
        errors.append('missing _headers for static caching and discovery headers')
    else:
        headers = headers_path.read_text(encoding='utf-8')
        errors.extend(
            f'_headers missing expected directive: {token!r}'
            for token in (
                'max-age=31536000, immutable',
                'max-age=0, must-revalidate',
                'Content-Signal:',
                'text/markdown; charset=utf-8',
                'X-Robots-Tag: noindex',
            )
            if token not in headers
        )

    # 2. robots.txt
    robots_path = site / 'robots.txt'
    if not robots_path.is_file():
        errors.append('missing robots.txt')
    else:
        robots = robots_path.read_text(encoding='utf-8')
        if f'Sitemap: {base}sitemap.xml' not in robots:
            errors.append(f'robots.txt missing absolute Sitemap: {base}sitemap.xml')
        if 'Content-Signal:' not in robots:
            errors.append('robots.txt missing Content-Signal directive')

    # 3. sitemap.xml
    sitemap_path = site / 'sitemap.xml'
    sitemap_urls: set[str] = set()
    if not sitemap_path.is_file():
        errors.append('missing sitemap.xml')
    else:
        tree = ET.parse(sitemap_path)  # ruff: ignore[suspicious-xml-element-tree-usage] — locally generated sitemap.xml
        ns = 'http://www.sitemaps.org/schemas/sitemap/0.9'
        for url_el in tree.getroot().findall(f'{{{ns}}}url'):
            loc_el = url_el.find(f'{{{ns}}}loc')
            lastmod_el = url_el.find(f'{{{ns}}}lastmod')
            if loc_el is not None and loc_el.text:
                loc = loc_el.text.strip()
                sitemap_urls.add(loc)
                if not loc.startswith(base):
                    errors.append(f'sitemap.xml URL outside site_url: {loc}')
            if lastmod_el is not None and (lastmod_el.text or '').startswith(
                '1980-01-01'
            ):
                errors.append('sitemap.xml contains bogus 1980-01-01 lastmod')
        if not sitemap_urls:
            errors.append('sitemap.xml contains no URLs')

    # 4. llms.txt
    llms_path = site / 'llms.txt'
    llms_md_urls: set[str] = set()
    if not llms_path.is_file():
        errors.append('missing llms.txt')
    else:
        llms = llms_path.read_text(encoding='utf-8')
        if '&amp;' in llms or '&lt;' in llms or '&gt;' in llms:
            errors.append('llms.txt contains unescaped HTML entities')
        md_links = _MD_LINK_RE.findall(llms)
        if not md_links:
            errors.append('llms.txt contains no Markdown page links')
        for link in md_links:
            llms_md_urls.add(link)
            target = local_from_url(link)
            if target is None or not target.is_file():
                errors.append(f'llms.txt links to missing Markdown export: {link}')

    # 5. Inspect every HTML page in site/
    html_pages = sorted(site.rglob('*.html'))
    rendered_urls: set[str] = set()
    descriptions: dict[str, list[str]] = defaultdict(list)

    for html_path in html_pages:
        rel = html_path.relative_to(site).as_posix()
        page = _parse_page(html_path.read_text(encoding='utf-8'))

        if rel == '404.html':
            if 'noindex' not in page.meta.get('robots', '').lower():
                errors.append('404.html missing <meta name="robots" content="noindex">')
            if 'og:url' in page.meta:
                errors.append('404.html should not emit og:url')
            if 'not found' not in page.title.lower():
                errors.append('404.html <title> should state page not found')
            continue

        expected_url, expected_md_rel = _page_urls(rel, base)
        expected_md_url = f'{base}{expected_md_rel}'
        rendered_urls.add(expected_url)

        if not page.canonical:
            errors.append(f'{rel}: missing <link rel="canonical">')
        elif page.canonical != expected_url:
            errors.append(
                f'{rel}: canonical {page.canonical!r} != expected {expected_url!r}'
            )

        description = page.meta.get('description', '').strip()
        if not description:
            errors.append(f'{rel}: missing or empty <meta name="description">')
        else:
            descriptions[description].append(rel)

        if (
            rel == 'index.html'
            and page.meta.get('og:title', '').strip().lower() == 'home'
        ):
            errors.append('index.html og:title must not be generic "Home"')

        for key in ('og:title', 'og:description', 'og:url', 'og:image'):
            value = page.meta.get(key, '').strip()
            if not value:
                errors.append(f'{rel}: missing {key}')
            elif key == 'og:url' and value != expected_url:
                errors.append(f'{rel}: og:url {value!r} != canonical {expected_url!r}')
            elif key == 'og:image':
                target = local_from_url(value)
                if target is None or not target.is_file():
                    errors.append(f'{rel}: og:image points to missing asset: {value}')

        for key in (
            'twitter:card',
            'twitter:title',
            'twitter:description',
            'twitter:image',
        ):
            value = page.meta.get(key, '').strip()
            if not value:
                errors.append(f'{rel}: missing {key}')
            elif key == 'twitter:image':
                target = local_from_url(value)
                if target is None or not target.is_file():
                    errors.append(
                        f'{rel}: twitter:image points to missing asset: {value}'
                    )

        if not page.jsonld:
            errors.append(f'{rel}: missing application/ld+json structured data')
        for raw in page.jsonld:
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as exc:
                errors.append(f'{rel}: invalid JSON-LD: {exc}')
            else:
                if (
                    not isinstance(parsed, dict)
                    or parsed.get('@context') != 'https://schema.org'
                ):
                    errors.append(f'{rel}: JSON-LD missing schema.org @context')

        if expected_md_url not in page.markdown_alternates:
            errors.append(
                f'{rel}: missing <link rel="alternate" type="text/markdown" '
                f'href="{expected_md_url}">'
            )
        if not (site / expected_md_rel).is_file():
            errors.append(
                f'{rel}: missing generated Markdown sibling {expected_md_rel}'
            )

        if sitemap_urls and expected_url not in sitemap_urls:
            errors.append(f'{rel}: missing from sitemap.xml ({expected_url})')
        if llms_md_urls and expected_md_url not in llms_md_urls:
            errors.append(f'{rel}: missing from llms.txt ({expected_md_url})')

        errors.extend(
            f'{rel}: unformatted single-line API signature '
            f'({len(signature)} chars): {signature[:80]}...'
            for signature in page.signatures
            if '\n' not in signature
            and len(signature) > _MAX_SINGLE_LINE_SIGNATURE_CHARS
        )

        errors.extend(
            f'{rel}: literal reST "::" paragraph leaked before code block: {snippet!r}'
            for snippet in page.double_colon_leaks
        )

        errors.extend(
            f'{rel}: bare unhighlighted code block: {snippet!r}'
            for snippet in page.bare_code_blocks
        )

    # Duplicate descriptions across distinct pages
    errors.extend(
        f'duplicate <meta name="description"> across {pages}: {description[:80]!r}'
        for description, pages in sorted(descriptions.items())
        if len(pages) > 1
    )

    # Sitemap bijection: every sitemap <loc> must resolve to a rendered HTML page
    errors.extend(
        f'sitemap.xml URL does not match any rendered HTML page: {loc}'
        for loc in sorted(sitemap_urls)
        if loc.startswith(base) and loc not in rendered_urls
    )

    return errors


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('site', type=Path, help='Built site directory')
    parser.add_argument(
        'site_url', help='Canonical base URL (e.g. https://pkg.monicz.dev/)'
    )
    args = parser.parse_args(argv)
    errors = collect_discovery_errors(args.site, args.site_url)
    if errors:
        print(f'discovery: {len(errors)} issue(s):', file=sys.stderr)
        for error in errors:
            print(f'  {error}', file=sys.stderr)
        return 1
    print(f'discovery: OK ({args.site})')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
