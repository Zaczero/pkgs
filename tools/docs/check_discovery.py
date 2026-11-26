"""Validate static caching, SEO, and agentic discovery outputs in a built site."""

from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    from pathlib import Path

_MD_LINK_RE = re.compile(r'\]\((https?://[^)\s]+\.md)\)')


class _HeadParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, str] = {}
        self.jsonld: list[str] = []
        self.title: str = ''
        self._in_title = False
        self._in_jsonld = False
        self._buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = {k.lower(): (v or '') for k, v in attrs}
        if tag == 'meta':
            key = (attr_map.get('property') or attr_map.get('name') or '').lower()
            if key and 'content' in attr_map:
                self.meta[key] = attr_map['content']
        elif tag == 'title':
            self._in_title = True
            self._buf = []
        elif tag == 'script' and attr_map.get('type', '').lower() == 'application/ld+json':
            self._in_jsonld = True
            self._buf = []

    def handle_endtag(self, tag: str) -> None:
        if tag == 'title' and self._in_title:
            self.title = ''.join(self._buf).strip()
            self._in_title = False
        elif tag == 'script' and self._in_jsonld:
            self.jsonld.append(''.join(self._buf).strip())
            self._in_jsonld = False

    def handle_data(self, data: str) -> None:
        if self._in_title or self._in_jsonld:
            self._buf.append(data)


def _parse_head(html: str) -> _HeadParser:
    parser = _HeadParser()
    parser.feed(html)
    parser.close()
    return parser


def collect_discovery_errors(site: Path, site_url: str) -> list[str]:
    errors: list[str] = []
    base = site_url.rstrip('/') + '/'
    parsed_base = urlparse(base)

    def local_from_url(url: str) -> Path | None:
        parsed = urlparse(url)
        if parsed.scheme != parsed_base.scheme or parsed.netloc != parsed_base.netloc:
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
    if not sitemap_path.is_file():
        errors.append('missing sitemap.xml')
    else:
        tree = ET.parse(sitemap_path)  # ruff: ignore[suspicious-xml-element-tree-usage] — locally generated sitemap.xml
        ns = 'http://www.sitemaps.org/schemas/sitemap/0.9'
        locs = 0
        for url_el in tree.getroot().findall(f'{{{ns}}}url'):
            loc_el = url_el.find(f'{{{ns}}}loc')
            lastmod_el = url_el.find(f'{{{ns}}}lastmod')
            if loc_el is not None and loc_el.text:
                locs += 1
                if not loc_el.text.startswith(base):
                    errors.append(f'sitemap.xml URL outside site_url: {loc_el.text}')
            if lastmod_el is not None and (lastmod_el.text or '').startswith('1980-01-01'):
                errors.append('sitemap.xml contains bogus 1980-01-01 lastmod')
        if locs == 0:
            errors.append('sitemap.xml contains no URLs')

    # 4. llms.txt
    llms_path = site / 'llms.txt'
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
            target = local_from_url(link)
            if target is None or not target.is_file():
                errors.append(f'llms.txt links to missing Markdown export: {link}')

    # 5. index.html metadata & JSON-LD
    index_path = site / 'index.html'
    if index_path.is_file():
        head = _parse_head(index_path.read_text(encoding='utf-8'))
        if head.meta.get('og:title', '').strip().lower() == 'home':
            errors.append('index.html og:title must not be generic "Home"')
        for key in ('og:image', 'twitter:image'):
            image_url = head.meta.get(key)
            if not image_url:
                errors.append(f'index.html missing {key}')
                continue
            target = local_from_url(image_url)
            if target is None or not target.is_file():
                errors.append(f'index.html {key} points to missing asset: {image_url}')
        if not head.jsonld:
            errors.append('index.html missing application/ld+json structured data')
        for raw in head.jsonld:
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as exc:
                errors.append(f'index.html invalid JSON-LD: {exc}')
            else:
                if parsed.get('@context') != 'https://schema.org':
                    errors.append('index.html JSON-LD missing schema.org @context')

    # 6. 404.html metadata
    not_found_path = site / '404.html'
    if not_found_path.is_file():
        head_404 = _parse_head(not_found_path.read_text(encoding='utf-8'))
        if 'noindex' not in head_404.meta.get('robots', '').lower():
            errors.append('404.html missing <meta name="robots" content="noindex">')
        if 'og:url' in head_404.meta:
            errors.append('404.html should not emit og:url')
        if 'not found' not in head_404.title.lower():
            errors.append('404.html <title> should state page not found')

    return errors
