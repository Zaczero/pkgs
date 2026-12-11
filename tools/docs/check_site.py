#!/usr/bin/env python3
"""Validate rendered HTML structure, duplicate IDs, and local links/fragments.

Shared across monorepo documentation sites built with Properdocs. Resolves dots
in Python API anchors directly against rendered ``id`` attributes rather than
relying on CSS-selector heuristics.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote, urljoin, urlparse

if TYPE_CHECKING:
    from collections.abc import Sequence

_LITERAL_FENCE = re.compile(r'<p[^>]*>\s*`{3}')
_LOCAL_ORIGIN = 'https://site.invalid'


class PageAnchors(HTMLParser):
    """Collect HTML ``id`` attributes, link targets, and heading section text."""

    def __init__(self) -> None:
        super().__init__()
        self.ids: list[str] = []
        self.hrefs: list[str] = []
        self.link_hrefs: list[str] = []
        self.sections: dict[str, list[str]] = {}
        self.has_literal_fence: bool = False
        self._section: tuple[str | None, list[str]] | None = None

    def feed(self, data: str) -> None:
        if _LITERAL_FENCE.search(data):
            self.has_literal_fence = True
        super().feed(data)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {'h1', 'h2', 'h3', 'h4', 'h5', 'h6'}:
            self._finish_section()
            self._section = (None, [])
        for name, value in attrs:
            if name == 'id' and value:
                self.ids.append(value)
                if self._section is not None and self._section[0] is None:
                    self._section = (value, self._section[1])
            elif name == 'href' and value:
                self.hrefs.append(value)
                if tag == 'a':
                    self.link_hrefs.append(value)

    def handle_data(self, data: str) -> None:
        if self._section is not None:
            self._section[1].append(data)

    def _finish_section(self) -> None:
        if self._section is None:
            return
        identifier, parts = self._section
        if identifier is not None:
            text = ' '.join(''.join(parts).split())
            self.sections.setdefault(identifier, []).append(text)
        self._section = None

    def close(self) -> None:
        self._finish_section()
        super().close()


def parse_html(source: str) -> PageAnchors:
    """Parse one rendered HTML document into a :class:`PageAnchors` record."""
    parser = PageAnchors()
    parser.feed(source)
    parser.close()
    return parser


def load_site(site: Path) -> dict[str, PageAnchors]:
    """Parse every ``*.html`` page under ``site``, keyed by POSIX relative path."""
    rendered: dict[str, PageAnchors] = {}
    for path in sorted(site.rglob('*.html')):
        source = path.read_text(encoding='utf-8', errors='replace')
        rendered[path.relative_to(site).as_posix()] = parse_html(source)
    if not rendered:
        raise RuntimeError(f'no rendered HTML pages found below {site}')
    return rendered


def collect_site_errors(
    site: Path,
    *,
    rendered: dict[str, PageAnchors] | None = None,
    check_literal_fences: bool = True,
) -> list[str]:
    """Check duplicate IDs, literal Markdown fences, and local links/fragments."""
    pages = load_site(site) if rendered is None else dict(rendered)
    site_root = site.resolve()
    errors: list[str] = []

    for relative, parser in tuple(pages.items()):
        duplicates = sorted(
            identifier for identifier, count in Counter(parser.ids).items() if count > 1
        )
        if duplicates:
            errors.append(f'{relative}: duplicate HTML ids: {duplicates[:5]}')
        if check_literal_fences and parser.has_literal_fence:
            errors.append(f'{relative}: a Markdown fence rendered as prose')

        base_url = f'{_LOCAL_ORIGIN}/{relative}'
        link_href_set = set(parser.link_hrefs)
        for href in parser.hrefs:
            if not href:
                continue
            target_url = urlparse(urljoin(base_url, href))
            if target_url.scheme not in {'http', 'https'}:
                continue
            if target_url.netloc != 'site.invalid':
                continue
            is_anchor_link = href in link_href_set
            if not target_url.fragment and not is_anchor_link:
                continue
            target = site / unquote(target_url.path).lstrip('/')
            if target.is_dir() or (not target.exists() and not target.suffix):
                target /= 'index.html'
            resolved_target = target.resolve()
            if not resolved_target.is_relative_to(site_root):
                errors.append(f'{relative}: {href} (target escapes site root)')
                continue
            if not target.exists():
                errors.append(f'{relative}: {href} (target is missing)')
                continue
            if not target_url.fragment:
                continue
            target_relative = target.relative_to(site).as_posix()
            target_parser = pages.get(target_relative)
            if target_parser is None:
                target_parser = parse_html(
                    target.read_text(encoding='utf-8', errors='replace')
                )
                pages[target_relative] = target_parser
            fragment = unquote(target_url.fragment)
            if fragment not in target_parser.ids:
                errors.append(f'{relative}: {href} (fragment is missing)')

    return errors


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('site', type=Path, help='Built site directory')
    canonical = parser.add_mutually_exclusive_group()
    canonical.add_argument(
        '--site-url',
        default=None,
        help='Optional public site URL; when set, also runs discovery checks',
    )
    canonical.add_argument(
        '--config',
        type=Path,
        help='Read the optional public site URL from a ProperDocs configuration file',
    )
    args = parser.parse_args(argv)
    site_url = args.site_url
    if args.config is not None or site_url:
        shared = str(Path(__file__).resolve().parent)
        if shared not in sys.path:
            sys.path.insert(0, shared)
    if args.config is not None:
        from site_config import ConfigError, read_site_url

        try:
            site_url = read_site_url(args.config)
        except ConfigError as error:
            parser.exit(1, f'{error}\n')
    errors = collect_site_errors(args.site)
    if site_url:
        from check_discovery import collect_discovery_errors

        errors.extend(collect_discovery_errors(args.site, site_url))
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    print(f'site checks passed ({args.site})')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
