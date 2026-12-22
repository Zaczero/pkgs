"""Validate the bounded Markdown graph emitted by the documentation exporter."""

from __future__ import annotations

import re
import unicodedata
from html import unescape
from typing import TYPE_CHECKING
from urllib.parse import unquote, urljoin, urlsplit

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

# Leave headroom under the observed ~48k to 50k character fetch cutoffs.
MARKDOWN_LIMIT = 46_000

_ROW = r'(?:[-*+]|\d+[.)]) +'
# An anchor stands alone or opens a list row. Directly before a row's marker it
# would turn the row into plain text.
_ANCHOR = re.compile(rf'^(?:<a id="([^"]+)"></a>$|(?:{_ROW})+<a id="([^"]+)"></a>)')
_LINK = re.compile(r'(?<!\\)\]\(<?((?:[^()<>\s]|\([^()]*\))+)>?')
_HEADING = re.compile(r'^#{1,6} (.+)$')
_FENCE = re.compile(r'^(`{3,}|~{3,})(.*)$')
_INLINE_CODE = re.compile(r'(`+)(?!`).*?(?<!`)\1(?!`)')


def heading_slug(line: str) -> str:
    """Return the scannable slug for a simple exported heading, or nothing."""
    heading = _HEADING.fullmatch(line)
    if heading is None or _LINK.search(heading[1]):
        return ''
    text = unicodedata.normalize('NFKD', unescape(heading[1]))
    ascii_text = text.encode('ascii', 'ignore').decode('ascii')
    words = re.sub(r'[^\w\s-]', '', ascii_text).strip().lower()
    return re.sub(r'[-\s]+', '-', words)


def _lines(text: str) -> Iterator[tuple[str, str, bool]]:
    fence = ''
    for original in text.splitlines():
        # Exported Markdown also contains fenced blocks in quotes and lists.
        line = original.lstrip()
        while line.startswith('>'):
            line = line[1:].lstrip()
        match = _FENCE.match(line)
        fenced = bool(fence or match)
        if fence:
            if match and match[1].startswith(fence) and not match[2].strip():
                fence = ''
        elif match:
            fence = match[1]
        yield original, line, fenced


def compact_markdown(text: str) -> str:
    """Keep one blank line between blocks and leave fenced examples alone."""
    output = []
    blank = None
    for original, content, fenced in _lines(text):
        marker = original.rstrip() if not content.strip() and not fenced else None
        if marker is not None and marker == blank:
            continue
        output.append(original)
        blank = marker
    return '\n'.join(output).rstrip('\n') + '\n'


def collect_markdown_errors(site: Path, base: str) -> list[str]:
    errors: list[str] = []
    pages = {}
    origin = urlsplit(base)
    for file in sorted(site.rglob('*.md')):
        rel = file.relative_to(site).as_posix()
        text = file.read_text(encoding='utf-8')
        if len(text) > MARKDOWN_LIMIT:
            errors.append(f'{rel}: {len(text):,} characters exceeds {MARKDOWN_LIMIT:,}')
        lines = [line for _, line, fenced in _lines(text) if not fenced]
        anchors = {
            anchor
            for line in lines
            if (
                anchor := unescape(m[1] or m[2])
                if (m := _ANCHOR.match(line))
                else heading_slug(line)
            )
        }
        links = {
            link for line in lines for link in _LINK.findall(_INLINE_CODE.sub('', line))
        }
        pages[rel] = anchors, links

    for rel, (_, links) in pages.items():
        for link in sorted(links):
            target = urlsplit(urljoin(urljoin(base, rel), link))
            if (target.scheme, target.netloc) != (origin.scheme, origin.netloc):
                continue
            path = unquote(target.path.removeprefix(origin.path))
            if not target.path.startswith(origin.path):
                continue
            if path.endswith('.html') or (site / path / 'index.html').is_file():
                errors.append(f'{rel}: links to HTML: {link}')
            elif not (site / path).is_file():
                errors.append(f'{rel}: links to a missing file: {link}')
            elif (
                path in pages
                and target.fragment
                and unquote(target.fragment) not in pages[path][0]
            ):
                errors.append(f'{rel}: links to a missing section: {link}')
    return errors
