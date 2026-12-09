"""Keep a value with what it measures when prose wraps.

A line break between `253` and `ms`, between a multiplier such as 2.71 with its
multiplication sign and `asyncpg`, or between `PostgreSQL` and `19` separates a figure from
its unit, a multiplier from its subject or a release from its product. The hook replaces the
space in such a pair with a no-break space in page text.
Code, preformatted text, keyboard input, sample output, scripts, styles and inline SVG keep
their text unchanged.

A name binds to a version when the version has two or more dots (`asyncpg 0.32.0`), or when
the name is capitalized and either the version has a dot (`Python 3.11`) or the name has an
inner capital (`PostgreSQL 19`). Ordinary prose such as `Fetching 524,288` or `Step 3`
keeps its break.
"""

from __future__ import annotations

import re

from bs4 import BeautifulSoup
from bs4.element import NavigableString

_NBSP = '\N{NO-BREAK SPACE}'
_KEEP = ('code', 'pre', 'kbd', 'samp', 'script', 'style', 'svg', 'math', 'textarea')
_UNIT = re.compile(
    r'(?<=\d) (?=(?:ns|µs|μs|ms|s|min|h|B|kB|KB|KiB|MB|MiB|GB|GiB|TB|TiB'
    r'|km|m|cm|mm|Hz|kHz|MHz|GHz|px)(?![\w]))'
)
_MULTIPLIER = re.compile(r'(?<=\d\N{MULTIPLICATION SIGN}) (?=\S)')
_RELEASE = re.compile(r'\b([A-Za-z][\w+-]*) (\d+(?:\.\d+)*)\b')


def _release(match: re.Match[str]) -> str:
    name, version = match.groups()
    dots = version.count('.')
    named = name[0].isupper() and (dots or any(c.isupper() for c in name[1:]))
    return f'{name}{_NBSP}{version}' if dots >= 2 or named else match[0]


def _bind(text: str) -> str:
    text = _UNIT.sub(_NBSP, text)
    text = _MULTIPLIER.sub(_NBSP, text)
    return _RELEASE.sub(_release, text)


def on_page_content(html, **_kwargs):
    if not any(c.isdigit() for c in html):
        return html
    soup = BeautifulSoup(html, 'html.parser')
    changed = False
    for text in soup.find_all(string=True):
        if type(text) is not NavigableString or text.find_parent(_KEEP) is not None:
            continue
        bound = _bind(text)
        if bound != text:
            text.replace_with(NavigableString(bound))
            changed = True
    return str(soup) if changed else html
