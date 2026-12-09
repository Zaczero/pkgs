r"""Keep inline code tokens whole when a line wraps.

Inline code should wrap only at spaces. Browsers also break inside a code token after a
hyphen or question mark, and before an opening bracket or `<` that follows `=` or `]`,
which splits `--root-path`, `lower_bounds=(0,`, `SRID=<code>` or
`scope["extensions"]["tls"]` across lines.
Each such space-free run is wrapped in a `.code-token` span that the shared stylesheet
keeps whole. Table cells keep tokens of any length whole, because a table too wide for its
column stacks its rows instead (`browser/tables.ts`); in prose, longer tokens keep their
natural break points. A token too long for a phone-width line is also marked
`.code-token--wide` and may break there, so a narrow page never scrolls sideways. Such a
token gets `<wbr>` break points at its syntactic boundaries: after an opening bracket, a
comma, `=`, `/` or `.`, and before `::`. Without them a phone breaks wherever the line
ends, splitting `ST_Extent(location)::geometry` inside its `::`.

A bare slash between two code spans, as in `level`/`zoom`, joins them into one run
without a break opportunity, so the browser would split a name inside it on a narrow
line. The hook adds a break opportunity after such a slash instead.

Inside a Markdown table, a backtick code span keeps a `\|` escape literally, so readers
would see the backslash. The hook rejects inline code that still contains `\|`; write a
pipe in a table cell as `<code>a \| b</code>`, whose escape the table extension removes.
"""

from __future__ import annotations

import re
from typing import Any

from bs4 import BeautifulSoup
from bs4.element import NavigableString, Tag

# Characters next to which Chrome breaks inside code: hyphens and dashes, `?`, opening
# brackets and `<`, and the slash and vertical bar that other engines split.
_BREAKER = re.compile(r'[\-\u2010-\u2014?/|([{<]')
_WHITESPACE = re.compile(r'(\s+)')
# Where a phone may break a token longer than its line: after an opening bracket, a comma,
# `=`, `/` or `.`, and before `::`. Never at either end of the token or inside `//`.
_SYNTAX_BREAK = re.compile(r'(?<=[(\[{,=.])(?!$)|(?<=/)(?!/|$)|(?<!^)(?<!:)(?=::)')
# Prose token lengths that fit a list item's line at 320 CSS pixels and at 30em.
_NARROW_LINE = 28
_WIDE_LINE = 44


def _holds(run: str, limit: int | None) -> bool:
    return (
        len(run) > 1
        and (limit is None or len(run) <= limit)
        and _BREAKER.search(run) is not None
    )


def _is_code(node: Any) -> bool:
    """An inline code span, alone or as the whole text of a reference link."""
    if not isinstance(node, Tag) or node.name not in ('code', 'a'):
        return False
    code = node if node.name == 'code' else node.find('code')
    return code is not None and code.get_text() == node.get_text()


def on_page_content(html, *, page, **_kwargs):
    if '<code' not in html:
        return html
    soup = BeautifulSoup(html, 'html.parser')
    for code in soup.find_all('code'):
        if '\\|' in code.get_text() and code.find_parent('pre') is None:
            from properdocs.exceptions import PluginError

            raise PluginError(
                f'{page.file.src_uri}: inline code shows a literal backslash in '
                f'{code.get_text()!r}; in a table write <code>a \\| b</code>'
            )
    changed = False
    for text in soup.find_all(string='/'):
        if (
            _is_code(text.previous_sibling)
            and _is_code(text.next_sibling)
            and text.find_parent('pre') is None
        ):
            text.insert_after(soup.new_tag('wbr'))
            changed = True
    for code in soup.find_all('code'):
        if code.find_parent('pre') is not None:
            continue
        prose = code.find_parent(('td', 'th')) is None
        limit = _WIDE_LINE if prose else None
        for text in code.find_all(string=True):
            runs = _WHITESPACE.split(text)
            if not any(_holds(run, limit) for run in runs):
                continue
            pieces = []
            for run in runs:
                if _holds(run, limit):
                    wide = len(run) > _NARROW_LINE
                    classes = 'code-token code-token--wide' if wide else 'code-token'
                    span = soup.new_tag('span', attrs={'class': classes})
                    if wide:
                        parts = _SYNTAX_BREAK.split(run)
                        for i, part in enumerate(parts):
                            if i:
                                span.append(soup.new_tag('wbr'))
                            span.append(NavigableString(part))
                    else:
                        span.string = run
                    pieces.append(span)
                elif run:
                    pieces.append(NavigableString(run))
            text.replace_with(*pieces)
            changed = True
    return str(soup) if changed else html
