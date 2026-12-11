"""Highlight SQL written inside Python string literals in rendered code blocks.

Pygments colours a query passed to a Python call as one string. This hook finds string
literals that open with an SQL statement keyword and lexes their contents as PostgreSQL,
leaving the quotes, prefixes and f-/t-string interpolations as Python. Adjacent literals
joined by implicit concatenation continue the same statement.
"""

from __future__ import annotations

import re

from bs4 import BeautifulSoup, Tag
from bs4.element import NavigableString
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import PostgresLexer

_BLOCKS = '.language-python pre code, .language-pycon pre code'
_STRING_CLASSES = frozenset({'s', 's1', 's2', 'sd', 'sa', 'sb', 'se'})
_OPENING = re.compile(r"""[A-Za-z]{0,2}(\"\"\"|'''|"|')""")
# Upper case only: a statement keyword followed by whitespace, never a capitalised word.
_STATEMENT = re.compile(
    r'\s*(?:SELECT|INSERT|UPDATE|DELETE|MERGE|WITH|VALUES|COPY|CREATE|ALTER|DROP'
    r'|TRUNCATE|LISTEN|UNLISTEN|NOTIFY|SET|RESET|SHOW|EXPLAIN|CALL|LOCK|REFRESH'
    r'|GRANT|REVOKE|PREPARE|EXECUTE|DEALLOCATE|DECLARE|FETCH|ANALYZE|VACUUM)(?:\s|$)'
)
_LEXER = PostgresLexer(stripnl=False, ensurenl=False)
_FORMATTER = HtmlFormatter(nowrap=True)


def on_page_content(html, **_kwargs):
    if 'language-py' not in html:
        return html
    soup = BeautifulSoup(html, 'html.parser')
    changed = False
    for code in soup.select(_BLOCKS):
        changed |= _highlight_block(code)
    return str(soup) if changed else html


def _token_class(node: NavigableString) -> str | None:
    parent = node.parent
    if not isinstance(parent, Tag) or parent.name != 'span':
        return None
    classes = parent.get('class') or []
    return classes[0] if classes else None


def _highlight_block(code: Tag) -> bool:
    changed = False
    in_statement = False  # inside a literal, or a run of literals, holding SQL
    quote: str | None = None  # delimiter of the literal that is open
    decided = False  # whether the open literal's first text has been classified
    depth = 0  # f-/t-string interpolation nesting
    for node in [n for n in code.descendants if isinstance(n, NavigableString)]:
        text = str(node)
        token = _token_class(node)
        if token == 'si' and text in {'{', '}'}:
            depth += 1 if text == '{' else -1
            continue
        if depth > 0 or token in {'sa', 'se', 'si'}:
            continue
        if token not in _STRING_CLASSES:
            if text.strip():
                in_statement, quote = False, None
            continue

        lead = ''
        if quote is None:
            opening = _OPENING.match(text)
            if opening is None:
                in_statement = False
                continue
            quote = opening[1]
            decided = in_statement
            lead, text = text[: opening.end()], text[opening.end() :]
        trail = ''
        if quote is not None and text.endswith(quote):
            trail, text, quote = quote, text[: -len(quote)], None
        if not text.strip():
            continue
        if not decided:
            # A triple-quoted query may start on the line after its delimiter.
            decided, in_statement = True, _STATEMENT.match(text) is not None
        if not in_statement:
            continue

        # The lexer collapses indentation, which a continued query relies on.
        body = text.lstrip()
        lead += text[: len(text) - len(body)]
        markup = highlight(body, _LEXER, _FORMATTER)
        if not text.endswith('\n'):
            markup = markup.removesuffix('\n')
        fragment = BeautifulSoup(f'<span class="sql">{markup}</span>', 'html.parser')
        for error in fragment.select('.err'):
            error.unwrap()
        node.replace_with(lead, fragment, trail)
        changed = True
    return changed
