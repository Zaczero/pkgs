from __future__ import annotations

from functools import wraps
from html import unescape
from random import getrandbits

from htmlmin import Minifier
from jinja2.ext import Extension

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable, Collection
    from typing import TypedDict, TypeVar, Unpack

    from htmlmin.parser import HTMLMinParser
    from jinja2 import BaseLoader, Environment

    _Loader = TypeVar('_Loader', bound=BaseLoader)

    class _HTMLMinKwargs(TypedDict, total=False):
        remove_comments: bool
        remove_empty_space: bool
        remove_all_empty_space: bool
        reduce_empty_attributes: bool
        reduce_boolean_attributes: bool
        remove_optional_attribute_quotes: bool
        convert_charrefs: bool
        keep_pre: bool
        pre_tags: Collection[str]
        pre_attr: str
        cls: type[HTMLMinParser]


__version__ = '2.0.5'
__all__ = ('minify_loader',)


def _make_placeholder_prefix(source: str) -> str:
    """Return a per-template placeholder prefix absent from raw and decoded source."""
    unescaped = unescape(source) if '&' in source else None

    while True:
        prefix = f'j2h{getrandbits(32):08x}`'
        if prefix not in source and (unescaped is None or prefix not in unescaped):
            return prefix


def _restore_placeholders_checked(
    source: str,
    placeholder_prefix: str,
    lookup: list[str],
) -> str | None:
    """Restore placeholders only when every protected Jinja span survived intact."""
    parts = source.split(placeholder_prefix)
    if len(parts) - 1 != len(lookup):
        return None
    out = [parts[0]]
    append = out.append

    for expected_index, part in enumerate(parts[1:]):
        index_text, sep, rest = part.partition('z')
        if not sep or not index_text.isascii() or not index_text.isdigit():
            return None
        if int(index_text) != expected_index:
            return None
        append(lookup[expected_index])
        append(rest)

    return ''.join(out)


def _protect_jinja_syntax(
    source: str,
    environment: Environment,
    template: str,
    path: str | None,
) -> tuple[str, list[str], str] | None:
    """Replace lexer-owned Jinja spans with placeholders before minification."""
    placeholder_prefix = ''
    lookup: list[str] = []
    out: list[str] = []
    parts: list[str] | None = None
    end_token: str | None = None

    def add_placeholder(value: str) -> str:
        nonlocal placeholder_prefix
        if not placeholder_prefix:
            placeholder_prefix = _make_placeholder_prefix(source)

        id_ = len(lookup)
        lookup.append(value)
        return f'{placeholder_prefix}{id_:05d}z'

    for _, token, value in environment.lex(source, template, path):
        if parts is not None:
            parts.append(value)
            if token == end_token:
                out.append(add_placeholder(''.join(parts)))
                parts = None
                end_token = None
            continue

        if token == 'data':
            out.append(value)
        elif token.endswith('_begin'):
            if token in {'linestatement_begin', 'linecomment_begin'} and out:
                line_start = out[-1].rfind('\n')
                if line_start != -1:
                    parts = [out[-1][line_start:], value]
                    out[-1] = out[-1][:line_start]
                else:
                    parts = [value]
            else:
                parts = [value]
            end_token = f'{token.removesuffix("begin")}end'
        else:
            raise RuntimeError(f'unexpected Jinja token outside tag: {token}')

    if parts is not None:
        return None

    return ''.join(out), lookup, placeholder_prefix


def minify_loader(
    loader: _Loader,
    /,
    **kwargs: Unpack[_HTMLMinKwargs],
) -> _Loader:
    """
    Minify HTML source loaded through a Jinja2 loader's get_source method.

    Wraps the loader's get_source method to apply HTML minification while
    preserving Jinja2 syntax. The minification occurs at template load time,
    before Jinja2 compilation. Each source load owns its parser; cached renders
    do not repeat minification. Wrap source-backed children of ChoiceLoader or
    PrefixLoader. ModuleLoader and Environment.from_string bypass this boundary.
    Environments with a custom extension preprocessor load unminified source.
    Dynamic rendered values are not minified or sanitized.

    Args:
        loader: Jinja2 loader instance to wrap in place.
        **kwargs: Options forwarded to ``htmlmin2.Minifier`` on each source
            load: ``remove_comments``, ``remove_empty_space``,
            ``remove_all_empty_space``, ``reduce_empty_attributes``,
            ``reduce_boolean_attributes``, ``remove_optional_attribute_quotes``,
            ``convert_charrefs``, ``keep_pre``, ``pre_tags``, ``pre_attr``, and
            ``cls``.

    Returns:
        The same loader instance with ``get_source`` replaced in place.

    Raises:
        Exception: Source-loader, Jinja2, and ``htmlmin2`` errors propagate.
    """
    if 'pre_tags' in kwargs:
        kwargs['pre_tags'] = tuple(kwargs['pre_tags'])

    super_get_source = loader.get_source

    @wraps(super_get_source)
    def get_source(
        environment: Environment,
        template: str,
    ) -> tuple[str, str | None, Callable[[], bool] | None]:
        source, path, up_to_date = super_get_source(environment, template)
        # Jinja compiles preprocessed source, but Environment.lex reads it as-is.
        # Leave preprocessors the original source and let Jinja run them once.
        if any(
            type(extension).preprocess is not Extension.preprocess
            for extension in environment.extensions.values()
        ):
            return source, path, up_to_date
        protected = _protect_jinja_syntax(source, environment, template, path)
        if protected is None:
            return source, path, up_to_date

        protected_source, lookup, placeholder_prefix = protected
        del protected
        minified = Minifier(**kwargs).minify(protected_source)

        if lookup:
            restored = _restore_placeholders_checked(
                minified, placeholder_prefix, lookup
            )
            if restored is None:
                return source, path, up_to_date
            return restored, path, up_to_date

        return minified, path, up_to_date

    loader.get_source = get_source
    return loader
