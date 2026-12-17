"""Python constructor facts for h2corn's generated configuration reference."""

from __future__ import annotations

import inspect
import types
from functools import cache
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints

from h2corn._config import Config, ConfigOption, config_options


def format_type(annotation: Any) -> str:
    if annotation is Any:
        return 'Any'
    if annotation is type(None):
        return 'None'

    origin = get_origin(annotation)
    arguments = get_args(annotation)
    if origin in {Union, types.UnionType}:
        return ' | '.join(format_type(argument) for argument in arguments)
    if origin is Literal:
        return 'Literal[' + ', '.join(repr(argument) for argument in arguments) + ']'
    if origin is tuple and len(arguments) == 2 and arguments[1] is Ellipsis:
        return f'tuple[{format_type(arguments[0])}, ...]'
    if origin is not None:
        name = getattr(origin, '__qualname__', getattr(origin, '__name__', str(origin)))
        return (
            f'{name}['
            + ', '.join(format_type(argument) for argument in arguments)
            + ']'
        )
    if isinstance(annotation, type):
        return annotation.__qualname__
    return str(annotation).removeprefix('typing.')


@cache
def _stored_types() -> dict[str, Any]:
    return get_type_hints(Config)


def stored_type(name: str) -> Any:
    return _stored_types()[name]


@cache
def _python_inputs() -> dict[str, Any]:
    parameters = inspect.signature(Config).parameters
    resolved = get_type_hints(Config.__init__)
    options = config_options()
    if list(parameters) != [option.name for option in options]:
        raise RuntimeError('Config constructor and option schema disagree on fields')
    for option in options:
        name = option.name
        param = parameters[name]
        if (
            param.kind is not inspect.Parameter.KEYWORD_ONLY
            or type(param.default) is not type(option.default)
            or param.default != option.default
            or name not in resolved
        ):
            raise RuntimeError(
                f'Config constructor and option schema disagree on {name}'
            )
        annotation = resolved[name]
        if option.metadata.cli_choices is not None and (
            get_origin(annotation) is not Literal
            or get_args(annotation) != option.metadata.cli_choices
        ):
            raise RuntimeError(
                f'Config constructor and --help disagree on accepted values for {name}'
            )
    return resolved


def python_input_type(option: ConfigOption) -> Any:
    return _python_inputs()[option.name]


def python_constructor_description() -> str:
    _python_inputs()
    return '`Config(...)` takes keyword-only options.'
