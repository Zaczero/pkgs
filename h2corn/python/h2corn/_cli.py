from __future__ import annotations

import argparse
import importlib.metadata
import os
import sys
from dataclasses import dataclass, field, fields, replace
from pathlib import Path
from typing import NoReturn, TypeAlias, cast

from h2corn._config import (
    CONFIG_PATH_ENV_VAR,
    CONVENIENCE_KEYS,
    CONVENIENCE_PARSERS,
    OPTION_GROUPS,
    UNSET_ENV_VAR,
    Config,
    ConfigLayer,
    ConfigOption,
    ImportSettings,
    RequestPolicy,
    config_options,
    config_source_names,
    import_options,
    nonempty_path_text,
    parse_path,
    resolve_config,
    unsettable_options,
)
from h2corn._log import Event, set_format
from h2corn._systemd import notification_configured

TYPE_CHECKING = False

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence
    from typing import Any, Protocol

    class _ArgumentContainer(Protocol):
        def add_argument(
            self,
            *args: str,
            **kwargs: Any,
        ) -> argparse.Action: ...


_DEFAULT_RELOAD_INCLUDE_PATTERNS = ('*.py',)
_DEFAULT_RELOAD_EXCLUDE_PATTERNS = ('.*', '.py[cod]', '.sw.*', '~*')
_TomlLiteralValue: TypeAlias = (
    bool
    | str
    | int
    | float
    | dict[str, '_TomlLiteralValue']
    | tuple['_TomlLiteralValue', ...]
    | list['_TomlLiteralValue']
)


@dataclass(frozen=True, slots=True)
class CliSettings:
    check_config: bool = False
    print_config: bool = False
    reload: bool = False
    reload_dirs: tuple[Path, ...] = ()
    reload_includes: tuple[str, ...] = _DEFAULT_RELOAD_INCLUDE_PATTERNS
    reload_excludes: tuple[str, ...] = _DEFAULT_RELOAD_EXCLUDE_PATTERNS
    option_names: Mapping[str, str] | None = field(
        default=None, compare=False, repr=False
    )


def _remember_option(namespace: argparse.Namespace, dest: str, flag: str | None) -> str:
    if flag is None:
        return dest
    names: dict[str, str] | None = getattr(namespace, '_config_option_names', None)
    if names is None:
        names = {}
        namespace._config_option_names = names
    names[dest] = flag
    return flag


class _ConfigBool(argparse.BooleanOptionalAction):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> None:
        _remember_option(namespace, self.dest, option_string)
        super().__call__(parser, namespace, values, option_string)


class _ConfigValue(argparse.Action):
    def __init__(
        self,
        *args: Any,
        config_parse: Callable[[str], object] | None = None,
        append: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.config_parse = config_parse
        self.append = append

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: object,
        option_string: str | None = None,
    ) -> None:
        if not isinstance(values, str):
            raise TypeError('a configuration flag requires one string argument')
        label = _remember_option(namespace, self.dest, option_string)
        if self.config_parse is not None:
            try:
                with config_source_names({self.dest: label}):
                    value = self.config_parse(values)
            except (TypeError, ValueError, OverflowError) as exc:
                message = str(exc)
                parser.error(
                    message
                    if message.startswith(label + ' ')
                    else f'{label}: {message}'
                )
        else:
            value = values
        if not self.append:
            setattr(namespace, self.dest, value)
            return
        # Inherited values are immutable; the first occurrence owns a new list.
        current: object = getattr(namespace, self.dest, ())
        items: list[object]
        if isinstance(current, list):
            items = cast('list[object]', current)
        else:
            items = []
            setattr(namespace, self.dest, items)
        if isinstance(value, tuple):
            items.extend(cast('tuple[object, ...]', value))
        else:
            items.append(value)


def _add_config_argument(
    container: _ArgumentContainer,
    option: ConfigOption,
) -> None:
    kwargs: dict[str, Any] = {
        'default': option.default,
        'dest': option.name,
        'help': option.help_text(),
    }
    meta = option.metadata
    if meta.cli_action == 'bool':
        kwargs['action'] = _ConfigBool
    else:
        kwargs |= {
            'action': _ConfigValue,
            'config_parse': meta.cli_type,
            'append': meta.cli_action == 'append',
            'choices': meta.cli_choices,
            'metavar': meta.cli_metavar,
        }
    container.add_argument(*option.cli_flags, **kwargs)


def _toml_value(value: object) -> _TomlLiteralValue:
    if isinstance(value, Path):
        return os.fspath(value)
    if isinstance(value, RequestPolicy):
        return {
            config_field.name: _toml_value(field_value)
            for config_field in fields(value)
            if (field_value := getattr(value, config_field.name)) is not None
        }
    if isinstance(value, bool | str | int | float):
        return value
    if isinstance(value, tuple | list):
        items = cast('tuple[object, ...] | list[object]', value)
        return tuple(_toml_value(item) for item in items)
    raise TypeError(f'unsupported configuration value: {value!r}')


_TOML_SHORTHAND_ESCAPES = {
    '\\': '\\\\',
    '"': '\\"',
    '\b': '\\b',
    '\f': '\\f',
    '\n': '\\n',
    '\r': '\\r',
    '\t': '\\t',
}


def _toml_escape_char(char: str) -> str:
    """Escape one character for a TOML basic string.

    TOML forbids raw control characters, and only some of them have a
    shorthand — the rest need `\\uXXXX`, or `--print-config` emits output that
    is not valid TOML.
    """
    shorthand = _TOML_SHORTHAND_ESCAPES.get(char)
    if shorthand is not None:
        return shorthand
    if char < ' ' or char == '\x7f':
        return f'\\u{ord(char):04X}'
    return char


def _toml_literal(value: _TomlLiteralValue) -> str:
    match value:
        case True:
            return 'true'
        case False:
            return 'false'
        case str():
            return '"' + ''.join(map(_toml_escape_char, value)) + '"'
        case int() | float():
            return str(value)
        case dict() as items:
            return (
                '{ '
                + ', '.join(
                    f'{key} = {_toml_literal(item)}' for key, item in items.items()
                )
                + ' }'
            )
        case tuple() | list():
            return f'[{", ".join(_toml_literal(item) for item in value)}]'


def _fail(message: str) -> NoReturn:
    """Report an operator error the way `parse_cli` does: one line, exit 2."""
    Event.CLI_ERROR.log('h2corn: error: {detail}', detail=message)
    raise SystemExit(2)


def _print_config(config: Config) -> None:
    lines: list[str] = []
    for option in config_options():
        value: object = getattr(config, option.name)
        if value is None:
            if option.default is not None:
                lines.append(f'{option.name} = "none"')
            continue
        literal = (
            oct(cast('int', value))
            if option.is_octal
            else _toml_literal(_toml_value(value))
        )
        lines.append(f'{option.name} = {literal}')
    sys.stdout.write('\n'.join(lines) + '\n')


def build_parser() -> argparse.ArgumentParser:
    try:
        version = importlib.metadata.version('h2corn')
    except importlib.metadata.PackageNotFoundError:
        version = 'unknown'

    parser = argparse.ArgumentParser(
        prog='h2corn',
        allow_abbrev=False,
        # argparse spells out every flag it knows, which is 47 wrapped lines
        # here. It prints that before the description and before a parse
        # error, so both arrive below the fold -- a rejected option reads as
        # a wall of syntax with the reason buried under it. The grouped
        # option sections below carry the same information where it is read.
        usage='h2corn [OPTIONS] [target]',
        description=(
            f'h2corn v{version}: ASGI server for Python, built in Rust. '
            'List flags replace inherited values; repeat a flag to add entries.'
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        'target',
        nargs='?',
        help='ASGI target in module:app form. Use --factory for a zero-argument constructor.',
    )
    parser.add_argument(
        '-c',
        '--config',
        action=_ConfigValue,
        config_parse=parse_path,
        help=f'TOML configuration file. [env: {CONFIG_PATH_ENV_VAR}]',
    )
    parser.add_argument(
        '--unset',
        action='append',
        metavar='OPTION',
        help=(
            'Unset a lower-precedence value (repeatable). Accepted options: '
            f'{", ".join(unsettable_options())}. '
            f'[env: {UNSET_ENV_VAR} accepts comma-separated names]'
        ),
    )
    parser.add_argument(
        '--version',
        action='version',
        version=f'%(prog)s {version}',
    )
    parser.add_argument(
        '--check-config',
        action='store_true',
        help='Check settings, TLS files, and process user and group without importing the target or starting the server.',
    )
    parser.add_argument(
        '--print-config',
        action='store_true',
        help='Print resolved server settings as TOML, excluding the target and application loading options, then exit.',
    )
    option_map = {option.name: option for option in config_options()}
    for group in OPTION_GROUPS:
        section = parser.add_argument_group(group.title)
        if group.title == 'Application':
            for option in import_options():
                _add_config_argument(section, option)
        elif group.title == 'Listeners':
            section.add_argument(
                '--host',
                action=_ConfigValue,
                default=argparse.SUPPRESS,
                help='TCP host override for a single listener. Reuses the base port unless --port is set. Rejected with --bind. [env: H2CORN_HOST; rejected with H2CORN_BIND]',
            )
            section.add_argument(
                '-p',
                '--port',
                action=_ConfigValue,
                config_parse=CONVENIENCE_PARSERS['port'],
                default=argparse.SUPPRESS,
                help='TCP port override for a single listener. Reuses the base host unless --host is set. Rejected with --bind. [env: H2CORN_PORT; rejected with H2CORN_BIND]',
            )
        for name in group.options:
            _add_config_argument(section, option_map.pop(name))
        if group.title == 'Application':
            _add_development_arguments(parser)

    assert not option_map, f'unhandled config options: {", ".join(sorted(option_map))}'
    return parser


def _add_development_arguments(parser: argparse.ArgumentParser) -> None:
    development = parser.add_argument_group('Development')
    development.add_argument(
        '--reload',
        action='store_true',
        help='Restart the server when watched Python files change. Development only.',
    )
    development.add_argument(
        '--reload-dir',
        action=_ConfigValue,
        config_parse=nonempty_path_text,
        append=True,
        default=(),
        help='Watch this directory instead of the default reload root. Repeat for multiple directories.',
        metavar='DIR',
    )
    development.add_argument(
        '--reload-include',
        action=_ConfigValue,
        append=True,
        default=_DEFAULT_RELOAD_INCLUDE_PATTERNS,
        help='Glob for files that trigger reload. Replaces the default patterns. Repeat to add more.',
        metavar='PATTERN',
    )
    development.add_argument(
        '--reload-exclude',
        action=_ConfigValue,
        append=True,
        default=_DEFAULT_RELOAD_EXCLUDE_PATTERNS,
        help='Glob for files or directories to ignore. Replaces the default patterns. Repeat to add more.',
        metavar='PATTERN',
    )


def parse_cli(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[CliSettings, ImportSettings, Config]:
    # Help and version must work even when a configured file or variable is
    # invalid. Parser defaults describe the schema, not inherited settings.
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.target is None and not (args.check_config or args.print_config):
        parser.error('target is required')

    if env is None:
        env = os.environ
    cli_names: Mapping[str, str] = getattr(args, '_config_option_names', {})
    server_keys = {option.name for option in config_options()} | CONVENIENCE_KEYS
    flags = ConfigLayer()
    for key in server_keys & cli_names.keys():
        value = getattr(args, key)
        flags.values[key] = (
            tuple(cast('list[object]', value)) if isinstance(value, list) else value
        )
        flags.names[key] = cli_names[key]
    try:
        flags.unset(args.unset or (), '--unset')
        config, names = resolve_config(
            Config,
            args.config,
            env,
            flags=flags,
            path_label=cli_names.get('config', '--config'),
        )
        for option in import_options():
            if (raw := env.get(option.env_var)) is not None:
                value = option.parse(raw, option.env_var)
                if option.name not in cli_names:
                    setattr(args, option.name, value)
        imports = ImportSettings(
            target=args.target,
            factory=args.factory,
            app_dir=None if args.app_dir is None else args.app_dir.resolve(),
            env_file=None if args.env_file is None else args.env_file.resolve(),
        )
    except (
        ValueError,
        TypeError,
        OSError,
        NotImplementedError,
        ModuleNotFoundError,
        OverflowError,
    ) as exc:
        parser.error(str(exc))
    if args.reload and (args.check_config or args.print_config):
        parser.error(
            '--reload cannot be combined with --check-config or --print-config'
        )
    if (
        args.reload_dir
        or args.reload_include != _DEFAULT_RELOAD_INCLUDE_PATTERNS
        or args.reload_exclude != _DEFAULT_RELOAD_EXCLUDE_PATTERNS
    ) and not args.reload:
        parser.error(
            '--reload-dir, --reload-include, and --reload-exclude require --reload'
        )
    if args.reload and config.workers != 1:
        parser.error(
            f'--reload requires {names.get("workers", "workers")} to be 1 process'
        )
    return (
        CliSettings(
            check_config=args.check_config,
            print_config=args.print_config,
            reload=args.reload,
            reload_dirs=tuple(Path(item).resolve() for item in args.reload_dir),
            reload_includes=tuple(args.reload_include),
            reload_excludes=tuple(args.reload_exclude),
            option_names=names,
        ),
        imports,
        config,
    )


def run_cli(
    serve: Callable[[ImportSettings, Config], None],
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
) -> None:
    cli_settings, import_settings, config = parse_cli(argv, env)
    # Publish before anything else can log: the supervisor and reloader emit
    # from callbacks that hold no configuration.
    set_format(config.log_format)
    if cli_settings.print_config:
        _print_config(config)
        return
    if cli_settings.check_config:
        from h2corn._lib import prepare_config
        from h2corn._server import load_tls_material, resolve_process_identity

        # `parse_cli` routes every configuration failure through
        # `parser.error`: one line, exit 2. Validation reached only from here
        # failed differently, escaping as a traceback wrapped around the one
        # line that mattered. The catch stays around validation alone -- a
        # fault raised while *serving* is not a usage error and keeps its
        # traceback.
        try:
            # Same native path as serving: PEM bytes → prepare_config → server_config.
            with config_source_names(cli_settings.option_names or {}):
                resolve_process_identity(config)
                prepare_config(config, load_tls_material(config))
        except (
            OSError,
            TypeError,
            ValueError,
            NotImplementedError,
            ModuleNotFoundError,
            OverflowError,
        ) as error:
            _fail(str(error))
        return
    if cli_settings.reload:
        from h2corn._reload import serve_with_reload

        if sys.platform not in {'linux', 'darwin'}:
            # Checked here so an unsupported platform reads as the operator
            # error it is, rather than a traceback out of the watcher factory.
            _fail('reload is currently supported only on Linux and macOS')
        if notification_configured():
            # Under `Type=notify` the watcher is the main PID while the
            # supervisor that actually knows when workers are serving is its
            # child, and systemd's default `NotifyAccess=main` discards a
            # child's READY -- so the unit would hang in `activating`.
            # `NotifyAccess=all` is not a workaround either: every retiring
            # reload child would then send STOPPING for the whole unit.
            _fail(
                'reload cannot be combined with a systemd Type=notify unit; '
                'drop --reload, or set Type=exec and manage restarts with '
                'systemctl'
            )
        serve_with_reload(
            import_settings,
            config,
            reload_dirs=cli_settings.reload_dirs,
            reload_includes=cli_settings.reload_includes,
            reload_excludes=cli_settings.reload_excludes,
            argv=argv,
            env=env,
        )
        return
    # The CLI resolves relative to its working directory. Programmatic
    # run() leaves sys.path alone, just like an ordinary Python import.
    if import_settings.app_dir is None:
        import_settings = replace(import_settings, app_dir=Path.cwd())
    serve(import_settings, config)
