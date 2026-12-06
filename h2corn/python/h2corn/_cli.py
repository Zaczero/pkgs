from __future__ import annotations

import argparse
import importlib.metadata
import os
import sys
from dataclasses import MISSING, dataclass, fields
from pathlib import Path
from typing import NoReturn, TypeAlias, cast

from h2corn._config import (
    CONFIG_PATH_ENV_VAR,
    OPTION_GROUPS,
    RENAMED_OPTIONS,
    Config,
    ConfigOption,
    RequestPolicy,
    bind_from_convenience,
    config_options,
    env_values,
    tcp_bind_convenience,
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
class ImportSettings:
    target: str
    factory: bool = False
    app_dir: Path | None = None
    env_file: Path | None = None


@dataclass(frozen=True, slots=True)
class CliSettings:
    check_config: bool = False
    print_config: bool = False
    reload: bool = False
    reload_dirs: tuple[Path, ...] = ()
    reload_includes: tuple[str, ...] = _DEFAULT_RELOAD_INCLUDE_PATTERNS
    reload_excludes: tuple[str, ...] = _DEFAULT_RELOAD_EXCLUDE_PATTERNS


class _AppendConfigValue(argparse.Action):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: object,
        option_string: str | None = None,
    ):
        current: object = getattr(namespace, self.dest, ())
        items: list[object]
        if self.dest in {'bind', 'request_policies'} and isinstance(current, tuple):
            items = []
        elif isinstance(current, tuple | list):
            existing = cast('tuple[object, ...] | list[object]', current)
            items = (
                list(existing)
                if self.dest == 'request_policies'
                else [str(item) for item in existing]
            )
        else:
            items = []
        if self.dest == 'request_policies':
            if type(values) is not RequestPolicy:
                raise TypeError('request_policies requires a RequestPolicy value')
        elif not isinstance(values, str):
            raise TypeError(f'{self.dest} requires a string value')
        items.append(values)
        setattr(namespace, self.dest, items)


def _add_config_argument(
    container: _ArgumentContainer,
    option: ConfigOption,
    base: Config,
) -> None:
    kwargs: dict[str, Any] = {
        'default': getattr(base, option.name),
        'dest': option.name,
        'help': option.help_text(),
    }
    match option.metadata.cli_action:
        case 'bool':
            kwargs['action'] = argparse.BooleanOptionalAction
        case 'append':
            kwargs['action'] = _AppendConfigValue
            kwargs |= {
                key: value
                for key, value in (
                    ('type', option.metadata.cli_type),
                    ('metavar', option.metadata.cli_metavar),
                )
                if value is not None
            }
        case None:
            kwargs |= {
                key: value
                for key, value in (
                    ('type', option.metadata.cli_type),
                    ('choices', option.metadata.cli_choices),
                    ('metavar', option.metadata.cli_metavar),
                )
                if value is not None
            }
    container.add_argument(*option.cli_flags, **kwargs)


def _add_named_config_arguments(
    container: _ArgumentContainer,
    base: Config,
    option_map: dict[str, ConfigOption],
    names: tuple[str, ...],
):
    for name in names:
        _add_config_argument(container, option_map.pop(name), base)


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
        lines.append(f'{option.name} = {_toml_literal(_toml_value(value))}')
    sys.stdout.write('\n'.join(lines) + '\n')


def build_parser(base: Config, config_path: Path | None) -> argparse.ArgumentParser:
    try:
        version = importlib.metadata.version('h2corn')
    except importlib.metadata.PackageNotFoundError:
        version = 'unknown'

    parser = argparse.ArgumentParser(
        prog='h2corn',
        # argparse spells out every flag it knows, which is 47 wrapped lines
        # here. It prints that before the description and before a parse
        # error, so both arrive below the fold -- a rejected option reads as
        # a wall of syntax with the reason buried under it. The grouped
        # option sections below carry the same information where it is read.
        usage='h2corn [OPTIONS] [target]',
        description=f'h2corn v{version}: ASGI server for Python, built in Rust',
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        'target',
        nargs='?',
        help='The ASGI application to run, e.g., module:app.',
    )
    parser.add_argument(
        '-c',
        '--config',
        type=Path,
        default=config_path,
        help=f'Path to a TOML configuration file. [env: {CONFIG_PATH_ENV_VAR}]',
    )
    parser.add_argument(
        '--version',
        action='version',
        version=f'%(prog)s {version}',
    )
    parser.add_argument(
        '--check-config',
        action='store_true',
        help='Validate configuration, then exit without importing the target or starting the server.',
    )
    parser.add_argument(
        '--print-config',
        action='store_true',
        help='Print the fully resolved configuration, then exit without importing the target or starting the server.',
    )
    option_map = {option.name: option for option in config_options()}
    for group in OPTION_GROUPS:
        section = parser.add_argument_group(group.title)
        if group.title == 'Application':
            section.add_argument(
                '--factory',
                action='store_true',
                help='Construct an application on each running request loop using the zero-argument target.',
            )
            section.add_argument(
                '--app-dir',
                type=Path,
                default=None,
                help='Import the target module from this directory instead of the current working directory.',
            )
            section.add_argument(
                '--env-file',
                type=Path,
                default=None,
                help='Load application environment variables from this file before importing the target.',
            )
        elif group.title == 'Listeners':
            section.add_argument(
                '--host',
                default=argparse.SUPPRESS,
                help='TCP host convenience override for a single listener. When --port is omitted, the base configuration port is reused.',
            )
            section.add_argument(
                '-p',
                '--port',
                type=int,
                default=argparse.SUPPRESS,
                help='TCP port convenience override for a single listener. When --host is omitted, the base configuration host is reused.',
            )
        _add_named_config_arguments(section, base, option_map, group.options)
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
        action=_AppendConfigValue,
        default=(),
        help='Directory to watch for reload. Repeat the flag to add more directories. Overrides the default watch root.',
        metavar='DIR',
    )
    development.add_argument(
        '--reload-include',
        action=_AppendConfigValue,
        default=_DEFAULT_RELOAD_INCLUDE_PATTERNS,
        help='Glob pattern for files that should trigger reload. Repeat the flag to add more patterns.',
        metavar='PATTERN',
    )
    development.add_argument(
        '--reload-exclude',
        action=_AppendConfigValue,
        default=_DEFAULT_RELOAD_EXCLUDE_PATTERNS,
        help='Glob pattern for files or directories that should be ignored by reload. Repeat the flag to add more patterns.',
        metavar='PATTERN',
    )


def _overlay_tcp_bind_sugar(
    base_bind: tuple[str, ...],
    host: object,
    port: object,
) -> tuple[str, ...] | None:
    convenience = tcp_bind_convenience(base_bind)
    if convenience is None:
        return None
    base_host, base_port = convenience
    host_value = base_host if host is MISSING else cast('str', host)
    port_value = base_port if port is MISSING else cast('int', port)
    bind = bind_from_convenience(host_value, port_value)
    assert bind is not None
    return bind


def _apply_tcp_bind_sugar(
    parser: argparse.ArgumentParser,
    args: argparse.Namespace,
    base: Config,
    values: dict[str, Any],
):
    cli_bind: object = getattr(args, 'bind', None)
    host: object = getattr(args, 'host', MISSING)
    port: object = getattr(args, 'port', MISSING)
    if isinstance(cli_bind, list):
        if host is not MISSING or port is not MISSING:
            parser.error('--bind cannot be combined with --host or --port')
        values['bind'] = tuple(cast('list[str]', cli_bind))
        return
    if host is MISSING and port is MISSING:
        return
    bind = _overlay_tcp_bind_sugar(base.bind, host, port)
    if bind is None:
        parser.error('--host/--port require a single TCP listener base configuration')
    values['bind'] = bind


def parse_cli(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[CliSettings, ImportSettings, Config]:
    pre_parser = argparse.ArgumentParser(add_help=False)
    pre_parser.add_argument('-c', '--config', type=Path)
    pre_args, _ = pre_parser.parse_known_args(argv)

    if env is None:
        env = os.environ
    config_path = pre_args.config
    if config_path is None and (raw := env.get(CONFIG_PATH_ENV_VAR)):
        config_path = Path(raw)
    try:
        base = Config.from_toml(config_path) if config_path is not None else Config()
    except (
        ValueError,
        TypeError,
        OSError,
        NotImplementedError,
        ModuleNotFoundError,
    ) as exc:
        parser = build_parser(Config(), config_path)
        if config_path is None:
            parser.error(str(exc))
        parser.error(f'could not load configuration file {config_path}: {exc}')
    try:
        environment_values = env_values(env)
        if environment_values:
            values = {
                option.name: environment_values.get(
                    option.name, getattr(base, option.name)
                )
                for option in config_options()
            }
            host = environment_values.get('host', MISSING)
            port = environment_values.get('port', MISSING)
            if host is not MISSING or port is not MISSING:
                bind = _overlay_tcp_bind_sugar(base.bind, host, port)
                if bind is None:
                    raise ValueError(
                        'host/port environment overrides require a single configured TCP listener'
                    )
                values['bind'] = bind
            base = Config(**values)
    except (
        ValueError,
        TypeError,
        OSError,
        NotImplementedError,
        ModuleNotFoundError,
    ) as exc:
        parser = build_parser(base, config_path)
        parser.error(str(exc))
    parser = build_parser(base, config_path)
    for token in sys.argv[1:] if argv is None else argv:
        if token == '--':
            break
        flag = token.partition('=')[0]
        if flag.startswith('--') and (
            new := RENAMED_OPTIONS.get(flag[2:].replace('-', '_'))
        ):
            parser.error(f'{flag} was renamed to --{new.replace("_", "-")}')
    args = parser.parse_args(argv)
    if args.target is None and not (args.check_config or args.print_config):
        parser.error('target is required')

    values = {option.name: getattr(args, option.name) for option in config_options()}
    values['request_policies'] = tuple(values['request_policies'])
    _apply_tcp_bind_sugar(parser, args, base, values)
    try:
        config = Config(**values)
    except (
        ValueError,
        TypeError,
        OSError,
        NotImplementedError,
        ModuleNotFoundError,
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
        parser.error('--reload requires workers=1')
    return (
        CliSettings(
            check_config=args.check_config,
            print_config=args.print_config,
            reload=args.reload,
            reload_dirs=tuple(Path(item).resolve() for item in args.reload_dir),
            reload_includes=tuple(args.reload_include),
            reload_excludes=tuple(args.reload_exclude),
        ),
        ImportSettings(
            target='' if args.target is None else args.target,
            factory=args.factory,
            app_dir=None if args.app_dir is None else args.app_dir.resolve(),
            env_file=None if args.env_file is None else args.env_file.resolve(),
        ),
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
        from h2corn._lib import prepare_tls
        from h2corn._server import load_tls_material

        # `parse_cli` routes every configuration failure through
        # `parser.error`: one line, exit 2. Validation reached only from here
        # failed differently, escaping as a traceback wrapped around the one
        # line that mattered. The catch stays around validation alone -- a
        # fault raised while *serving* is not a usage error and keeps its
        # traceback.
        try:
            # Same native path as serving: PEM bytes → prepare_tls → server_config.
            prepare_tls(config, load_tls_material(config))
        except (
            OSError,
            TypeError,
            ValueError,
            NotImplementedError,
            ModuleNotFoundError,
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
    serve(import_settings, config)
