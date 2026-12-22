"""Generate configuration reference."""

from __future__ import annotations

import sys
from html import escape
from pathlib import Path
from typing import Any

import mkdocs_gen_files

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from h2corn._cli import build_parser
from h2corn._config import (
    OPTION_GROUPS,
    UNSET_ENV_VAR,
    ConfigOption,
    OptionMetadata,
    config_options,
    import_options,
    unsettable_options,
)

from tools.docs.config_reference import (
    format_type,
    python_constructor_description,
    python_input_type,
    stored_type,
)


def _format_default(value: Any, *, octal: bool = False) -> str:
    if octal and value is not None:
        return f'`{value:#o}`'
    return f'`{value!r}`'


def _format_type_cell(annotation: Any) -> str:
    return '<code>' + escape(format_type(annotation)).replace('|', '&#124;') + '</code>'


def _format_cli(option: ConfigOption) -> str:
    flags = ', '.join(f'`{flag}`' for flag in option.cli_flags)
    if option.metadata.cli_action == 'bool':
        # argparse_bool produces both --flag and --no-flag.
        primary = option.cli_flags[-1]
        flags = f'`{primary}` / `{primary[:2]}no-{primary[2:]}`'
    return flags


def _format_choices(meta: OptionMetadata) -> str | None:
    if meta.cli_choices:
        return ', '.join(f'`{c}`' for c in meta.cli_choices)
    if meta.cli_action == 'bool':
        return '`true`, `false`'
    return None


def _option_section(option: ConfigOption) -> str:
    meta = option.metadata
    rows = [
        f'### `{option.name}` {{ #option-{option.name} }}',
        '',
        meta.doc,
        *(
            [
                '',
                f'Use [`--unset {option.name}`](#command-unset) to clear a lower-precedence value. '
                'An empty value is an error; "none" is a literal value.',
            ]
            if meta.can_unset
            else []
        ),
        '',
        '| | |',
        '| --- | --- |',
        f'| **Default** | {_format_default(option.default, octal=option.is_octal)} |',
        f'| **Python input** | {_format_type_cell(python_input_type(option))} |',
        f'| **Normalized value** | {_format_type_cell(stored_type(option.name))} |',
        f'| **CLI** | {_format_cli(option)} |',
        f'| **Environment variable** | `{option.env_var}` |',
        f'| **TOML key** | `{option.name}` |',
    ]
    if meta.normalize.__doc__:
        rows.append(
            '| **Python normalization** | '
            + ' '.join(meta.normalize.__doc__.split()).replace('|', '&#124;')
            + ' |'
        )
    choices = _format_choices(meta)
    if choices is not None:
        rows.append(f'| **Choices** | {choices} |')
    rows.append('')
    # Trailing blank line so the next option heading is not absorbed into
    # this table (Markdown tables continue until a blank line).
    return '\n'.join(rows) + '\n'


def _intro_section() -> str:
    return (
        '---\n'
        'title: Configuration\n'
        'description: Look up h2corn flags, environment variables, and TOML settings for listeners, workers, timeouts, and request limits, including defaults and precedence.\n'
        '---\n\n'
        '# Configuration\n\n'
        'Set server options with `h2corn` flags, `H2CORN_*` environment '
        'variables, or a TOML file selected by `--config` or `H2CORN_CONFIG`. '
        'Long flags use the full spelling shown below. '
        'Flags override environment variables, which override the TOML file. '
        'Options with no configured value use their defaults. A list from a higher '
        'source replaces the whole list from a lower source. Repeat a list flag to '
        'add entries within the same invocation; to keep an inherited entry, '
        'pass it explicitly with the flag.\n\n'
        'Each source must use known options and valid individual values. '
        'Requirements between options apply to the final settings. For example, '
        'you can set `max_requests_jitter` in TOML and supply the required '
        '`max_requests` with `H2CORN_MAX_REQUESTS` or `--max-requests`.\n\n'
        '`--host` / `--port` and `H2CORN_HOST` / `H2CORN_PORT` are shortcuts for '
        'one TCP listener. In Python, set `bind` on `Config` or use '
        '[`with_tcp()`][h2corn.Config.with_tcp] to change one component. '
        'See [`--host`](#command-host) and [`--port`](#command-port) '
        'for how they interact with `bind`. h2corn rejects `H2CORN_BIND` '
        'combined with `H2CORN_HOST` or `H2CORN_PORT`.\n\n'
        + python_constructor_description()
        + ' Pass built-in `int` or `bool` values to integer or boolean options, '
        'not strings. The constructor does not read flags, the environment, '
        'or a TOML file.\n\n'
        '## Option index\n\n'
        '<div class="option-index" markdown>\n\n'
    )


def _index_table() -> str:
    rows = ['| Option | Default | CLI |', '| --- | --- | --- |']
    rows.extend(
        f'| [`{option.name}`](#option-{option.name}) | '
        f'{_format_default(option.default, octal=option.is_octal)} | '
        f'{_format_cli(option)} |'
        for option in config_options()
    )
    return '\n'.join(rows) + '\n\n</div>\n\n'


def _factories_section() -> str:
    return (
        '## Building a `Config` programmatically\n\n'
        'Use [`Config.load()`][h2corn.Config.load] for the same server settings as '
        'the CLI without flags. It reads the TOML file named by `H2CORN_CONFIG` '
        '(if set), then applies `H2CORN_*` overrides. `Config.load("service.toml")` '
        'selects a file like `--config service.toml`. Pass `env=` to replace '
        'the process environment for both file selection and overrides. '
        'Choose the application and factory mode separately.\n\n'
        'A [`Config`][h2corn.Config] cannot be changed after construction. '
        'To read **only one source**, use '
        '[`Config.from_env()`][h2corn.Config.from_env] for environment variables, '
        '[`Config.from_mapping()`][h2corn.Config.from_mapping] for a mapping, or '
        '[`Config.from_toml()`][h2corn.Config.from_toml] for a TOML file.\n\n'
    )


def _command_section() -> str:
    """Render parser flags that are not Config fields."""
    option_names = {option.name for option in config_options()}
    parser = build_parser()
    loading = {option.name: option for option in import_options()}
    entries: list[str] = []
    meanings = {
        'config': 'Read server options from this TOML file. Overrides `H2CORN_CONFIG`. Empty paths are rejected.',
        'unset': (
            'Clear a lower-precedence value with one option name per flag (repeatable), '
            f'or set `{UNSET_ENV_VAR}` to a comma-separated list of names to clear '
            'values from TOML. Option names use the TOML spelling: '
            + ', '.join(f'[`{name}`](#option-{name})' for name in unsettable_options())
            + '. You cannot set and unset the same option on the command line or in the '
            'environment. Empty values are errors, not an instruction to unset.'
        ),
        'reload': 'Watch application files and restart one development worker.',
        'reload_dir': 'Add a development reload directory; repeatable. Empty paths are rejected.',
        'reload_include': 'Glob for files that trigger reload. The first flag replaces the default patterns; repeat to add patterns.',
        'reload_exclude': 'Glob for files or directories to ignore. The first flag replaces the default patterns; repeat to add patterns.',
        'check_config': 'Validate configuration, TLS material, and process user and group, then exit without importing the application or binding listeners.',
        'print_config': 'Print resolved server settings as TOML, then exit. The target, application loading options and development flags are not server settings.',
        'version': 'Print the installed h2corn version, then exit.',
        'help': 'Print command help with built-in defaults, then exit. Like `--version`, this does not load TOML or environment settings.',
        'host': 'Change the host of a single TCP listener. h2corn rejects `--host` combined with `--bind` and `H2CORN_HOST` combined with `H2CORN_BIND`.',
        'port': 'Change the port (0 through 65535) of a single TCP listener. h2corn rejects `--port` combined with `--bind` and `H2CORN_PORT` combined with `H2CORN_BIND`.',
    }
    seen: set[str] = set()
    for action in parser._actions:
        if not action.option_strings or action.dest in option_names:
            continue
        if action.dest in seen:
            continue
        seen.add(action.dest)
        if option := loading.get(action.dest):
            meaning = (
                f'{option.metadata.doc}\n\n'
                f'Environment variable: `{option.env_var}`. '
                f'Default: {_format_default(option.default)}.'
            )
        else:
            meaning = meanings.get(action.dest, 'Parser control; see `h2corn --help`.')
            if action.dest in {'reload_include', 'reload_exclude'}:
                meaning += f' Default: {_format_default(action.default)}.'
        flags = ', '.join(f'`{flag}`' for flag in action.option_strings)
        entries.extend((
            f'### {flags} {{ #command-{action.dest} }}',
            '',
            meaning,
            '',
        ))
    return (
        '## Application loading and command controls { #command-only-cli-controls }\n\n'
        'These flags control application loading, development reload, or process '
        'actions. Set the environment variable where '
        'listed, or pass a flag to override it. These controls have no TOML keys '
        'apart from the listener shortcuts `host` and `port`.\n\n'
        + '\n'.join(entries)
        + '\n\n'
    )


def render() -> str:
    parts: list[str] = [_intro_section(), _index_table()]
    seen: set[str] = set()

    for group in OPTION_GROUPS:
        parts.append(f'## {group.title}\n\n{group.blurb}\n\n')
        for name in group.options:
            option = next((o for o in config_options() if o.name == name), None)
            if option is None:
                raise RuntimeError(
                    f'unknown option in config reference group: {name!r}'
                )
            parts.append(_option_section(option))
            seen.add(name)

    leftover = [o for o in config_options() if o.name not in seen]
    if leftover:
        parts.append('## Other\n\n')
        parts.extend(_option_section(option) for option in leftover)

    parts.extend((_command_section(), _factories_section()))
    return ''.join(parts)


with mkdocs_gen_files.open('configuration.md', 'w') as fh:
    fh.write(render())
