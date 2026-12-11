"""Release gates for h2corn's rendered public documentation."""

from __future__ import annotations

import ast
import re
import shutil
import subprocess
import sys
import textwrap
import tomllib
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlparse

ROOT = Path(__file__).resolve().parents[2]
SITE = ROOT / 'site'
EXAMPLES = ROOT / 'examples'
DOCS = ROOT / 'docs'
sys.path.insert(0, str(ROOT))
_SHARED_DOCS = ROOT.parent / 'tools' / 'docs'
if str(_SHARED_DOCS) not in sys.path:
    sys.path.insert(0, str(_SHARED_DOCS))

from check_site import PageAnchors as _Anchors  # ruff: ignore[module-import-not-at-top-of-file]
from check_site import (  # ruff: ignore[module-import-not-at-top-of-file]
    collect_site_errors,
    load_site,
)


class _BenchmarkImages(HTMLParser):
    def __init__(self, directory: str) -> None:
        super().__init__()
        self.directory = directory
        self.paths: set[str] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        field = {'img': 'src', 'source': 'srcset'}.get(tag)
        if field is None:
            return
        value = dict(attrs).get(field) or ''
        for entry in value.split(','):
            if entry.strip().startswith(self.directory):
                self.paths.add(urlparse(entry.split()[0]).path)


class _BenchmarkContent(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.events: list[tuple[str, str]] = []
        self.images: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        source = attributes.get('src') or ''
        if tag == 'img' and 'assets/benchmarks/' in source:
            alternative = attributes.get('alt') or ''
            self.images.append((source, alternative))
            kind = (
                'figure-dark' if urlparse(source).fragment == 'only-dark' else 'figure'
            )
            self.events.append((kind, alternative))
        elif tag == 'table':
            self.events.append(('table-start', ''))
        elif tag == 'th':
            self.events.append(('header-cell', ''))
        elif tag == 'td':
            self.events.append(('data-cell', ''))

    def handle_endtag(self, tag: str) -> None:
        if tag == 'table':
            self.events.append(('table-end', ''))


def check_rendered_anchors(rendered: dict[str, _Anchors] | None = None) -> None:
    """Resolve every local link and fragment against the rendered HTML site.

    The generic link checker treats dots in Python API IDs as CSS class
    separators. Those dots are intentional stable API anchors, so resolve the
    rendered HTML directly instead of weakening the public anchors. Also check
    every local non-fragment `<a>` link so broken internal relative links fail
    here even without running an external checker.
    """
    missing = collect_site_errors(SITE, rendered=rendered)
    if missing:
        raise AssertionError(
            'rendered local links/anchors are broken:\n' + '\n'.join(missing)
        )


def _rendered_site() -> dict[str, _Anchors]:
    return load_site(SITE)


def check_configuration(
    rendered: dict[str, _Anchors] | None = None,
) -> None:
    """Check exact option and command-control entries in rendered Config docs."""
    import h2corn
    from h2corn._cli import build_parser
    from h2corn._config import config_options, import_options

    from tools.docs.config_reference import (
        format_type,
        python_input_type,
        stored_type,
    )

    rendered = _rendered_site() if rendered is None else rendered
    config_page = rendered.get('configuration/index.html')
    if config_page is None:
        raise AssertionError('rendered Configuration page is missing')
    config_ids = Counter(config_page.ids)
    missing: list[str] = []
    for option in config_options():
        identifier = f'option-{option.name}'
        if config_ids[identifier] != 1:
            missing.append(
                f'Config field {option.name!r}: expected one canonical heading'
            )
            continue
        entry = config_page.sections[identifier][0]
        required = [
            option.name,
            option.env_var,
            'Python input',
            'Normalized value',
            format_type(python_input_type(option)),
            format_type(stored_type(option.name)),
            *option.cli_flags,
            'TOML key',
        ]
        if any(token not in entry for token in required):
            missing.append(f'Config field {option.name!r}: incomplete rendered entry')

    # These are controls, not Config options, so they must have their own
    # stable entries rather than merely occurring somewhere in the site.
    parser = build_parser(h2corn.Config(), None)
    config_names = {option.name for option in config_options()}
    import_env = {option.name: option.env_var for option in import_options()}
    seen: set[str] = set()
    for action in parser._actions:
        if action.dest in config_names or not action.option_strings:
            continue
        if action.dest in seen:
            continue
        seen.add(action.dest)
        identifier = f'command-{action.dest}'
        if config_ids[identifier] != 1:
            missing.append(
                f'command-only flag group {action.dest!r}: '
                'expected one canonical heading'
            )
            continue
        entry = config_page.sections[identifier][0]
        required = (*action.option_strings, import_env.get(action.dest, ''))
        if any(token not in entry for token in required):
            missing.append(
                f'command-only flag group {action.dest!r}: incomplete rendered entry'
            )
    if missing:
        raise AssertionError(
            'rendered Configuration is incomplete: ' + ', '.join(missing)
        )


def check_api(
    rendered: dict[str, _Anchors] | None = None,
) -> None:
    """Check exact canonical anchors for root exports, `h2corn.types`, and TypedDict fields."""
    import h2corn
    import h2corn.types as public_types

    rendered = _rendered_site() if rendered is None else rendered
    api_pages = {
        relative: page
        for relative, page in rendered.items()
        if relative.startswith('api/')
    }
    api_ids = Counter(
        identifier for page in api_pages.values() for identifier in page.ids
    )

    expected_root = tuple(f'h2corn.{name}' for name in h2corn.__all__)
    expected_types = tuple(f'h2corn.types.{name}' for name in public_types.__all__)
    missing = [
        identifier
        for identifier in (*expected_root, *expected_types)
        if api_ids[identifier] != 1
    ]
    if missing:
        raise AssertionError(
            'rendered API anchors must be an exact, non-overlapping __all__ '
            f'partition: invalid={missing}'
        )

    missing_fields: list[str] = []
    for name in public_types.__all__:
        value = getattr(public_types, name, None)
        annotations = getattr(value, '__annotations__', None)
        if not annotations or not hasattr(value, '__required_keys__'):
            continue
        for field in annotations:
            identifier = f'h2corn.types.{name}.{field}'
            if api_ids[identifier] != 1:
                missing_fields.append(f'h2corn.types.{name}.{field}')
    if missing_fields:
        raise AssertionError(
            'rendered TypedDict fields must have one canonical anchor: '
            f'{missing_fields}'
        )


def check_benchmark_results() -> None:
    """Require each published benchmark chart to have adjacent text data."""
    page = SITE / 'benchmarks' / 'index.html'
    if not page.is_file():
        raise AssertionError('rendered Benchmarks page is missing')

    parser = _BenchmarkContent()
    parser.feed(page.read_text(encoding='utf-8'))
    if not parser.images:
        raise AssertionError('rendered Benchmarks page contains no results')
    for source, _alternative in parser.images:
        asset_path = Path(unquote(urlparse(source).path))
        asset = (
            SITE / asset_path.relative_to('/')
            if asset_path.is_absolute()
            else page.parent / asset_path
        )
        asset = asset.resolve()
        if not asset.is_relative_to(SITE.resolve()):
            raise AssertionError(
                f'benchmark figure escapes the site directory: {source}'
            )
        if not asset.is_file():
            raise AssertionError(f'benchmark figure asset is missing: {source}')
    pending_figure: str | None = None
    in_table = False
    table_has_header = False
    table_has_data = False
    for kind, description in parser.events:
        if kind == 'figure':
            if pending_figure:
                raise AssertionError('a benchmark figure has no adjacent data table')
            if not description:
                raise AssertionError('a benchmark figure has no text alternative')
            pending_figure = description
        elif kind == 'figure-dark':
            if not pending_figure or description != pending_figure:
                raise AssertionError('a dark figure has no matching light alternative')
        elif kind == 'table-start':
            if in_table:
                raise AssertionError('benchmark data tables must not be nested')
            in_table = True
            table_has_header = False
            table_has_data = False
        elif kind == 'header-cell' and in_table:
            table_has_header = True
        elif kind == 'data-cell' and in_table:
            table_has_data = True
        elif kind == 'table-end':
            if not in_table:
                raise AssertionError('a benchmark table closed without opening')
            if not table_has_header or not table_has_data:
                raise AssertionError('a benchmark table needs header and data cells')
            in_table = False
            pending_figure = None
    if pending_figure or in_table:
        raise AssertionError('a benchmark figure has no adjacent data table')


def check_readme_benchmark_figures() -> None:
    """The GitHub and PyPI README figures must match the published charts."""
    readme = _BenchmarkImages('bench/results/plots/')
    readme.feed((ROOT / 'README.md').read_text(encoding='utf-8'))
    if not readme.paths:
        raise AssertionError('README benchmark figures are missing')
    home = _BenchmarkImages('assets/benchmarks/')
    home.feed((SITE / 'index.html').read_text(encoding='utf-8'))
    # The browser build inserts a content fingerprint before the file extension.
    published = {Path(path).stem.rsplit('.', 1)[0]: SITE / path for path in home.paths}
    for path in sorted(readme.paths):
        original = ROOT / path
        rendered = published.get(original.stem)
        if (
            not original.is_file()
            or rendered is None
            or not rendered.is_file()
            or original.read_bytes() != rendered.read_bytes()
        ):
            raise AssertionError(
                f'README benchmark figure does not match the site: {path}'
            )


def check_examples() -> None:
    """Compile examples and exercise the deterministic embedded lifecycle."""
    import h2corn

    for path in sorted(EXAMPLES.rglob('*.py')):
        compile(path.read_text(encoding='utf-8'), str(path), 'exec')
    with (EXAMPLES / 'h2corn.toml').open('rb') as handle:
        h2corn.Config.from_mapping(tomllib.load(handle))
    subprocess.run(
        [
            sys.executable,
            '-m',
            'h2corn',
            '--check-config',
            '--config',
            str(EXAMPLES / 'h2corn.toml'),
        ],
        cwd=ROOT,
        check=True,
        timeout=30,
    )
    result = subprocess.run(
        [sys.executable, str(EXAMPLES / 'embedded.py')],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if 'embedded request: 200' not in result.stdout:
        raise AssertionError(
            f'embedded example did not prove its request: {result.stdout!r}'
        )
    subprocess.run(
        ['buf', 'generate'],
        cwd=EXAMPLES / 'grpc',
        check=True,
        timeout=30,
    )
    grpc_result = subprocess.run(
        [sys.executable, '-m', 'examples.grpc.roundtrip'],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if 'native gRPC response: Welcome' not in grpc_result.stdout:
        raise AssertionError(
            f'native gRPC example did not prove its request: {grpc_result.stdout!r}'
        )


def check_proxy_syntax() -> bool:
    """Validate the shipped Caddyfile through caddy's own parser.

    Caddy is optional in the development shell, so absence is reported rather
    than described as a successful validation.
    """
    if shutil.which('caddy') is None:
        print('h2corn docs: caddy is not on PATH; examples/Caddyfile was NOT validated')
        return False
    else:
        subprocess.run(
            [
                'caddy',
                'validate',
                '--config',
                str(EXAMPLES / 'Caddyfile'),
                '--adapter',
                'caddyfile',
            ],
            cwd=ROOT,
            check=True,
            timeout=30,
            stdout=subprocess.DEVNULL,
        )
        return True


_PYTHON_FENCE_START = re.compile(
    r'^(?P<indent>[ \t]*)(?P<fence>`{3,}|~{3,})[ \t]*(?P<info>.*)$'
)


def _extract_python_fences(path: Path) -> list[tuple[int, str]]:
    """Extract `(start_line, source)` pairs for every Python code fence in Markdown."""
    fences: list[tuple[int, str]] = []
    lines = path.read_text(encoding='utf-8').splitlines()
    index = 0
    while index < len(lines):
        match = _PYTHON_FENCE_START.match(lines[index])
        if match is None:
            index += 1
            continue
        fence = match.group('fence')
        fence_char = fence[0]
        fence_len = len(fence)
        info = match.group('info').strip()
        lang = info.split()[0].lower() if info else ''
        start_line = index + 2
        index += 1
        body: list[str] = []
        close_pattern = re.compile(
            rf'^[ \t]*{re.escape(fence_char)}{{{fence_len},}}[ \t]*$'
        )
        while index < len(lines) and not close_pattern.match(lines[index]):
            body.append(lines[index])
            index += 1
        index += 1
        if lang in {'python', 'py'}:
            source = textwrap.dedent('\n'.join(body))
            fences.append((start_line, source))
    return fences


def check_python_fences(paths: list[Path] | None = None) -> None:
    """Syntax-check every inline Python fenced code block in `docs/` and `README.md`."""
    markdown_files = (
        [*sorted(DOCS.rglob('*.md')), ROOT / 'README.md'] if paths is None else paths
    )
    errors: list[str] = []
    for path in markdown_files:
        for start_line, source in _extract_python_fences(path):
            stripped = source.strip()
            if not stripped:
                continue
            # A fence that includes a file holds snippet directives, not Python; the
            # included example is a real module with its own checks.
            if stripped.startswith('--8<--'):
                continue
            try:
                ast.parse(source, filename=str(path))
            except SyntaxError as exc:
                # Top-level `await ...` snippets in async guides are valid
                # inside an async function body; retry wrapped in `async def`.
                wrapped = 'async def _doc_snippet():\n' + textwrap.indent(
                    source, '    '
                )
                try:
                    ast.parse(wrapped, filename=str(path))
                except SyntaxError:
                    line = start_line + (exc.lineno or 1) - 1
                    errors.append(f'{path}:{line}: {exc.msg}')
    if errors:
        raise AssertionError(
            'inline Python code fences failed syntax check:\n' + '\n'.join(errors)
        )


def main() -> int:
    from check_discovery import collect_discovery_errors
    from site_config import require_site_url

    rendered = _rendered_site()
    check_rendered_anchors(rendered)
    check_configuration(rendered)
    check_api(rendered)
    check_benchmark_results()
    check_readme_benchmark_figures()
    check_python_fences()
    discovery_errors = collect_discovery_errors(
        SITE, require_site_url(ROOT / 'properdocs.yml')
    )
    if discovery_errors:
        raise AssertionError(
            'discovery/caching checks failed:\n' + '\n'.join(discovery_errors)
        )
    check_examples()
    caddy_validated = check_proxy_syntax()
    status = (
        'Caddy syntax validation passed'
        if caddy_validated
        else 'optional Caddy syntax validation was not run'
    )
    print(
        'h2corn docs: rendered links, Config/API, Python fences, discovery/caching, '
        f'benchmark alternatives, and examples passed; {status}'
    )
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
