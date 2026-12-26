import argparse
import io
import re
import subprocess
import tarfile
import tempfile
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path
from urllib.parse import urljoin

from ci_lib import (
    ci_package_sort_key,
    fail,
    list_packages,
    load_toml,
    package_info,
    package_path,
    read_python_version,
    write_outputs,
)

__all__ = [
    'VERSION_RE',
    'changelog_releases',
    'ci_package_sort_key',
    'fail',
    'list_packages',
    'load_toml',
    'map_changelog_links',
    'package_info',
    'package_path',
    'read_python_version',
    'release_notes',
    'require_changelog_entry',
    'require_release_package',
    'validate_version',
    'write_outputs',
]

VERSION_RE = re.compile(r'[0-9]+\.[0-9]+\.[0-9]+\Z')
PACKAGE_RE = re.compile(r'[a-z0-9][a-z0-9-]*')
PLACEHOLDER_RE = re.compile(
    r'^(?:todo|tbd|wip|unreleased)\b|^draft(?:\s*[:—]|\s+-|$)', re.IGNORECASE
)


def validate_version(version: str) -> None:
    if not VERSION_RE.fullmatch(version):
        fail(f'invalid version {version!r}; expected X.Y.Z')


def require_release_package(package: str) -> None:
    if package not in list_packages('release'):
        fail(f'{package!r} is not a release package')


def _prose_lines(lines: list[str], start: int = 0) -> Iterator[int]:
    """Yield source indices outside fenced and indented examples."""
    fence = ''
    for index in range(start, len(lines)):
        raw = lines[index]
        # An example must not supply a release heading or stand in for its notes.
        line = raw.strip()
        if not line:
            continue
        if fence:
            if line.startswith(fence) and not line.strip(fence[0]):
                fence = ''
            continue
        if match := re.match(r'`{3,}|~{3,}', line):
            fence = match[0]
            continue
        if '<!--' in line:
            fail(
                f'CHANGELOG.md:{index + 1}: replace comments with a user-facing change'
            )
        if raw.startswith(('    ', '\t')):
            continue
        yield index
    if fence:
        fail(f'CHANGELOG.md:{len(lines)}: unclosed code fence')


def changelog_releases(path: Path = Path('CHANGELOG.md')) -> dict[str, str]:
    """Validate the package index and notes, returning Markdown by 'package X.Y.Z'.

    Only the checked-out changelog is read; retired packages can keep their notes.
    """
    if not path.is_file():
        fail(f'{path} is missing; add release notes before tagging')
    lines = path.read_text(encoding='utf-8').splitlines()
    if not lines or lines[0].rstrip() != '# Changelog':
        fail(f'{path}:1: expected # Changelog')

    releases: dict[str, str] = {}
    packages: set[str] = set()
    links: list[tuple[str, str]] = []
    package = None
    previous_version = None
    pending_note = None
    entry = None
    start = 0

    def finish_entry(stop: int) -> None:
        if entry is None:
            return
        # Keep indentation and Markdown hard breaks on the outermost lines.
        first = start
        while first < stop and not lines[first].strip():
            first += 1
        while stop > first and not lines[stop - 1].strip():
            stop -= 1
        releases[entry] = '\n'.join(lines[first:stop])

    for index in _prose_lines(lines, start=1):
        number = index + 1
        line = lines[index].strip()
        if line.startswith('#'):
            if pending_note:
                fail(f'{path}:{number}: missing release notes for {pending_note}')
            finish_entry(index)
            entry = None
        if line.startswith('## '):
            if package and previous_version is None:
                fail(f'{path}:{number}: missing releases for {package}')
            name = line[3:].strip()
            if not PACKAGE_RE.fullmatch(name) or PLACEHOLDER_RE.match(name):
                fail(f'{path}:{number}: expected ## package')
            if name in packages:
                fail(f'{path}:{number}: duplicate package {name}')
            packages.add(name)
            package = name
            previous_version = None
        elif package and line.startswith('### '):
            entry = ' '.join(line[4:].split())
            name, _, version = entry.partition(' ')
            if not VERSION_RE.fullmatch(version):
                fail(
                    f'{path}:{number}: expected ### {package} X.Y.Z without dates or drafts'
                )
            if name != package:
                fail(
                    f'{path}:{number}: release {entry} does not match package {package}'
                )
            if entry in releases:
                fail(f'{path}:{number}: duplicate release {entry}')
            parsed_version = tuple(map(int, version.split('.')))
            if previous_version is not None and parsed_version >= previous_version:
                fail(f'{path}:{number}: list {package} versions newest first')
            start = number
            previous_version = parsed_version
            pending_note = entry
        elif line.startswith('#'):
            fail(f'{path}:{number}: expected a package or release heading')
        else:
            note = re.sub(r'^[-*+]\s+', '', line)
            if note.startswith('[ ]') or PLACEHOLDER_RE.match(note.strip('*_`~ []')):
                fail(
                    f'{path}:{number}: replace the placeholder with a user-facing change'
                )
            if not package:
                links.extend(re.findall(r'\[([^\]]+)\]\(#([^)]+)\)', line))
            elif previous_version is None:
                fail(f'{path}:{number}: expected a release heading for {package}')
            elif not any(c.isalnum() for c in note):
                fail(f'{path}:{number}: expected a user-facing change')
            else:
                pending_note = None
    if pending_note:
        fail(f'{path}:{len(lines)}: missing release notes for {pending_note}')
    if previous_version is None:
        fail(
            f'{path}:{len(lines)}: missing releases for {package or "the first package"}'
        )
    if sorted(links) != [(p, p) for p in sorted(packages)]:
        fail(f'{path}:2: package index must link once to each package heading')
    finish_entry(len(lines))
    return releases


def require_changelog_entry(package: str, version: str) -> str:
    """Return the validated release body without its heading or outer blank lines."""
    notes = changelog_releases().get(f'{package} {version}')
    if notes is None:
        fail(
            f'CHANGELOG.md: add ### {package} {version} under ## {package} '
            'with its user-facing changes before release'
        )
    return notes


# The changelog uses single-line links with bare destinations. Match inline
# code first so Markdown examples inside backticks pass through untouched.
_INLINE_MARKDOWN = re.compile(
    r'(?P<ticks>`+).*?(?P=ticks)(?!`)|'
    r'(?<!\\)(?P<label>\[[^\]]+\])\((?P<target>[^\s()<>]+)\)'
)


def release_notes(package: str, version: str, repository: str, sha: str) -> str:
    """Pin repository links to the tagged commit for display outside CHANGELOG.md."""
    base = f'https://github.com/{repository}/blob/{sha}'

    return map_changelog_links(
        require_changelog_entry(package, version), lambda path: base + path
    )


def map_changelog_links(notes: str, resolve: Callable[[str], str]) -> str:
    """Resolve repository-relative links without touching Markdown code examples."""

    def pin(match: re.Match[str]) -> str:
        target = match['target']
        if not target or re.match(r'[A-Za-z][A-Za-z0-9+.-]*:|//', target):
            return match[0]
        path = urljoin('/CHANGELOG.md', target)
        return f'{match["label"]}({resolve(path)})'

    lines = notes.split('\n')
    for index in _prose_lines(lines):
        lines[index] = _INLINE_MARKDOWN.sub(pin, lines[index])
    return '\n'.join(lines)


def command_check_changelog(args: argparse.Namespace) -> None:
    if args.package != 'rjai':
        require_release_package(args.package)
    validate_version(args.version)
    require_changelog_entry(args.package, args.version)


def command_check_rjai(args: argparse.Namespace) -> None:
    path = Path('rjai/VERSION')
    if not path.is_file():
        fail(f'{path} is missing')
    version = path.read_text(encoding='utf-8').rstrip()
    validate_version(version)
    # jai_base/build.rs embeds three canonical decimal u32 components.
    for part in version.split('.'):
        if (
            (len(part) > 1 and part.startswith('0'))
            or len(part) > 10
            or int(part) >= 2**32
        ):
            fail(f'{path}: invalid version component {part!r}')
    tag = f'rjai-{version}'
    if args.tag is not None and args.tag != tag:
        fail(f'{path}: expected tag {tag}, got {args.tag!r}')
    require_changelog_entry('rjai', version)


def set_rust_version(path: Path, version: str) -> None:
    text = path.read_text(encoding='utf-8')
    pattern = re.compile(r'(?ms)^(\[package\]\s+.*?^version\s*=\s*")([^"]+)(")')
    text, count = pattern.subn(rf'\g<1>{version}\3', text, count=1)
    if count != 1:
        fail(f'could not update [package].version in {path}')
    path.write_text(text, encoding='utf-8')


def set_python_version(path: Path, version: str) -> None:
    text = path.read_text(encoding='utf-8')
    pattern = re.compile(r"""(?m)^(__version__\s*=\s*)(['"])([^'"]+)(\2)([ \t]*)$""")
    text, count = pattern.subn(rf'\g<1>\g<2>{version}\g<4>\g<5>', text, count=1)
    if count != 1:
        fail(f'could not update __version__ in {path}')
    path.write_text(text, encoding='utf-8')


def command_list(args: argparse.Namespace) -> None:
    for name in list_packages(args.kind):
        print(name)


def command_info(args: argparse.Namespace) -> None:
    write_outputs(package_info(args.package))


def command_set(args: argparse.Namespace) -> None:
    require_release_package(args.package)
    validate_version(args.version)
    info = package_info(args.package)

    if info['type'] == 'python-rust':
        set_rust_version(Path(info['version-path']), args.version)
    else:
        set_python_version(Path(info['version-path']), args.version)

    info = package_info(args.package)
    if info['version'] != args.version:
        fail(
            f'version update failed for {args.package}: '
            f'expected {args.version}, got {info["version"]}'
        )
    write_outputs(info)


def command_check(args: argparse.Namespace) -> None:
    require_release_package(args.package)
    info = package_info(args.package)
    if info['version'] != args.version:
        fail(
            f'version mismatch for {args.package}: '
            f'expected {args.version}, got {info["version"]}'
        )
    write_outputs(info)


def command_check_api(args: argparse.Namespace) -> None:
    import griffe

    require_release_package(args.package)
    validate_version(args.version)
    current = tuple(map(int, args.version.split('.')))
    compatibility_series = current[:2] if current[0] == 0 else current[:1]
    tags = subprocess.check_output(
        ['git', 'tag', '--list', f'{args.package}/*'], text=True
    ).splitlines()
    candidates = []
    for tag in tags:
        version = tag.removeprefix(f'{args.package}/')
        if VERSION_RE.fullmatch(version):
            parsed = tuple(map(int, version.split('.')))
            if (
                parsed[: len(compatibility_series)] == compatibility_series
                and parsed < current
            ):
                candidates.append((parsed, tag))
    if not candidates:
        series = '.'.join(map(str, compatibility_series))
        print(f'{args.package}: no earlier release in {series}.x to compare')
        return
    previous = max(candidates)[1]
    info = package_info(args.package)
    metadata = load_toml(Path(args.package) / 'pyproject.toml')
    source = metadata.get('tool', {}).get('maturin', {}).get('python-source', '.')
    old_metadata = tomllib.loads(
        subprocess.check_output(
            ['git', 'show', f'{previous}:{args.package}/pyproject.toml'], text=True
        )
    )
    old_source = (
        old_metadata.get('tool', {}).get('maturin', {}).get('python-source', '.')
    )
    source_path = Path(args.package) / old_source
    archive = subprocess.check_output([
        'git',
        'archive',
        previous,
        '--',
        str(source_path),
    ])
    with tempfile.TemporaryDirectory(prefix='api-compat-') as directory:
        with tarfile.open(fileobj=io.BytesIO(archive)) as files:
            files.extractall(directory, filter='data')
        old = griffe.load(
            info['import-name'],
            search_paths=[Path(directory) / source_path],
            allow_inspection=False,
            resolve_aliases=True,
            resolve_external=False,
        )
        new = griffe.load(
            info['import-name'],
            search_paths=[Path(args.package) / source],
            allow_inspection=False,
            resolve_aliases=True,
            resolve_external=False,
        )
        changes = list(griffe.find_breaking_changes(old, new))
    breaking = []
    for change in changes:
        if (
            isinstance(change, griffe.AttributeChangedValueBreakage)
            and change.obj.name == '__version__'
        ):
            continue
        if (
            isinstance(change, griffe.ObjectRemovedBreakage)
            and change.obj.name == '__init__'
            and isinstance(change.obj.parent, griffe.Class)
        ):
            new_parent = new.get_member(
                change.obj.parent.path.removeprefix(f'{new.name}.')
            )
            if isinstance(new_parent, griffe.Class) and '__new__' in new_parent.members:
                continue
        if (
            isinstance(change, griffe.ParameterChangedDefaultBreakage)
            and isinstance(change.old_value, griffe.Parameter)
            and isinstance(change.new_value, griffe.Parameter)
            and isinstance(change.old_value.default, griffe.ExprCall)
            and change.old_value.default.function.name == 'cast'
            and len(change.old_value.default.arguments) == 2
            and str(change.old_value.default.arguments[1])
            == str(change.new_value.default)
        ):
            continue
        if isinstance(change, griffe.AttributeChangedValueBreakage) and (
            isinstance(change.old_value, griffe.ExprCall)
            or isinstance(change.new_value, griffe.ExprCall)
        ):
            print(f'Review computed value change: {change.obj.path}')
        else:
            breaking.append(change)
            print(change.explain(griffe.ExplanationStyle.GITHUB))
    if breaking:
        fail(f'{args.package}: {len(breaking)} public API breakages since {previous}')
    print(f'{args.package}: public API is compatible with {previous}')


def main() -> None:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(required=True)

    list_parser = subparsers.add_parser('list')
    list_kind = list_parser.add_mutually_exclusive_group()
    list_kind.add_argument(
        '--release',
        action='store_const',
        const='release',
        dest='kind',
        help='List release packages (default)',
    )
    list_kind.add_argument(
        '--python',
        action='store_const',
        const='python',
        dest='kind',
        help='List all testable Python packages',
    )
    list_kind.add_argument(
        '--rust',
        action='store_const',
        const='rust',
        dest='kind',
        help='List standalone pure-Rust crates',
    )
    list_kind.add_argument(
        '--test',
        action='store_const',
        const='test',
        dest='kind',
        help='List all testable packages (Python and standalone Rust)',
    )
    list_parser.set_defaults(func=command_list, kind='release')

    info_parser = subparsers.add_parser('info')
    info_parser.add_argument('package')
    info_parser.set_defaults(func=command_info)

    set_parser = subparsers.add_parser('set')
    set_parser.add_argument('package')
    set_parser.add_argument('version')
    set_parser.set_defaults(func=command_set)

    check_parser = subparsers.add_parser('check')
    check_parser.add_argument('package')
    check_parser.add_argument('version')
    check_parser.set_defaults(func=command_check)

    notes_parser = subparsers.add_parser('check-changelog')
    notes_parser.add_argument('package')
    notes_parser.add_argument('version')
    notes_parser.set_defaults(func=command_check_changelog)

    rjai_parser = subparsers.add_parser(
        'check-rjai', help='Check rjai/VERSION and the matching release notes'
    )
    rjai_parser.add_argument('--tag', help='Require this exact rjai-X.Y.Z tag')
    rjai_parser.set_defaults(func=command_check_rjai)

    api_parser = subparsers.add_parser('check-api')
    api_parser.add_argument('package')
    api_parser.add_argument('version')
    api_parser.set_defaults(func=command_check_api)

    args = parser.parse_args()
    args.func(args)


if __name__ == '__main__':
    try:
        main()
    except KeyError as error:
        raise SystemExit(f'missing expected metadata key: {error}') from error
