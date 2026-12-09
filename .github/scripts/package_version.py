import argparse
import io
import re
import subprocess
import tarfile
import tempfile
import tomllib
from pathlib import Path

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
    'ci_package_sort_key',
    'fail',
    'list_packages',
    'load_toml',
    'package_info',
    'package_path',
    'read_python_version',
    'require_release_package',
    'validate_version',
    'write_outputs',
]

VERSION_RE = re.compile(r'[0-9]+\.[0-9]+\.[0-9]+\Z')


def validate_version(version: str) -> None:
    if not VERSION_RE.fullmatch(version):
        fail(f'invalid version {version!r}; expected X.Y.Z')


def require_release_package(package: str) -> None:
    if package not in list_packages('release'):
        fail(f'{package!r} is not a release package')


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
            new_parent = new.get_member(change.obj.parent.path.removeprefix(f'{new.name}.'))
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
