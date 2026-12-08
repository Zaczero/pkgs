#!/usr/bin/env python3
"""Install the current interpreter's wheel and verify its imported payload."""

from __future__ import annotations

import hashlib
import importlib
import os
import subprocess
import sys
import tomllib
import zipfile
from pathlib import Path

from packaging.tags import sys_tags
from packaging.utils import canonicalize_name, parse_wheel_filename


def select_wheel(package: Path, directory: Path) -> Path:
    project = tomllib.loads((package / 'pyproject.toml').read_text())
    name = canonicalize_name(project['project']['name'])
    supported = set(sys_tags())
    wheels = []
    for wheel in directory.glob('*.whl'):
        wheel_name, _, _, tags = parse_wheel_filename(wheel.name)
        if wheel_name == name and tags & supported:
            wheels.append(wheel.resolve())
    if len(wheels) != 1:
        raise SystemExit(f'expected one compatible {name} wheel, found {wheels}')
    return wheels[0]


def main() -> None:
    args = sys.argv[1:]
    select_only = False
    if args[:1] == ['--select-only']:
        select_only = True
        args = args[1:]
    package, directory = map(Path, args)
    wheel = select_wheel(package, directory)
    if select_only:
        print(wheel)
        return
    subprocess.run(
        ['uv', 'pip', 'install', '--python', sys.executable, '--no-deps', str(wheel)],
        check=True,
    )
    project = tomllib.loads((package / 'pyproject.toml').read_text())
    module_name = project.get('tool', {}).get('maturin', {}).get('module-name')
    if module_name is None:
        module_name = os.environ['IMPORT_NAME']
    module = importlib.import_module(module_name)
    installed = Path(module.__file__).resolve()
    module_parent = module_name.rsplit('.', maxsplit=1)[0].replace('.', '/')
    member = (
        f'{module_parent}/{installed.name}'
        if '.' in module_name
        else f'{module_name}/{installed.name}'
        if installed.name == '__init__.py'
        else installed.name
    )
    # A matching native library does not establish that the Python adapters
    # or stubs alongside it came from the same wheel.
    root = installed.parents[len(Path(member).parts) - 1]
    top_level = module_name.partition('.')[0]
    with zipfile.ZipFile(wheel) as archive:
        members = {member}
        members.update(
            name
            for name in archive.namelist()
            if name.startswith(f'{top_level}/')
            and name.endswith(('.py', '.pyi', '/py.typed'))
        )
        for name in sorted(members):
            with archive.open(name) as packed, (root / name).open('rb') as local:
                if (
                    hashlib.file_digest(local, 'sha256').digest()
                    != hashlib.file_digest(packed, 'sha256').digest()
                ):
                    raise SystemExit(
                        f'{root / name} does not match {wheel.name}:{name}'
                    )
    with wheel.open('rb') as source:
        print(
            f'Wheel: {wheel.name} sha256={hashlib.file_digest(source, "sha256").hexdigest()}'
        )
    print(f'Verified {len(members)} package files alongside {installed}')


if __name__ == '__main__':
    main()
