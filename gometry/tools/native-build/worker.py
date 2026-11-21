"""Select the private native recipe within build-offload's action, before mbx.

The installed client owns Cargo grammar, workspace transport, and output locks.
This provider reads its normalized worker prefix, never rewrites Cargo's argv,
and asks real Cargo to resolve configuration in the mounted request snapshot.
"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

REQUEST = 'GOMETRY_NATIVE_REQUEST'
LEGACY_TARGET = 'GOMETRY_NATIVE_RUST_TARGET'
CONTRACT = 'GOMETRY_NATIVE_CONTRACT'
TOOLCHAIN = 'GOMETRY_NATIVE_TOOLCHAIN'
INSTALL = 'GOMETRY_NATIVE_INSTALL'
RESERVED = frozenset({REQUEST, LEGACY_TARGET, CONTRACT, TOOLCHAIN, INSTALL})
SCOPE_ROOT = Path('/tmp/gometry-native-v1')  # ruff: ignore[hardcoded-temp-file] - isolated per BuildKit action


def worker_command(args):
    """Separate the installed client's normalized config prefix from Cargo argv."""
    index = 0
    config = []
    while index < len(args):
        item = args[index]
        if item == '--config' and index + 1 < len(args):
            config.extend(args[index : index + 2])
            index += 2
        elif item.startswith('--config='):
            config.append(item)
            index += 1
        elif item.startswith('--color='):
            index += 1
        else:
            break
    if index == len(args) or args[index] not in {'build', 'check', 'test', 'rustc'}:
        return None
    command = args[index]
    options = args[index + 1 :]
    if '--' in options:
        options = options[: options.index('--')]
    if command == 'test' and '--no-run' not in options:
        return None
    if command == 'rustc' and '--lib' not in options:
        return None
    # The client already canonicalizes cwd and moves its configuration options
    # into the prefix. Do not admit an unrecognized replacement config context.
    if any(
        o.startswith(('--config', '-C', '-Z', '--unstable-features')) for o in options
    ):
        return None
    return config, options


def gometry_project(options):
    """Check whether the command selects a checkout containing Gometry."""
    start = Path.cwd()
    for index, option in enumerate(options):
        if option == '--manifest-path' and index + 1 < len(options):
            start = Path(options[index + 1]).resolve().parent
        elif option.startswith('--manifest-path='):
            start = Path(option.split('=', 1)[1]).resolve().parent
        elif option.startswith('-m') and not option.startswith('--'):
            # Nightly manifest aliases are neither required nor interpreted here.
            return False
    for directory in (start, *start.parents):
        for path in (directory / 'Cargo.toml', directory / 'gometry' / 'Cargo.toml'):
            if (
                path.is_file()
                and tomllib.loads(path.read_text()).get('package', {}).get('name')
                == 'gometry'
            ):
                return True
    return False


def cargo_configuration(cargo, options):
    """Use Cargo's merged, included and CLI-overridden configuration in memory."""
    result = subprocess.run(
        [cargo, '-Zunstable-options', *options, 'config', 'get', '--format=json-value'],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=True,
    )
    return json.loads(result.stdout)


def admits_environment(config, declaration):
    """Recognize only the Nix-declared process/config inputs, never hash caller values."""
    env_config = config.get('env', {})
    if RESERVED.intersection(env_config):
        return False
    known = {'PYO3_PYTHON': ('+', None)}
    for row in declaration.read_text().splitlines():
        kind = row[0]
        name, _, value = row[1:].partition('\t')
        known[name] = (kind, value)
    if set(os.environ) - known.keys() - {'MBX_CARGO_SHIM_MODE', 'RUSTC_WRAPPER'}:
        return False
    for name in set(os.environ) | env_config.keys():
        kind, value = known.get(name, (None, None))
        setting = env_config.get(name)
        if (
            isinstance(setting, dict)
            and name in os.environ
            and not setting.get('force', False)
        ):
            setting = None  # Cargo does not apply this override.
        if setting is None or (isinstance(setting, str) and name in os.environ):
            setting = os.environ.get(name)
        elif isinstance(setting, dict):
            # The path's origin belongs to Cargo. An effective relative value
            # is outside the fixed recipe; leave it to stock Cargo untouched.
            if setting.get('relative', False):
                return False
            setting = setting.get('value')
        if name in {
            'LD_LIBRARY_PATH',
            'LD_PRELOAD',
            'LD_AUDIT',
            'CMAKE_GENERATOR',
        }:
            return False
        if (
            name == 'CMAKE'
            and setting != declaration.with_name('cmake.path').read_text().strip()
        ):
            return False
        if name == 'PATH' and kind == '@' and name not in env_config:
            # Cargo keeps the caller's PATH. The native owner installs its
            # declared tool search path only in the C/C++ process snapshot.
            continue
        if kind in {'=', '@'} and setting == value:
            continue
        if kind == '+' and name in os.environ and name not in env_config:
            continue
        if name in {'MIRIFLAGS', 'RUST_BACKTRACE'}:
            # These Cargo defaults are orchestration-only, with no effect on
            # the controlled C/C++ subprocess snapshot.
            continue
        if name == 'RUSTC_WRAPPER' and not setting:
            continue
        if name == 'MBX_CARGO_SHIM_MODE' and setting == '1':
            continue
        return False
    return not any(key in os.environ for key in ('MBX_DISABLE', 'BUILD_OFFLOAD_LOCAL'))


def admits_defaults(config, contract):
    """Admit exact profile and shell inputs, without changing the Cargo process."""
    if any(
        key in os.environ
        for key in ('MBX_DISABLE', 'BUILD_OFFLOAD_LOCAL', 'RUSTC_WORKSPACE_WRAPPER')
    ):
        return False
    controls = tuple(
        line
        for line in (contract / 'native-controls').read_text().splitlines()
        if line and not line.startswith('#')
    )

    def native_control(key):
        return any(
            key == item[1:] if item.startswith('=') else key.startswith(item[1:])
            for item in controls
        )

    overlay = config.get('env', {})
    if any(name in RESERVED or native_control(name) for name in overlay):
        return False
    defaults = dict(
        line.split('\t', 1)
        for line in (contract / 'fleet-defaults').read_text().splitlines()
    )
    fleet_loader = defaults['NIX_LD_LIBRARY_PATH']
    shell = os.environ.get('IN_NIX_SHELL')
    if shell is not None:
        if (
            shell not in {'impure', 'pure'}
            or os.environ.get('out') != (contract / 'ordinary-shell').read_text()  # ruff: ignore[uncapitalized-environment-variables] - Nix output convention
        ):
            return False
        defaults.update(
            line.split('\t', 1)
            for line in (contract / 'shell-defaults').read_text().splitlines()
        )
    for name, value in os.environ.items():
        if name in {'PATH', 'HOST_PATH', 'LANG', 'LC_CTYPE'}:
            continue
        # The project shell prepends its pins to the exact NixOS nix-ld default.
        if (
            name == 'NIX_LD_LIBRARY_PATH'
            and shell is not None
            and value == f'{defaults[name]}:{fleet_loader}'
        ):
            continue
        if native_control(name) and defaults.get(name) != value:
            return False
    compiler = Path((contract / 'ordinary-compiler').read_text()) / 'bin'
    for key, implicit in [
        ('CC', 'cc'),
        ('CXX', 'c++'),
        ('AR', 'ar'),
        ('RANLIB', 'ranlib'),
    ]:
        name = os.environ.get(key, implicit)
        found = shutil.which(name)
        if found is None or Path(found).resolve() != (compiler / name).resolve():
            return False
    return os.environ.get('LC_CTYPE', os.environ.get('LANG', 'C.UTF-8')) in {
        'C.UTF-8',
        'C.utf8',
        'en_US.UTF-8',
        'C',
    }


def main(*, cargo, mbx, compiler, contract, install):
    """Dispatch the immutable request or unchanged stock Cargo through mbx."""
    args = sys.argv[1:]
    for name in RESERVED:
        os.environ.pop(name, None)
    command = worker_command(args)
    if command and 'BUILD_OFFLOAD_LOCAL' not in os.environ:
        prefix, options = command
        try:
            if gometry_project(options):
                prepare(cargo, prefix, compiler, contract, install)
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            subprocess.CalledProcessError,
        ):
            # Cargo still reports the real error with its original invocation.
            pass
    os.execv(mbx, [mbx, *args])


def prepare(cargo, prefix, compiler, contract, install):
    """Materialize freshness and scope proof only for an eligible request."""
    config = cargo_configuration(cargo, prefix)
    declaration = Path(contract)
    ordinary = not admits_environment(config, declaration / 'native.env')
    if ordinary and not admits_defaults(config, declaration):
        return
    target = config['build']['target-dir']
    build = config['build']['build-dir']
    if not Path(target).is_absolute() or not Path(build).is_absolute():
        return
    cmake = os.environ.get('CMAKE', '')
    if ordinary and not cmake:
        pinned = (declaration / 'cmake.path').read_text().strip()
        found = shutil.which('cmake')
        if found is not None and Path(found).resolve() == Path(pinned):
            cmake = pinned
    stamp = hashlib.sha256(
        f'gometry-native-request-v1\0{contract}\0{install or ""}\0{cmake}\0{ordinary}'.encode()
    ).hexdigest()
    witness = SCOPE_ROOT / stamp
    witness.mkdir(parents=True, exist_ok=False, mode=0o700)
    selected = witness / 'selected'
    selected.write_text(stamp, encoding='ascii')
    # Cargo itself checks mtime, while mbx binds file content. This constant
    # exists only in the private BuildKit execution filesystem.
    os.utime(selected, (1, 1))
    (witness / 'scope').write_text(
        f'{os.getpid()}\0{target}\0{build}\0{cmake}\0{int(ordinary)}', encoding='utf-8'
    )
    os.environ.update({REQUEST: stamp, TOOLCHAIN: compiler, CONTRACT: contract})
    if install is not None:
        os.environ[INSTALL] = install
