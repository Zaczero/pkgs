"""Exercise the private native catalog CLI with real Nix references and small fixture owners."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / 'native_catalog.py'
SQLITE = {
    'lib/libsqlite3.a': 'out/libsqlite3.a',
    'include/sqlite3.h': 'src/sqlite3/sqlite3.h',
    'include/sqlite3ext.h': 'src/sqlite3/sqlite3ext.h',
    'LICENSE.libsqlite3-sys': 'src/LICENSE',
}


def archive(text):
    """One nonempty ar member; the fixture qualifies copying, not a real link."""
    payload = text.encode('ascii')
    header = f'{"member.o/":16}{0:<12}{0:<6}{0:<6}{644:<8}{len(payload):<10}`\n'
    return b'!<arch>\n' + header.encode('ascii') + payload + b'\n' * (len(payload) % 2)


def owner(root, files, identity, *, payload, cmake=False):
    """Lay out fixture files under explicit owner roots and emit the receipt wire bytes."""
    rows = ['gometry-native-receipt-v1', identity]
    installed = []
    for name, relative in files.items():
        source = root / relative
        source.parent.mkdir(parents=True, exist_ok=True)
        if name.endswith('.a'):
            data = archive(f'{name}: {payload}')
        else:
            data = f'{name}\n'.encode('ascii')
        source.write_bytes(data)
        rows.append(f'{name}\t{hashlib.sha256(data).hexdigest()}')
        if relative.startswith('out/gometry-native-source/'):
            installed.append(str(source))
    receipt = root / 'out/gometry-native-identity'
    receipt.write_text('\n'.join(rows) + '\n', encoding='ascii')
    if cmake:
        build = root / 'out/gometry-native-source/build'
        build.mkdir()
        (build / 'install_manifest.txt').write_text(
            '\n'.join(installed) + '\n', encoding='utf-8'
        )
    return hashlib.sha256(receipt.read_bytes()).hexdigest()


def cmake_files(role, headers, notice, filename, include='include'):
    """Install fixtures in lib64, not the stale lib directory."""
    root = 'out/gometry-native-source'
    return {
        f'lib/lib{role}.a': f'{root}/lib64/lib{role}.a',
        notice: f'src/{filename}',
        **{f'include/{name}': f'{root}/{include}/{name}' for name in headers},
    }


def spec(root, pin=None):
    result = {'out': str(root / 'out')}
    result['source'] = str(root / 'src')
    if pin:
        result['receipt_sha256'] = pin
    return result


PACKAGE = {
    'sqlite': 'libsqlite3-sys',
    'tiff': 'gometry-libtiff-sys',
    'proj': 'proj-sys',
}
PACKAGE_DIR = PACKAGE | {'tiff': 'libtiff-sys'}
WITNESS = 'GOMETRY_NATIVE_PRODUCER_RECEIPT'


def cargo_action(tmp, name, components, mode):
    action = tmp / f'{name}-cargo.jsonl'
    messages = []
    for role, owner_spec in components.items():
        out = Path(owner_spec['out'])
        receipt = out / 'gometry-native-identity'
        digest = (
            owner_spec.get('receipt_sha256')
            or hashlib.sha256(receipt.read_bytes()).hexdigest()
        )
        lib = out if role == 'sqlite' else out / 'gometry-native-source' / 'lib64'
        fragment = '0.0.0'
        if PACKAGE[role] != PACKAGE_DIR[role] and mode != 'omitted-package-name':
            fragment = f'{PACKAGE[role]}@{fragment}'
        row = {
            'reason': 'build-script-executed',
            'package_id': f'path+file:///fixture/{PACKAGE_DIR[role]}#{fragment}',
            'out_dir': str(out),
            'linked_paths': [f'native={lib}'],
            'env': [[WITNESS, digest]],
        }
        if mode == 'stock':
            row['env'] = []
        elif mode == 'hit':
            row['linked_paths'] = ['native=/nix/store/immutable/lib']
        elif mode == 'wrong-owner':
            row['package_id'] = row['package_id'].replace('/fixture/', '/fixture/old-')
        elif mode == 'wrong-out':
            row['out_dir'] += '/old'
        messages.append(row)
        if mode == 'ambiguous':
            messages.append(row)
    if mode != 'interrupted':
        messages.append({'reason': 'build-finished', 'success': True})
    action.write_text(''.join(json.dumps(row) + '\n' for row in messages))
    return action


def invoke(
    tmp,
    name,
    components,
    *,
    bootstrap=None,
    pins=None,
    complete=False,
    compiler='gcc',
    mode='producer',
):
    plan = tmp / f'{name}.json'
    output = tmp / name
    selection = {
        'compiler': compiler,
        'configuration': 'isolated-test',
        'components': components,
    }
    if components:
        selection['cargo_action'] = str(cargo_action(tmp, name, components, mode))
    if bootstrap is not None:
        selection['bootstrap'] = str(bootstrap)
    if pins is not None:
        selection['bootstrap_receipts'] = pins
    plan.write_text(json.dumps(selection), encoding='utf-8')
    command = [sys.executable, SCRIPT, plan, output]
    if complete:
        command.append('--complete')
    return subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=90
    ), output


def success(returned):
    result, output = returned
    assert result.returncode == 0, result.stderr
    root = Path(result.stdout.strip())
    assert (output / 'catalog').resolve(strict=True) == root
    return root


def catalog_components(root):
    return json.loads((root / 'catalog.json').read_bytes())['components']


@pytest.mark.parametrize(
    'damage', ['ascii', 'changed-archive', 'wrong-receipt', 'missing', 'symlink']
)
def test_rejects_unverified_files_without_exposing_a_result(tmp_path, damage):
    root = tmp_path / 'sqlite'
    pin = owner(root, SQLITE, '1' * 64, payload='known')
    library = root / SQLITE['lib/libsqlite3.a']
    message = {
        'ascii': 'invalid static archive',
        'changed-archive': 'output digest mismatch',
        'wrong-receipt': 'receipt digest mismatch',
        'missing': 'No such file',
        'symlink': 'Too many levels of symbolic links',
    }[damage]
    match damage:
        case 'ascii':
            library.write_bytes(b'libsqlite3.a is an ASCII sentinel')
        case 'changed-archive':
            library.write_bytes(archive('same header magic, different bytes'))
        case 'wrong-receipt':
            other = tmp_path / 'other'
            owner(other, SQLITE, '2' * 64, payload='known')
            shutil.copyfile(
                other / 'out/gometry-native-identity',
                root / 'out/gometry-native-identity',
            )
        case 'missing':
            library.unlink()
        case 'symlink':
            real = library.with_name('other.a')
            library.rename(real)
            library.symlink_to(real)
    result, output = invoke(tmp_path, 'result', {'sqlite': spec(root, pin)})
    assert result.returncode == 1
    assert message in result.stderr
    assert result.stdout == ''
    assert not output.exists()


@pytest.mark.parametrize('existing', ['directory', 'archive', 'dangling-symlink'])
def test_does_not_take_ownership_of_existing_output(tmp_path, existing):
    root = tmp_path / 'sqlite'
    pin = owner(root, SQLITE, '1' * 64, payload='known')
    output = tmp_path / 'result'
    match existing:
        case 'directory':
            output.mkdir()
        case 'archive':
            output.write_bytes(archive('keep me'))
        case 'dangling-symlink':
            output.symlink_to(tmp_path / 'absent')
    inode = output.lstat().st_ino
    result, _ = invoke(tmp_path, 'result', {'sqlite': spec(root, pin)})
    assert result.returncode == 1
    assert 'output already exists' in result.stderr
    assert output.lstat().st_ino == inode


def test_bootstrap_and_complete_catalog_share_upstream_store_roots(tmp_path):
    sqlite = tmp_path / 'sqlite'
    tiff = tmp_path / 'tiff'
    proj = tmp_path / 'proj'
    sqlite_pin = owner(sqlite, SQLITE, '1' * 64, payload='first sqlite')
    tiff_files = cmake_files(
        'tiff',
        ('tiffio.h', 'tiff.h', 'tiffconf.h', 'tiffvers.h'),
        'LICENSE.libtiff',
        'LICENSE.md',
        include='headers',
    )
    tiff_pin = owner(tiff, tiff_files, '2' * 64, payload='tiff from lib64', cmake=True)
    stale = tiff / 'out/gometry-native-source/lib/libtiff.a'
    stale.parent.mkdir()
    stale.write_text('ASCII sentinel in the wrong lib directory', encoding='ascii')
    upstream_owner = {
        'sqlite': spec(sqlite),
        'tiff': spec(tiff, tiff_pin),
    }
    upstream = success(invoke(tmp_path, 'upstream', upstream_owner))
    assert not os.path.lexists(upstream / 'proj')
    mixed, out = invoke(tmp_path, 'mixed', {}, bootstrap=upstream, compiler='clang')
    assert mixed.returncode == 1
    assert 'different native matrix' in mixed.stderr
    assert not out.exists()
    assert (upstream / 'tiff/lib/libtiff.a').read_bytes() == archive(
        'lib/libtiff.a: tiff from lib64'
    )
    assert (upstream / 'tiff/include/tiffio.h').is_file()
    upstream_meta = catalog_components(upstream)
    # The real PROJ owner at this stage is built with these absolute headers and archives.
    proj_files = cmake_files(
        'proj',
        (
            'geodesic.h',
            'proj.h',
            'proj_experimental.h',
            'proj_constants.h',
            'proj_symbol_rename.h',
            'projapps_lib.h',
            'proj/util.hpp',
            'proj/metadata.hpp',
            'proj/common.hpp',
            'proj/coordinates.hpp',
            'proj/crs.hpp',
            'proj/datum.hpp',
            'proj/coordinatesystem.hpp',
            'proj/coordinateoperation.hpp',
            'proj/io.hpp',
            'proj/nn.hpp',
        ),
        'COPYING',
        'COPYING',
    )
    proj_pin = owner(proj, proj_files, '4' * 64, payload='proj from lib64', cmake=True)
    proj_spec = {'proj': spec(proj, proj_pin)}
    lines = []
    for role, prefix, library in (
        ('sqlite', 'SQLite3', 'libsqlite3.a'),
        ('tiff', 'TIFF', 'libtiff.a'),
    ):
        root = (upstream / role).resolve(strict=True)
        lines.extend((
            f'{prefix}_INCLUDE_DIR:PATH={root}/include',
            f'{prefix}_LIBRARY:FILEPATH={root}/lib/{library}',
        ))
    (proj / 'out/gometry-native-source/build/CMakeCache.txt').write_text(
        '\n'.join(lines) + '\n', encoding='utf-8'
    )

    no_pin, out = invoke(
        tmp_path, 'not-complete', proj_spec, bootstrap=upstream, complete=True
    )
    assert no_pin.returncode == 1
    assert 'trusted receipt digest' in no_pin.stderr
    assert not out.exists()

    complete = success(
        invoke(
            tmp_path,
            'complete',
            proj_spec,
            bootstrap=upstream,
            pins={'sqlite': sqlite_pin},
            complete=True,
        )
    )
    assert upstream != complete
    assert json.loads((complete / 'catalog.json').read_bytes())['complete'] is True
    complete_meta = catalog_components(complete)
    assert set(complete_meta) == {'sqlite', 'tiff', 'proj'}
    for role, previous in upstream_meta.items():
        assert complete_meta[role]['identity'] == previous['identity']
        assert complete_meta[role]['root'] == previous['root']
        assert str((upstream / role).resolve(strict=True)) == str(
            (complete / role).resolve(strict=True)
        )
    shutil.rmtree(tmp_path / 'upstream')
    targets = {meta['root'] for meta in complete_meta.values()}
    for query in ('--references', '--requisites'):
        actual = subprocess.check_output(
            ['nix-store', '-q', query, complete], text=True, timeout=30
        ).splitlines()
        assert targets <= set(actual)

    changed_pin = owner(sqlite, SQLITE, '5' * 64, payload='changed sqlite')
    changed = success(
        invoke(
            tmp_path, 'changed', upstream_owner | {'sqlite': spec(sqlite, changed_pin)}
        )
    )
    changed_meta = catalog_components(changed)
    assert changed_meta['sqlite']['root'] != complete_meta['sqlite']['root']
    assert changed_meta['tiff']['root'] == complete_meta['tiff']['root']
    result, output = invoke(
        tmp_path, 'invalidated', proj_spec, bootstrap=changed, complete=True
    )
    assert result.returncode == 1
    assert (
        'PROJ SQLite3_INCLUDE_DIR does not match the immutable bootstrap root'
        in result.stderr
    )
    assert not output.exists()


@pytest.mark.parametrize(
    ('mode', 'diagnostic'),
    [
        ('stock', 'no matching producer disposition'),
        ('hit', 'did not link the staged archive root'),
        ('interrupted', 'expected one successful terminal'),
        ('ambiguous', 'missing, ambiguous, or wrong'),
        ('wrong-owner', 'missing, ambiguous, or wrong'),
        ('wrong-out', 'missing, ambiguous, or wrong'),
    ],
)
def test_same_bytes_with_stale_receipt_require_action_evidence(
    tmp_path, mode, diagnostic
):
    root = tmp_path / 'sqlite'
    pin = owner(root, SQLITE, '1' * 64, payload='exact unchanged archive')
    result, output = invoke(tmp_path, 'result', {'sqlite': spec(root, pin)}, mode=mode)
    assert result.returncode == 1
    assert diagnostic in result.stderr
    assert not output.exists()


def test_capture_does_not_accept_cargo_success_when_managed_caller_fails(tmp_path):
    output = tmp_path / 'action.jsonl'
    command = [sys.executable, SCRIPT, 'capture', output, '--', sys.executable, '-c']
    emit = f'print({json.dumps({"reason": "build-finished", "success": True})!r})'
    failed = subprocess.run(
        [*command, emit + '; raise SystemExit(1)'], check=False, timeout=20
    )
    assert failed.returncode != 0
    assert not output.exists()
    subprocess.run([*command, emit], check=True, timeout=20)
    assert json.loads(output.read_text())['success'] is True


def test_renamed_package_requires_explicit_name_in_cargo_id(tmp_path):
    role = 'tiff'
    root = tmp_path / role
    pin = owner(root, SQLITE, '1' * 64, payload='stale producer')
    result, output = invoke(
        tmp_path,
        'result',
        {role: spec(root, pin)},
        mode='omitted-package-name',
    )
    assert result.returncode == 1
    assert f'wrong Cargo producer owner: {role}' in result.stderr
    assert not output.exists()
