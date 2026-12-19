"""Record release Cargo normal dependencies, not final linker membership.

Read v1 Cargo SBOM precursors from the same immutable build as the selected
products. Keep host paths and wrapper configuration out of the local report.
"""

import hashlib
import json
import re
import tomllib
from pathlib import Path


def sha256(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def _cross_host_profile(records, triple):
    """Return the sibling host release directory for an explicit --target build."""
    profiles = set()
    for record in records:
        if (
            record['reason'] != 'compiler-artifact'
            or record['target']['name'] != 'jai_runtime'
        ):
            continue
        for raw in record.get('filenames', ()):
            parts = Path(raw).parts
            for i in range(len(parts) - 2):
                if parts[i] == triple and parts[i + 1] == 'release':
                    profiles.add(Path(*parts[:i], 'release'))
    if len(profiles) != 1:
        return None
    return next(iter(profiles))


def require_release(records, triple, extra=()):
    """Require the optimized runtime and every product in this build capture."""
    required = {'jai_runtime', 'jai_runtime_staticlib', 'jai_runtime_abi', *extra}
    host_profile = _cross_host_profile(records, triple)
    seen = set()
    for record in records:
        if record['reason'] != 'compiler-artifact':
            continue
        name = record['target']['name']
        if name not in required:
            continue
        profile = record['profile']
        if profile['debug_assertions'] or profile['test']:
            raise ValueError(f'{triple}: expected a release build of {name}')
        if host_profile is not None and name == 'jai_runtime_abi':
            filenames = [Path(p) for p in record.get('filenames', ())]
            if filenames and all(p.is_relative_to(host_profile) for p in filenames):
                continue
        if profile['opt_level'] == '0':
            # jai_runtime also uses the ABI definitions in build.rs. Cargo
            # can emit a separate unoptimized host copy for that build edge.
            # It must never count as the target library, even on a native build.
            if (
                host_profile is None
                and name == 'jai_runtime_abi'
                and profile['debuginfo'] == 0
            ):
                continue
            raise ValueError(f'{triple}: expected an optimized release build of {name}')
        seen.add(name)
    if missing := required - seen:
        raise ValueError(f'{triple}: missing release artifacts: {sorted(missing)}')


def _locked_ids(lock):
    ids = {}
    for pkg in tomllib.loads(lock.decode())['package']:
        name, version = pkg['name'], pkg['version']
        if 'source' not in pkg:
            ids[f'{name}#{version}'] = {'id': f'workspace:{name}@{version}'}
        elif pkg['source'] == 'registry+https://github.com/rust-lang/crates.io-index':
            key = f'{pkg["source"]}#{name}@{version}'
            if not re.fullmatch(r'[a-f0-9]{64}', pkg['checksum']):
                raise ValueError(f'Invalid Cargo.lock checksum for {name}')
            ids[key] = {'id': key, 'checksum': pkg['checksum']}
    return ids


def _normal_units(sbom, artifacts, locked):
    crates = sbom['crates']
    built = {
        (r['package_id'], tuple(r['target']['kind']), tuple(r['features']))
        for r in artifacts
    }
    todo = [sbom['root']]
    seen = set()
    while todo:
        index = todo.pop()
        if index in seen:
            continue
        seen.add(index)
        unit = crates[index]
        key, kind, features = unit['id'], unit['kind'], unit['features']
        if (
            not isinstance(kind, list)
            or not isinstance(features, list)
            or (key, tuple(kind), tuple(features)) not in built
        ):
            raise ValueError(f'Cargo unit {index} does not match the build capture')
        # Workspace package IDs contain checkout URLs. Here crate directories
        # are named for their packages, so the basename includes name#version.
        if key.startswith('path+file:'):
            key = key.rsplit('/', 1)[-1]
        if key not in locked:
            raise ValueError(f'Cargo unit {index} missing from Cargo.lock')
        yield {**locked[key], 'kind': kind, 'features': features}
        for edge in unit['dependencies']:
            child = edge['index']
            if type(child) is not int or not 0 <= child < len(crates):
                raise ValueError('Invalid Cargo dependency index')
            if edge['kind'] == 'normal':
                todo.append(child)
            elif edge['kind'] != 'build':
                raise ValueError('Unknown Cargo dependency kind')


def _product(records, path, triple, kind, locked):
    artifacts = [r for r in records if r['reason'] == 'compiler-artifact']
    selected = [r for r in artifacts if path in map(Path, r['filenames'])]
    sidecar = Path(str(path) + '.cargo-sbom.json')
    # Keep debug companions private. Accept only the exact companion name
    # Cargo can report alongside the selected product and its SBOM.
    expected = [path, sidecar]
    alternatives = [sorted(expected)]
    if triple.endswith('-msvc'):
        alternatives.append(sorted([*expected, path.with_suffix('.pdb')]))
    elif triple.endswith('-apple-darwin') and kind == 'bin':
        alternatives.append(sorted([*expected, Path(str(path) + '.dSYM')]))
    if (
        len(selected) != 1
        or sorted(map(Path, selected[0]['filenames'])) not in alternatives
    ):
        raise ValueError(f'{path.name}: expected product and paired Cargo SBOM')
    record = selected[0]
    raw = sidecar.read_bytes()
    sbom = json.loads(raw)
    root = sbom['root']
    if (
        type(sbom['version']) is not int
        or sbom['version'] != 1
        or sbom['target'] != triple
        or type(root) is not int
        or not 0 <= root < len(sbom['crates'])
    ):
        raise ValueError(f'{path.name}: invalid Cargo SBOM version, target or root')
    unit = sbom['crates'][root]
    if (
        record['target']['kind'] != [kind]
        or (kind == 'bin' and Path(record['executable']) != path)
        or unit['kind'] != [kind]
        or unit['id'] != record['package_id']
        or unit['features'] != record['features']
    ):
        raise ValueError(f'{path.name}: Cargo SBOM root does not match product')
    rustc = sbom['rustc']
    if not (
        re.fullmatch(r'[a-f0-9]{40}', rustc['commit_hash'])
        and re.fullmatch(r'[\w.-]+', rustc['host'])
        and re.fullmatch(r'[\w.+-]+', rustc['version'])
    ):
        raise ValueError('Invalid Cargo SBOM rustc identity')
    return {
        'target': triple,
        'kind': kind,
        'sha256': sha256(path),
        'precursor_sha256': hashlib.sha256(raw).hexdigest(),
        'rustc': {k: rustc[k] for k in ('host', 'version', 'commit_hash')},
        'normal_units': list(_normal_units(sbom, artifacts, locked)),
    }


def record_inputs(destination, lockfile, products):
    """Write build evidence outside the archive. Reuse its hashes for staging."""
    lock = lockfile.read_bytes()
    locked = _locked_ids(lock)
    reports = {
        role: _product(*selection, locked) for role, selection in products.items()
    }
    report = {'lock_sha256': hashlib.sha256(lock).hexdigest(), 'products': reports}
    with destination.open('x', encoding='utf-8') as output:
        json.dump(report, output, indent=2, sort_keys=True)
        output.write('\n')
    return {path: reports[role]['sha256'] for role, (_, path, _, _) in products.items()}
