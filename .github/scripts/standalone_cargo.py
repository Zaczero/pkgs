"""Remove a workspace-only Git dependency from a standalone source archive."""

import re
import tomllib


def without_unused_workspace_patch(
    payload: bytes, normalized_lock: bytes
) -> bytes | None:
    """Remove the inherited Tokio patch only if Cargo proved this revision unused."""
    name = 'parking_lot_core'
    text = payload.decode('utf-8')
    original = tomllib.loads(text)
    patches = original.get('patch', {}).get('crates-io', {})
    patch = patches.get(name)
    if not isinstance(patch, dict) or not {'git', 'rev'} <= patch.keys():
        return None
    lock = tomllib.loads(normalized_lock.decode('utf-8'))
    source = f'git+{patch["git"]}?rev={patch["rev"]}#{patch["rev"]}'
    if not any(
        entry['name'] == name and entry.get('source') == source
        for entry in lock.get('patch', {}).get('unused', ())
    ):
        return None

    # Maturin preserves the workspace's inline patch declarations. Prove that
    # the localized edit removes exactly the unused entry after parsing.
    section = re.search(r'(?ms)^\[patch\.crates-io\][^\S\n]*\n.*?(?=^\[|\Z)', text)
    if section is None:
        raise AssertionError('cannot locate the standalone Cargo patch table')
    if len(patches) == 1:
        replacement = ''
        del original['patch']['crates-io']
        if not original['patch']:
            del original['patch']
    else:
        replacement, count = re.subn(
            rf'(?m)^{name}\s*=\s*\{{[^\n]*\}}[^\n]*\n', '', section[0]
        )
        if count != 1:
            raise AssertionError('cannot locate the inline unused Cargo patch')
        del patches[name]
    updated = text[: section.start()] + replacement + text[section.end() :]
    if tomllib.loads(updated) != original:
        raise AssertionError('pruning the unused patch changed other Cargo settings')
    return updated.encode('utf-8')
