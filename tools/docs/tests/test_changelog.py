"""Check release history with and without local Git metadata."""

from tools.docs import changelog


def test_package_history(tmp_path, monkeypatch):
    docs = tmp_path / 'alpha/docs'
    docs.mkdir(parents=True)
    (docs / 'guide.md').touch()
    (tmp_path / 'CHANGELOG.md').write_text("""# Changelog

[alpha](#alpha) · [beta](#beta)

## alpha

### alpha 2.0.0

- See [upgrade](alpha/docs/guide.md#upgrade).

### alpha 1.0.0

- [Guide](alpha/docs/old.md) and `[code](alpha/docs/old.md)`.

## beta

### beta 1.0.0

- Different package.
""")
    repo = 'https://github.com/example/packages'
    archive = changelog._page(docs, 'Alpha', repo)
    assert 'Different package' not in archive
    assert 'release-meta' not in archive
    assert '[upgrade](../guide.md#upgrade)' in archive
    assert (
        '[Guide](https://github.com/example/packages/blob/main/alpha/docs/old.md)'
        in archive
    )
    (tmp_path / '.git').mkdir()
    monkeypatch.setattr(
        changelog.subprocess,
        'check_output',
        lambda *_args, **_kwargs: '1.0.0 abc12345 2025-01-03 tag12345 \n',
    )
    page = changelog._page(docs, 'Alpha', repo)
    preview, tagged = page.split('## 1.0.0')
    assert '## 2.0.0' in preview and '/commit/' not in preview
    assert '2025-01-03' in tagged and '/commit/abc12345' in tagged
    assert '/blob/abc12345/alpha/docs/old.md' in tagged
    assert '`[code](alpha/docs/old.md)`' in tagged
