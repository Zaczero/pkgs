"""Tests for pyproject.toml configuration discovery and create_exception! checks."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pyo3stubs.cli import load_config
from pyo3stubs.config import StubConfig, TextSignatureDefault
from pyo3stubs.leaked_types import collect_errors as leaked_types
from pyo3stubs.rust_scan import exception_names
from tests._support import make_config

if TYPE_CHECKING:
    from pathlib import Path


def _write_pkg(tmp_path: Path, pyproject: str) -> Path:
    (tmp_path / 'src').mkdir()
    stub = tmp_path / 'python' / 'demo_pkg' / '_lib.pyi'
    stub.parent.mkdir(parents=True)
    stub.write_text('def ping() -> None: ...\n', encoding='utf-8')
    path = tmp_path / 'pyproject.toml'
    path.write_text(pyproject, encoding='utf-8')
    return path


def test_from_pyproject_derives_maturin_and_ruff_defaults(tmp_path: Path) -> None:
    pyproject = _write_pkg(
        tmp_path,
        """
[tool.maturin]
module-name = "demo_pkg._lib"
python-source = "python"

[tool.ruff.lint.pydocstyle]
convention = "google"
""",
    )
    cfg = StubConfig.from_pyproject(pyproject)
    assert cfg.module == 'demo_pkg._lib'
    assert cfg.stub_path == tmp_path.resolve() / 'python' / 'demo_pkg' / '_lib.pyi'
    assert cfg.src_root == tmp_path.resolve() / 'src'
    assert cfg.docstring_style == 'google'
    assert load_config(pyproject) == cfg
    assert load_config(tmp_path) == cfg


def test_from_pyproject_parses_pyo3stubs_overrides(tmp_path: Path) -> None:
    pyproject = _write_pkg(
        tmp_path,
        """
[tool.maturin]
module-name = "demo_pkg._lib"
python-source = "python"

[tool.pyo3stubs]
public-doc-module = "demo_pkg"
typecheck-targets = ["python/demo_pkg"]
uninspectable-allowlist = { SendError = "create_exception! subclass" }

[tool.pyo3stubs.text-signature-default-aliases."Arg::DEFAULT"]
value = 4
reason = "validated in Rust"
""",
    )
    cfg = StubConfig.from_pyproject(pyproject)
    assert cfg.public_doc_module == 'demo_pkg'
    assert cfg.typecheck_targets == (tmp_path.resolve() / 'python' / 'demo_pkg',)
    assert cfg.uninspectable_allowlist == {'SendError': 'create_exception! subclass'}
    assert cfg.text_signature_default_aliases == {
        'Arg::DEFAULT': TextSignatureDefault(value=4, reason='validated in Rust')
    }


def test_from_pyproject_rejects_unknown_keys(tmp_path: Path) -> None:
    pyproject = _write_pkg(
        tmp_path,
        """
[tool.maturin]
module-name = "demo_pkg._lib"
python-source = "python"

[tool.pyo3stubs]
unknown-flag = true
""",
    )
    with pytest.raises(
        ValueError, match='unknown \\[tool\\.pyo3stubs\\] keys: unknown-flag'
    ):
        StubConfig.from_pyproject(pyproject)


@pytest.mark.usefixtures('rust_parser')
def test_create_exception_scan_and_leak_detection(tmp_path: Path) -> None:
    missing_dir = tmp_path / 'missing'
    missing_dir.mkdir()
    cfg_missing = make_config(
        missing_dir,
        src_text='pyo3::create_exception!(fakepkg._lib, MissingError, pyo3::exceptions::PyException);\n',
    )
    assert exception_names(cfg_missing) == {'MissingError': 'lib.rs'}
    errors = leaked_types(cfg_missing)
    assert any(
        "create_exception! 'MissingError' is not registered" in e for e in errors
    )
    assert any(
        "create_exception! 'MissingError' is missing a public class stub" in e
        for e in errors
    )

    # Allowlisted exception clears the violation and tracks allowlist usage.
    allowed_dir = tmp_path / 'allowed'
    allowed_dir.mkdir()
    cfg_allowed = make_config(
        allowed_dir,
        src_text='create_exception!(fakepkg._lib, MissingError, PyException);\n',
        leak_allowlist={'MissingError': 'internal test fixture'},
    )
    assert list(leaked_types(cfg_allowed)) == []


def test_from_pyproject_text_signature_default_literal(tmp_path: Path) -> None:
    (tmp_path / 'src').mkdir()
    stub = tmp_path / 'python' / 'demo' / '_lib.pyi'
    stub.parent.mkdir(parents=True)
    stub.write_text('', encoding='utf-8')
    (tmp_path / 'pyproject.toml').write_text(
        '[tool.maturin]\n'
        'module-name = "demo._lib"\n'
        'python-source = "python"\n'
        '[tool.pyo3stubs.text-signature-default-aliases."inherit()"]\n'
        'literal = "..."\n'
        'reason = "Ellipsis sentinel"\n'
        '[tool.pyo3stubs.text-signature-default-aliases."none_default()"]\n'
        'literal = "None"\n'
        'reason = "None sentinel"\n',
        encoding='utf-8',
    )
    cfg = StubConfig.from_pyproject(tmp_path)
    assert cfg.text_signature_default_aliases['inherit()'].value is Ellipsis
    assert cfg.text_signature_default_aliases['none_default()'].value is None
