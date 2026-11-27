"""pyo3stubs configuration for zid."""

from pathlib import Path

from pyo3stubs import StubConfig

ROOT = Path(__file__).resolve().parent.parent


def config() -> StubConfig:
    return StubConfig(
        module='zid._lib',
        stub_path=ROOT / 'python' / 'zid' / '_lib.pyi',
        src_root=ROOT / 'src',
    )
