"""pyo3stubs configuration for osm_shortlink."""

from pathlib import Path

from pyo3stubs import StubConfig

ROOT = Path(__file__).resolve().parent.parent


def config() -> StubConfig:
    return StubConfig(
        module='osm_shortlink._lib',
        stub_path=ROOT / 'python' / 'osm_shortlink' / '_lib.pyi',
        src_root=ROOT / 'src',
    )
