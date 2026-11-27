"""pyo3stubs configuration for blurhash_rs."""

from pathlib import Path

from pyo3stubs import StubConfig, TextSignatureDefault

ROOT = Path(__file__).resolve().parent.parent


def config() -> StubConfig:
    return StubConfig(
        module='blurhash_rs._lib',
        stub_path=ROOT / 'python' / 'blurhash_rs' / '_lib.pyi',
        src_root=ROOT / 'src',
        text_signature_default_aliases={
            'ComponentArg::DEFAULT_X': TextSignatureDefault(
                value=4,
                reason='ComponentArg extracts arbitrary Python integers to raise ValueError out of range',
            ),
            'ComponentArg::DEFAULT_Y': TextSignatureDefault(
                value=3,
                reason='ComponentArg extracts arbitrary Python integers to raise ValueError out of range',
            ),
        },
    )
