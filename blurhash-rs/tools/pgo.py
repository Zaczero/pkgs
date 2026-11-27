"""Train native and Pillow BlurHash paths across practical thumbnail and preview regimes."""

from __future__ import annotations

import random
import sys
from pathlib import Path

import pgo_process

GENERATE_FLAGS = ()
PACKAGE = Path(__file__).resolve().parents[1]
OPERATIONS = 1_690
stage_generator = pgo_process.stage_generator
verify_runtime = pgo_process.verify_runtime
known_profile_diagnostic = pgo_process.known_profile_diagnostic


def collect(output: Path) -> Path:
    from blurhash_rs import _lib

    return pgo_process.collect(
        output,
        Path(__file__),
        Path(_lib.__file__),
        units=OPERATIONS,
        functions=['encode_rgb', 'decode_rgb', 'cos_axis_simd_cached', 'render_pixels'],
    )


def test(output: Path) -> None:
    pgo_process.run_tests(output, PACKAGE)


def _synth_rgb(width: int, height: int, pattern: str, rng: random.Random, seed_bias: int) -> bytes:
    if pattern == 'gradient':
        return bytes(
            channel
            for y in range(height)
            for x in range(width)
            for channel in (
                (x * 255 // max(width - 1, 1) + seed_bias) & 255,
                (y * 255 // max(height - 1, 1) + seed_bias * 3) & 255,
                ((x + y) * 255 // max(width + height - 2, 1)) & 255,
            )
        )
    if pattern == 'blocks':
        return bytes(
            ((x // 8 * 37 + y // 8 * 73 + seed_bias * 19 + c * 53) & 255)
            for y in range(height)
            for x in range(width)
            for c in range(3)
        )
    return rng.randbytes(width * height * 3)


def train() -> None:
    from blurhash_rs import (
        _lib,
        blurhash_decode,
        blurhash_encode,
        decode_rgb,
        encode_rgb,
    )
    from PIL import Image

    rng = random.Random(327851)
    units = 0
    # Practical everyday thumbnail and preview regimes: 4x3 is dominant, with
    # rarer component counts and Pillow modes represented without faulty inputs.
    regimes = (
        (32, 32, 4, 3, 'RGB', 'gradient', 60),
        (64, 48, 4, 3, 'RGB', 'blocks', 80),
        (64, 48, 4, 3, 'RGBA', 'noise', 40),
        (128, 96, 4, 3, 'RGB', 'blocks', 50),
        (128, 96, 5, 4, 'RGB', 'gradient', 30),
        (96, 64, 6, 4, 'L', 'gradient', 25),
        (160, 120, 4, 3, 'RGB', 'noise', 35),
        (256, 192, 4, 3, 'RGB', 'blocks', 25),
        (320, 240, 4, 3, 'RGB', 'gradient', 15),
        (96, 96, 3, 3, 'P', 'blocks', 20),
        (96, 64, 8, 6, 'RGB', 'noise', 12),
        (64, 64, 9, 9, 'RGB', 'blocks', 8),
    )
    for width, height, nx, ny, mode, pattern, reps in regimes:
        # Generate a small pool of distinct frames per regime so branch/clamping
        # distributions are not over-specialized to one constant buffer.
        pool = []
        for variant in range(4):
            raw = _synth_rgb(width, height, pattern, rng, variant * 17)
            image = Image.frombytes('RGB', (width, height), raw).convert(mode)
            rgb = image.convert('RGB').tobytes()
            expected = encode_rgb(rgb, width, height, nx, ny)
            pool.append((image, rgb, expected))
        for step in range(reps):
            image, rgb, expected = pool[step & 3]
            # punch=1.0 is the standard default; occasional non-unit punch covers
            # contrast scaling without training degenerate punch=0.0.
            punch = 1.0 if step % 10 != 9 else (1.2 if step % 20 == 9 else 0.85)
            if (
                encode_rgb(rgb, width, height, nx, ny) != expected
                or blurhash_encode(image, nx, ny) != expected
            ):
                raise RuntimeError('BlurHash training encoding changed')
            if (
                len(decode_rgb(expected, width, height, punch)) != width * height * 3
                or blurhash_decode(expected, width, height, punch=punch).size
                != (width, height)
            ):
                raise RuntimeError('BlurHash training rendering failed')
            units += 4
    # Varying thumbnail dimensions exercise cosine-table construction and cache
    # eviction alongside the repeated-size sessions above.
    for width in range(20, 65):
        height = 16 + (width % 13)
        rgb = rng.randbytes(width * height * 3)
        value = encode_rgb(rgb, width, height, 4, 3)
        if len(decode_rgb(value, width, height, 1.0)) != width * height * 3:
            raise RuntimeError('BlurHash training size variation failed')
        units += 2
    pgo_process.completed(units, Path(_lib.__file__))


if __name__ == '__main__':
    if sys.argv[1:] != ['train']:
        raise SystemExit('expected train')
    train()
