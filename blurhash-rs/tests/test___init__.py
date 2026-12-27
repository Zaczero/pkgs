import pickle
import subprocess
import sys
from pathlib import Path

import pytest
from blurhash_rs import BlurhashDecodeError, decode, decode_rgb, encode, encode_rgb
from PIL import Image


def _assert_bytes_close(
    actual: bytes,
    expected: bytes,
    *,
    max_abs_diff: int,
    max_mean_abs_diff: float,
    max_different_bytes: int,
) -> None:
    assert len(actual) == len(expected)
    diffs = [abs(a - b) for a, b in zip(actual, expected, strict=True)]
    assert max(diffs) <= max_abs_diff
    assert (sum(diffs) / len(diffs)) <= max_mean_abs_diff
    assert sum(1 for d in diffs if d) <= max_different_bytes


_DATA_DIR = Path(__file__).resolve().parent / 'data'


def _load_rgbhex(filename: str, *, width: int, height: int):
    path = _DATA_DIR / filename
    rgb: list[int] = []

    for raw_line in path.read_text(encoding='utf-8').splitlines():
        line = raw_line.split('#', 1)[0].strip()
        if not line:
            continue

        for token in line.split():
            token = token.strip()
            token = token.removeprefix('0x')

            if len(token) != 6:
                raise AssertionError(f'{path}: expected RRGGBB token, got {token!r}')

            try:
                r = int(token[0:2], 16)
                g = int(token[2:4], 16)
                b = int(token[4:6], 16)
            except ValueError as e:
                raise AssertionError(
                    f'{path}: expected RRGGBB token, got {token!r}'
                ) from e

            rgb.extend((r, g, b))

    expected_len = width * height * 3
    assert len(rgb) == expected_len, (
        f'{path}: expected {expected_len} bytes, got {len(rgb)}'
    )
    return bytes(rgb)


_SMALL_PATTERN_RGB = _load_rgbhex('small_pattern_4x3.rgbhex', width=4, height=3)


def test_import_and_rgb_api_do_not_import_pillow() -> None:
    script = (
        'import sys; '
        'import blurhash_rs; '
        "assert 'PIL' not in sys.modules; "
        "h = blurhash_rs.encode_rgb(b'\\xff\\x00\\x00', 1, 1, 1, 1); "
        "assert h == '00TI:j'; "
        "assert blurhash_rs.decode_rgb(h, 1, 1) == b'\\xff\\x00\\x00'; "
        "assert 'PIL' not in sys.modules"
    )
    subprocess.run([sys.executable, '-c', script], check=True, timeout=30)


def test_encode_1x1_red_matches_reference() -> None:
    img = Image.new('RGB', (1, 1), (255, 0, 0))
    assert encode(img, 1, 1) == '00TI:j'
    assert encode(img, x_components=1, y_components=1) == '00TI:j'
    assert encode_rgb(bytes((255, 0, 0)), 1, 1, 1, 1) == '00TI:j'
    assert (
        encode_rgb(bytes((255, 0, 0)), 1, 1, x_components=1, y_components=1) == '00TI:j'
    )


@pytest.mark.parametrize('size', [(0, 0), (0, 1), (1, 0)])
def test_encode_rejects_zero_dimensions(size: tuple[int, int]) -> None:
    with pytest.raises(
        ValueError,
        match='width and height must be positive',
    ):
        encode(Image.new('RGB', size))


def test_decode_1x1_round_trip() -> None:
    img = Image.new('RGB', (1, 1), (255, 0, 0))
    decoded = decode(encode(img), 1, 1)
    assert decoded.mode == 'RGB'
    assert decoded.size == (1, 1)
    assert decoded.tobytes() == bytes((255, 0, 0))
    assert decode_rgb(encode_rgb(bytes((255, 0, 0)), 1, 1), 1, 1) == bytes((255, 0, 0))


@pytest.mark.parametrize('size', [(1, 1), (1, 2), (2, 1)])
def test_decode_accepts_positive_dimension_boundaries(size: tuple[int, int]) -> None:
    img = decode('00TI:j', *size)
    assert img.mode == 'RGB'
    assert img.size == size


def test_encode_small_pattern_matches_reference() -> None:
    img = Image.frombytes('RGB', (4, 3), _SMALL_PATTERN_RGB)
    assert encode(img, 4, 3) == 'LzJkWT?SSs?F~q$um-krE0vfmJ5t'
    assert encode_rgb(_SMALL_PATTERN_RGB, 4, 3) == 'LzJkWT?SSs?F~q$um-krE0vfmJ5t'


def test_encode_accepts_rgba_input_ignores_alpha_matches_rgb() -> None:
    rgb = _SMALL_PATTERN_RGB
    rgba = bytearray()
    for i in range(0, len(rgb), 3):
        rgba.extend((
            rgb[i],
            rgb[i + 1],
            rgb[i + 2],
            0 if (i // 3) % 2 == 0 else 255,
        ))

    img = Image.frombytes('RGBA', (4, 3), rgba)
    assert encode(img, 4, 3) == 'LzJkWT?SSs?F~q$um-krE0vfmJ5t'


@pytest.mark.parametrize('bad', [-1, 0, 10, 300, -(1 << 100), 1 << 100])
def test_encode_rejects_invalid_component_count(bad: int) -> None:
    img = Image.new('RGB', (1, 1), (255, 0, 0))
    rgb = bytes((255, 0, 0))
    with pytest.raises(
        ValueError,
        match=f'x component count must be between 1 and 9, got {bad}',
    ):
        encode(img, bad, 1)
    with pytest.raises(
        ValueError,
        match=f'y component count must be between 1 and 9, got {bad}',
    ):
        encode(img, 1, bad)
    with pytest.raises(
        ValueError,
        match=f'x component count must be between 1 and 9, got {bad}',
    ):
        encode_rgb(rgb, 1, 1, bad, 1)
    with pytest.raises(
        ValueError,
        match=f'y component count must be between 1 and 9, got {bad}',
    ):
        encode_rgb(rgb, 1, 1, 1, bad)


def test_encode_rgb_reports_dimension_then_buffer_then_component_errors() -> None:
    with pytest.raises(
        ValueError, match=r'^width and height must be positive, got 0x1$'
    ):
        encode_rgb(b'x', 0, 1, 0, 10)
    with pytest.raises(ValueError, match=r'^RGB buffer must contain 3 bytes, got 1$'):
        encode_rgb(b'x', 1, 1, 0, 10)
    with pytest.raises(
        ValueError, match=r'^x component count must be between 1 and 9, got 0$'
    ):
        encode_rgb(b'xxx', 1, 1, 0, 10)


def test_decode_known_hash_matches_reference_bytes() -> None:
    hash_ = 'LEHV6nWB2yk8pyo0adR*.7kCMdnj'
    img = decode(hash_, 8, 8)
    assert img.mode == 'RGB'
    assert img.size == (8, 8)

    reference = _load_rgbhex('decode_known_hash_8x8.rgbhex', width=8, height=8)
    _assert_bytes_close(
        img.tobytes(),
        reference,
        max_abs_diff=2,
        max_mean_abs_diff=0.05,
        max_different_bytes=32,
    )


@pytest.mark.parametrize(
    ('punch', 'red'),
    [(0.0, 0), (0.25, 5), (0.5, 10), (1.0, 18), (2.0, 29), (1e308, 255)],
)
def test_decode_punch_scales_ac_contrast(punch: float, red: int) -> None:
    # Two horizontal components: black DC and red AC = 1/166 in linear RGB.
    image = decode('100000|c', 1, 1, punch=punch)
    assert image.getpixel((0, 0)) == (red, 0, 0)


@pytest.mark.parametrize('punch', [0.0, 0.5, 1.0, 2.0, 1e308])
def test_decode_punch_preserves_dc_with_zero_ac(punch: float) -> None:
    image = decode('10TI:jfQ', 2, 2, punch=punch)
    assert image.tobytes() == bytes((255, 0, 0)) * 4


@pytest.mark.parametrize('punch', [0.0, -0.0, 0.5, 1.0, 1e308])
@pytest.mark.parametrize('size', [(1, 1), (32, 32), (128, 128)])
def test_decode_single_component_is_uniform(
    punch: float, size: tuple[int, int]
) -> None:
    image = decode('00TI:j', *size, punch=punch)
    assert image.tobytes() == bytes((255, 0, 0)) * (size[0] * size[1])


@pytest.mark.parametrize('punch', [0.0, -0.0])
def test_decode_zero_punch_removes_nonzero_ac(punch: float) -> None:
    image = decode('10TI:j|c', 33, 17, punch=punch)
    assert image.tobytes() == bytes((255, 0, 0)) * (33 * 17)


@pytest.mark.parametrize('punch', [-1.0, float('nan'), float('inf'), float('-inf')])
def test_decode_rejects_invalid_punch(punch: float) -> None:
    with pytest.raises(BlurhashDecodeError):
        decode('00TI:j', 1, 1, punch=punch)


def test_decode_invalid_blurhash_raises() -> None:
    with pytest.raises(BlurhashDecodeError) as excinfo:
        decode('not a blurhash', 8, 8)
    assert excinfo.value.blurhash == 'not a blurhash'


@pytest.mark.parametrize('size', [(0, 0), (0, 1), (1, 0)])
def test_decode_rejects_zero_dimensions(size: tuple[int, int]) -> None:
    with pytest.raises(
        BlurhashDecodeError,
        match='width and height must be positive',
    ):
        decode('00TI:j', *size)


def test_decode_rejects_width_height_overflow() -> None:
    with pytest.raises(BlurhashDecodeError, match='image dimensions'):
        decode('00TI:j', sys.maxsize, 3)


def test_decode_rejects_rgb_channel_overflow() -> None:
    max_usize = sys.maxsize * 2 + 1
    with pytest.raises(BlurhashDecodeError, match='image dimensions'):
        decode('00TI:j', max_usize // 3 + 1, 1)


def test_decode_rejects_unrepresentable_cosine_storage() -> None:
    with pytest.raises(BlurhashDecodeError, match='supported storage size'):
        decode('=000000000000000000000', 1, sys.maxsize // 3)


def test_native_encode_accepts_largest_representable_rgb_length() -> None:
    width = sys.maxsize // 3
    with pytest.raises(
        ValueError,
        match=f'RGB buffer must contain {width * 3} bytes, got 0',
    ):
        encode_rgb(b'', width, 1, 1, 1)


@pytest.mark.parametrize(
    'size',
    [(sys.maxsize, 3), ((sys.maxsize * 2 + 1) // 3 + 1, 1)],
)
def test_native_encode_rejects_dimension_overflow(size: tuple[int, int]) -> None:
    with pytest.raises(ValueError, match='image dimensions'):
        encode_rgb(b'', *size, 1, 1)


@pytest.mark.parametrize('size', [(-1, 1), (1, -1), (1 << 128, 1), (1, 1 << 128)])
def test_decode_rejects_negative_and_huge_python_dimensions(
    size: tuple[int, int],
) -> None:
    with pytest.raises(BlurhashDecodeError):
        decode('00TI:j', *size)


@pytest.mark.parametrize('punch', [0.0, -0.0, 1.0])
def test_decode_rejects_out_of_range_ac_component(punch: float) -> None:
    with pytest.raises(BlurhashDecodeError) as excinfo:
        decode('100000~~', 8, 8, punch=punch)
    assert isinstance(excinfo.value, ValueError)
    assert excinfo.value.blurhash == '100000~~'
    assert str(excinfo.value) == 'blurhash contains an invalid value at index 6'


def test_decode_whitespace_suffix_is_ignored() -> None:
    hash_ = 'LEHV6nWB2yk8pyo0adR*.7kCMdnj'
    clean = decode(hash_, 8, 8)
    trimmed = decode(f' {hash_}\n', 8, 8)
    assert trimmed.tobytes() == clean.tobytes()


@pytest.mark.parametrize('bad_hash', ['}00000', '~00000', '00~~~~'])
def test_decode_rejects_reserved_size_flags_and_out_of_range_dc(bad_hash: str) -> None:
    with pytest.raises(BlurhashDecodeError):
        decode(bad_hash, 4, 4)


def test_decode_error_pickle_preserves_blurhash_attribute() -> None:
    for blurhash in ('bad', '', None):
        err = BlurhashDecodeError(blurhash, 'invalid hash')  # pyright: ignore[reportArgumentType]
        # ruff: ignore[suspicious-pickle-usage] - local round-trip test
        restored = pickle.loads(pickle.dumps(err))
        assert isinstance(restored, BlurhashDecodeError)
        assert str(restored) == 'invalid hash'
        assert restored.blurhash == blurhash


def test_encode_component_count_preserves_index_overflow_and_huge_ints() -> None:
    class OverflowIndex:
        def __index__(self) -> int:
            msg = 'provider overflow'
            raise OverflowError(msg)

    with pytest.raises(OverflowError, match='provider overflow'):
        encode_rgb(b'\x00\x00\x00', 1, 1, OverflowIndex(), 1)

    with pytest.raises(
        ValueError,
        match='x component count must be between 1 and 9, got out of range',
    ):
        encode_rgb(b'\x00\x00\x00', 1, 1, 10**10_000, 1)

    assert encode_rgb(b'\x00\x00\x00', 1, 1, 1, 1) == '000000'
