#![deny(unsafe_code)]
#![feature(ascii_char)]
#![feature(const_index)]
#![feature(const_trait_impl)]
#![feature(likely_unlikely)]
#![feature(portable_simd)]

mod base83;
pub(crate) mod color;
mod cos;
mod decode;
mod encode;
mod errors;
mod srgb;

use std::num::NonZeroUsize;

use pyo3::exceptions::{PyOverflowError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};

use crate::errors::{Axis, BlurhashError};

impl From<BlurhashError> for PyErr {
    fn from(error: BlurhashError) -> Self {
        PyValueError::new_err(error.to_string())
    }
}

enum ComponentArg {
    Valid(u8),
    OutOfRange(String),
}

impl ComponentArg {
    const DEFAULT_X: Self = Self::Valid(4);
    const DEFAULT_Y: Self = Self::Valid(3);

    fn into_count(self, axis: Axis) -> Result<u8, BlurhashError> {
        match self {
            Self::Valid(count) => Ok(count),
            Self::OutOfRange(got) => Err(BlurhashError::InvalidComponentCount { axis, got }),
        }
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for ComponentArg {
    type Error = PyErr;

    fn extract(ob: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        let int_obj = ob.index()?;
        match int_obj.extract::<i128>() {
            Ok(count) => match u8::try_from(count) {
                Ok(count) if (1..=color::MAX_COMPONENTS as u8).contains(&count) => {
                    Ok(Self::Valid(count))
                },
                _ => Ok(Self::OutOfRange(count.to_string())),
            },
            Err(err) if err.is_instance_of::<PyOverflowError>(ob.py()) => {
                Ok(Self::OutOfRange(String::from("out of range")))
            },
            Err(err) => Err(err),
        }
    }
}

struct RgbDimensions {
    width: NonZeroUsize,
    height: NonZeroUsize,
    pixels: usize,
    rgb_len: usize,
}

impl RgbDimensions {
    fn new(width: usize, height: usize) -> Result<Self, BlurhashError> {
        let Some(width) = NonZeroUsize::new(width) else {
            return Err(BlurhashError::InvalidImageDimensions { width, height });
        };
        let Some(height) = NonZeroUsize::new(height) else {
            return Err(BlurhashError::InvalidImageDimensions {
                width: width.get(),
                height: 0,
            });
        };

        let pixels = width.get().checked_mul(height.get()).ok_or_else(|| {
            BlurhashError::ImageDimensionsTooLarge {
                width: width.get(),
                height: height.get(),
            }
        })?;
        let rgb_len =
            pixels
                .checked_mul(3)
                .ok_or_else(|| BlurhashError::ImageDimensionsTooLarge {
                    width: width.get(),
                    height: height.get(),
                })?;
        if rgb_len > isize::MAX as usize {
            return Err(BlurhashError::ImageDimensionsTooLarge {
                width: width.get(),
                height: height.get(),
            });
        }

        Ok(Self {
            width,
            height,
            pixels,
            rgb_len,
        })
    }

    const fn width(&self) -> usize {
        self.width.get()
    }

    const fn height(&self) -> usize {
        self.height.get()
    }

    const fn pixels(&self) -> usize {
        self.pixels
    }

    const fn rgb_len(&self) -> usize {
        self.rgb_len
    }

    fn validate_working_storage(
        &self,
        x_components: usize,
        y_components: usize,
    ) -> Result<(), BlurhashError> {
        if cos::dimensions_fit(self.width(), self.height(), x_components, y_components) {
            return Ok(());
        }

        Err(BlurhashError::ImageDimensionsTooLarge {
            width: self.width(),
            height: self.height(),
        })
    }
}

/// Encode a packed 8-bit RGB buffer as a BlurHash string.
///
/// Parameters
/// ----------
/// rgb : bytes
///     Packed RGB pixel buffer of length ``width * height * 3``.
/// width : int
///     Positive image width in pixels.
/// height : int
///     Positive image height in pixels.
/// x_components : int, default 4
///     Horizontal component count from 1 through 9.
/// y_components : int, default 3
///     Vertical component count from 1 through 9.
///
/// Returns
/// -------
/// str
///     The encoded ASCII BlurHash string.
///
/// Raises
/// ------
/// ValueError
///     If ``width`` or ``height`` is zero or exceeds supported storage, ``rgb``
///     does not contain ``width * height * 3`` bytes, or ``x_components`` or
///     ``y_components`` is outside ``1..=9``.
/// TypeError
///     If an argument has an incompatible Python type.
/// OverflowError
///     If ``width`` or ``height`` is negative or outside the native unsigned
///     pointer-sized integer range.
#[pyfunction]
#[pyo3(
    signature = (rgb, width, height, x_components = ComponentArg::DEFAULT_X, y_components = ComponentArg::DEFAULT_Y),
    text_signature = "(rgb, width, height, x_components=4, y_components=3)"
)]
fn encode_rgb<'py>(
    py: Python<'py>,
    rgb: &[u8],
    width: usize,
    height: usize,
    x_components: ComponentArg,
    y_components: ComponentArg,
) -> PyResult<Bound<'py, PyString>> {
    let dimensions = RgbDimensions::new(width, height)?;
    if rgb.len() != dimensions.rgb_len() {
        return Err(BlurhashError::InvalidRGBBufferLength {
            expected: dimensions.rgb_len(),
            got: rgb.len(),
        }
        .into());
    }
    let x_components = x_components.into_count(Axis::X)?;
    let y_components = y_components.into_count(Axis::Y)?;
    let encoder = encode::RgbEncoder::new(rgb, &dimensions, x_components, y_components)?;
    PyString::new_ascii_with(py, encoder.len(), |characters| {
        py.detach(|| encoder.write(characters));
        Ok(())
    })
}

/// Decode a BlurHash string into packed 8-bit RGB pixel bytes.
///
/// Surrounding whitespace on ``blurhash`` is ignored. The output buffer has
/// length ``width * height * 3`` in row-major RGB order.
///
/// Parameters
/// ----------
/// blurhash : str
///     The encoded BlurHash string.
/// width : int
///     Positive output width in pixels.
/// height : int
///     Positive output height in pixels.
/// punch : float, default 1.0
///     Finite, nonnegative AC-component contrast scale.
///
/// Returns
/// -------
/// bytes
///     Packed RGB pixel data of length ``width * height * 3``.
///
/// Raises
/// ------
/// ValueError
///     If ``blurhash`` is malformed, ``width`` or ``height`` is zero or exceeds
///     supported storage, or ``punch`` is negative or nonfinite.
/// TypeError
///     If an argument has an incompatible Python type.
/// OverflowError
///     If ``width`` or ``height`` is negative or outside the native unsigned
///     pointer-sized integer range, or ``punch`` cannot be converted to a float.
/// MemoryError
///     If Python cannot allocate the output byte buffer.
#[pyfunction]
#[pyo3(signature = (blurhash, width, height, *, punch = 1.0))]
#[expect(
    unsafe_code,
    reason = "the decoder initializes the private bytes directly"
)]
fn decode_rgb(
    py: Python<'_>,
    blurhash: &str,
    width: usize,
    height: usize,
    punch: f64,
) -> PyResult<Py<PyBytes>> {
    let dimensions = RgbDimensions::new(width, height)?;
    let blurhash = blurhash.trim();
    let decoded = decode::decode_hash(blurhash.as_bytes(), punch)?;
    if !decoded.is_flat() {
        dimensions.validate_working_storage(
            NonZeroUsize::from(decoded.num_x()).get(),
            NonZeroUsize::from(decoded.num_y()).get(),
        )?;
    }
    // SAFETY: the decoder fills all RGB triples on the flat path and all
    // width × height triples on either render path. Output references do not
    // escape; on error PyO3 drops the private bytes without reading the data.
    let out = unsafe {
        PyBytes::new_with_uninit(py, dimensions.rgb_len(), |buf| {
            py.detach(|| decoded.render_rgb_into(&dimensions, buf))
                .map_err(PyErr::from)
        })
    }?;
    Ok(out.unbind())
}

#[pymodule]
#[pyo3(name = "_lib")]
fn lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(encode_rgb, m)?)?;
    m.add_function(wrap_pyfunction!(decode_rgb, m)?)?;
    Ok(())
}
