use super::*;

/// Reported sequence length when discoverable without draining a bare
/// iterable (`list`/`tuple`/`ndarray`/buffer). Scalars and bare iterators
/// (no `__len__`) return `None`.
pub(crate) fn coordinate_sequence_len_hint(
    value: &Bound<'_, PyAny>,
    name: &str,
) -> PyResult<Option<usize>> {
    // Do not invoke a user `__float__` provider merely to discover the pair
    // length. Numeric admission below owns that conversion and must call it
    // once. Use validated buffer length when available.
    if let Some(buffer) = FloatBuffer::get(value, name, FloatInput::Coordinate)? {
        let item_count = buffer.len();
        return Ok((buffer.dimensions() != 0).then_some(item_count));
    }
    // NumPy integer/object arrays do not export as f64 buffers, but their
    // reported length still pins a paired bare iterator. A 0-D array is a
    // scalar and deliberately has no sequence length.
    if let Ok(array) = value.cast::<PyUntypedArray>() {
        return if array.ndim() == 0 {
            Ok(None)
        } else {
            reject_coordinate_buffer_rank(array.ndim(), name)?;
            crate::optional_len(value)
        };
    }
    if value.cast::<PyInt>().is_ok() || value.cast::<PyFloat>().is_ok() {
        return Ok(None);
    }
    crate::optional_len(value)
}

/// Parse a finite scalar or sequence. When `expected` is `Some` and `value` is
/// a **bare** iterable (no reported length), exact collection lets a sibling
/// list/buffer pin an infinite `itertools.repeat` (D11). Sources that report
/// `__len__` retain the ordinary collector path so the final broadcast step
/// owns finite mismatch messages.
pub(crate) fn coordinate_input_with_expected(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    name: &str,
    expected: Option<usize>,
    non_finite: &dyn Fn() -> String,
) -> PyResult<CoordinateInput> {
    if let Some(value) = coordinate_scalar_named(name, value)? {
        return Ok(CoordinateInput {
            values: vec![value],
            scalar: true,
        });
    }
    // A bare source has no length to report, so a sibling's count bounds it.
    // Sources with their own length keep the ordinary drain path, preserving
    // the shared broadcast error for finite mismatches.
    let values = if coordinate_sequence_len_hint(value, name)?.is_none()
        && let Some(expected) = expected
    {
        float_values_exact(py, value, name, FloatInput::Coordinate, expected, |got| {
            InvalidGeometryError::new_err(format!(
                "{name} must have the same length, got {got} and {expected}"
            ))
        })?
    } else {
        float_values(py, value, name, FloatInput::Coordinate)?
    };
    if column_all_finite(&values) {
        Ok(CoordinateInput {
            values,
            scalar: false,
        })
    } else {
        Err(InvalidGeometryError::new_err(non_finite()))
    }
}

pub(crate) fn parameter_input_with_expected(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    name: &str,
    expected: Option<usize>,
    non_finite: &dyn Fn() -> String,
) -> PyResult<CoordinateInput> {
    if let Some(value) = f64_scalar_named(name, value)? {
        if value.is_finite() {
            return Ok(CoordinateInput {
                values: vec![value],
                scalar: true,
            });
        }
        return Err(GeometryError::new_err(non_finite()));
    }
    let values = if coordinate_sequence_len_hint(value, name)?.is_none()
        && let Some(expected) = expected
    {
        float_values_exact(py, value, name, FloatInput::Parameter, expected, |got| {
            GeometryError::new_err(format!(
                "{name} must have the same length, got {got} and {expected}"
            ))
        })?
    } else {
        float_values(py, value, name, FloatInput::Parameter)?
    };
    if column_all_finite(&values) {
        Ok(CoordinateInput {
            values,
            scalar: false,
        })
    } else {
        Err(GeometryError::new_err(non_finite()))
    }
}

pub(crate) fn optional_coordinate_input_with_expected(
    py: Python<'_>,
    value: Option<&Bound<'_, PyAny>>,
    name: &str,
    expected: Option<usize>,
) -> PyResult<Option<CoordinateInput>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    coordinate_input_with_expected(py, value, name, expected, &|| {
        format!("{name} must be finite")
    })
    .map(Some)
}

pub(crate) fn coordinate_inputs_are_scalar(
    x: &CoordinateInput,
    y: &CoordinateInput,
    z: Option<&CoordinateInput>,
    t: Option<&CoordinateInput>,
) -> bool {
    x.scalar && y.scalar && z.is_none_or(|value| value.scalar) && t.is_none_or(|value| value.scalar)
}

pub(crate) type ZtInput = Zt<CoordinateInput>;

impl ZtInput {
    const fn mismatch_name(&self) -> &'static str {
        match self {
            Self::None => "x and y",
            Self::Z(_) => "x, y, and z",
            Self::T(_) => "x, y, and t",
            Self::Zt { .. } => "x, y, z, and t",
        }
    }

    fn broadcast(&mut self, len: usize, mismatch_name: &str) -> PyResult<()> {
        match self {
            Self::None => Ok(()),
            Self::Z(z) => broadcast_coordinate_input(z, len, mismatch_name),
            Self::T(t) => broadcast_coordinate_input(t, len, mismatch_name),
            Self::Zt { z, t } => {
                broadcast_coordinate_input(z, len, mismatch_name)?;
                broadcast_coordinate_input(t, len, mismatch_name)
            },
        }
    }

    const fn lanes_mut(&mut self) -> ZtLanes<'_> {
        match self {
            Self::None => Zt::None,
            Self::Z(z) => Zt::Z(z.values.as_mut_slice()),
            Self::T(t) => Zt::T(t.values.as_mut_slice()),
            Self::Zt { z, t } => Zt::Zt {
                z: z.values.as_mut_slice(),
                t: t.values.as_mut_slice(),
            },
        }
    }

    const fn lanes(&self) -> ZtLaneRefs<'_> {
        match self {
            Self::None => Zt::None,
            Self::Z(z) => Zt::Z(z.values.as_slice()),
            Self::T(t) => Zt::T(t.values.as_slice()),
            Self::Zt { z, t } => Zt::Zt {
                z: z.values.as_slice(),
                t: t.values.as_slice(),
            },
        }
    }
}

/// Mutable `(x, y, z/t)` column views into a [`CrsCoordinateArgs`].
pub(crate) type CoordinateColumnsMut<'a> = (&'a mut [f64], &'a mut [f64], ZtLanes<'a>);

/// Immutable `(x, y, z/t)` column views into a [`CrsCoordinateArgs`].
pub(crate) type CoordinateColumns<'a> = (&'a [f64], &'a [f64], ZtLaneRefs<'a>);

/// Parsed, broadcast-aligned `x`/`y`/`z`/`t` columns for the raw coordinate
/// entry points (`crs_transform`, `crs_apply`, `crs_roundtrip`). Owns the
/// cross-field invariants: T-only lanes are allowed, scalar-in/scalar-out
/// detection happens before broadcasting, and every present column shares one
/// length.
pub(crate) struct CrsCoordinateArgs {
    pub x: CoordinateInput,
    pub y: CoordinateInput,
    pub zt: ZtInput,
    pub scalar: bool,
}

impl CrsCoordinateArgs {
    pub(crate) fn parse(
        py: Python<'_>,
        x: &Bound<'_, PyAny>,
        y: &Bound<'_, PyAny>,
        z: Option<&Bound<'_, PyAny>>,
        t: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        Self::parse_columns(py, x, y, z, t, None)
    }

    /// Parse transform inputs in C order. Only scalars (including zero-rank
    /// arrays) expand; sequences and all array axes must agree exactly.
    /// A scalar result has an empty shape, a column has shape `[len]`.
    pub(crate) fn parse_transform(
        py: Python<'_>,
        x: &Bound<'_, PyAny>,
        y: &Bound<'_, PyAny>,
        z: Option<&Bound<'_, PyAny>>,
        t: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(Self, Vec<usize>)> {
        let mut shape = [Some(x), Some(y), z, t]
            .into_iter()
            .flatten()
            .filter_map(|value| value.cast::<PyUntypedArray>().ok())
            .find(|array| array.ndim() > 1)
            .map_or_else(Vec::new, |array| array.shape().to_vec());
        let columns = Self::parse_columns(py, x, y, z, t, Some(&shape))?;
        if shape.is_empty() && !columns.scalar {
            shape.push(columns.x.values.len());
        }
        Ok((columns, shape))
    }

    fn parse_columns(
        py: Python<'_>,
        x: &Bound<'_, PyAny>,
        y: &Bound<'_, PyAny>,
        z: Option<&Bound<'_, PyAny>>,
        t: Option<&Bound<'_, PyAny>>,
        transform_shape: Option<&[usize]>,
    ) -> PyResult<Self> {
        // A finite sibling bounds even a preceding bare iterator (D11).
        // In the multidimensional case, no iterable can have the right shape.
        let mut established = None;
        if transform_shape.is_none_or(<[usize]>::is_empty) {
            for (value, name) in [(Some(x), "x"), (Some(y), "y"), (z, "z"), (t, "t")] {
                if let Some(value) = value
                    && let Some(len) = coordinate_sequence_len_hint(value, name)?
                {
                    established = Some(len);
                    break;
                }
            }
        }
        let mut parse = |value: &Bound<'_, PyAny>, name: &str| {
            let input = if let Some(shape) = transform_shape {
                transform_input(py, value, name, shape, established)?
            } else {
                coordinate_input_with_expected(py, value, name, established, &|| {
                    format!("{name} must be finite")
                })?
            };
            if !input.scalar {
                established.get_or_insert(input.values.len());
            }
            Ok::<_, PyErr>(input)
        };
        let mut x = parse(x, "x")?;
        let mut y = parse(y, "y")?;
        let z = z
            .filter(|v| !v.is_none())
            .map(|v| parse(v, "z"))
            .transpose()?;
        let t = t
            .filter(|v| !v.is_none())
            .map(|v| parse(v, "t"))
            .transpose()?;
        // Only non-scalars establish a transform's length; even an empty
        // sequence fixes it. Roundtrip retains its column-only contract.
        let scalar = coordinate_inputs_are_scalar(&x, &y, z.as_ref(), t.as_ref());
        let len = [Some(&x), Some(&y), z.as_ref(), t.as_ref()]
            .into_iter()
            .flatten()
            .filter(|lane| transform_shape.is_none() || !lane.scalar)
            .map(|lane| lane.values.len())
            .max()
            .unwrap_or(1);
        let mut zt = match (z, t) {
            (None, None) => Zt::None,
            (Some(z), None) => Zt::Z(z),
            (None, Some(t)) => Zt::T(t),
            (Some(z), Some(t)) => Zt::Zt { z, t },
        };
        let mismatch_name = zt.mismatch_name();
        broadcast_coordinate_input(&mut x, len, mismatch_name)?;
        broadcast_coordinate_input(&mut y, len, mismatch_name)?;
        zt.broadcast(len, mismatch_name)?;
        Ok(Self { x, y, zt, scalar })
    }

    /// Mutable column views for the in-place transform kernels.
    pub(crate) fn columns_mut(&mut self) -> CoordinateColumnsMut<'_> {
        (&mut self.x.values, &mut self.y.values, self.zt.lanes_mut())
    }

    /// Immutable column views for the read-only kernels.
    pub(crate) fn columns(&self) -> CoordinateColumns<'_> {
        (&self.x.values, &self.y.values, self.zt.lanes())
    }
}

/// Retain the scalar conversion and iterator contracts of coordinate columns,
/// with a flat index on our own validation errors, not on provider exceptions.
fn transform_input(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
    name: &str,
    shape: &[usize],
    expected: Option<usize>,
) -> PyResult<CoordinateInput> {
    use parameters::not_a_float_iterable;

    use crate::boundary::coordinates::checked_vector_len;
    use crate::boundary::input::coordinate_number;
    use crate::boundary::reserve::map_py_items;

    let invalid = |index: usize| {
        let error = InvalidGeometryError::new_err(format!("{name} must be finite"));
        drop(error.value(py).setattr("coordinate_index", index));
        drop(error.value(py).setattr("code", "invalid_coordinate"));
        error
    };
    let mismatch = || {
        InvalidGeometryError::new_err(format!(
            "{name} must be scalar or have the same shape as the other coordinate arrays (expected {shape:?})"
        ))
    };
    let mut index = 0_usize;
    let mut item = |value: &Bound<'_, PyAny>| {
        let number = coordinate_number::<false>(name, value, || invalid(index))?
            .ok_or_else(|| not_a_float_iterable(name))?;
        index = index.saturating_add(1);
        Ok::<_, PyErr>(number)
    };
    let array = value.cast::<PyUntypedArray>().ok();
    if (shape.is_empty() || array.is_none_or(|array| array.ndim() == 0))
        && let Some(number) = coordinate_number::<true>(name, value, || invalid(0))?
    {
        return Ok(CoordinateInput {
            values: vec![number],
            scalar: true,
        });
    }
    let (kind, count) = if shape.is_empty() {
        (FloatInput::Coordinate, None)
    } else {
        let array = array.ok_or_else(mismatch)?;
        reject_masked_array(value)?;
        if array.shape() != shape {
            return Err(mismatch());
        }
        let count = checked_vector_len::<f64>(array.len(), "coordinate column")?;
        // We have validated the rank above. Use the rank-independent float
        // buffer capture for arbitrary byte strides, including zero and negative.
        (FloatInput::Parameter, Some(count))
    };
    let values = if let Some(buffer) = FloatBuffer::get(value, name, kind)? {
        if count.is_some() && buffer.shape() != shape {
            return Err(mismatch());
        }
        let values = buffer.copy_column(py)?;
        if !column_all_finite(&values) {
            let index = values
                .iter()
                .position(|v| !v.is_finite())
                .expect("non-finite coordinate");
            return Err(invalid(index));
        }
        values
    } else if let Some(count) = count {
        // ndarray.flat walks logical C order without materializing a dense
        // array. Check individual objects before conversion (not astype).
        let flat = py
            .get_type::<PyUntypedArray>()
            .getattr("flat")?
            .call_method1("__get__", (value,))?;
        collect_py_iter_exact(&flat, count, |v| item(&v), |_| mismatch())?
    } else if let Some(expected) = expected
        && coordinate_sequence_len_hint(value, name)?.is_none()
    {
        let iter = py_iter_or_error(value, || not_a_float_iterable(name))?;
        collect_py_iter_exact_from_iter(
            value,
            iter,
            expected,
            |v| item(&v),
            |got| {
                InvalidGeometryError::new_err(format!(
                    "{name} must have the same length, got {got} and {expected}"
                ))
            },
        )?
    } else {
        map_py_items(value, || not_a_float_iterable(name), item)?
    };
    Ok(CoordinateInput {
        values,
        scalar: false,
    })
}

pub(crate) fn broadcast_crs_coordinate_inputs(
    x: &mut CoordinateInput,
    y: &mut CoordinateInput,
    z: &mut Option<CoordinateInput>,
    t: &mut Option<CoordinateInput>,
) -> PyResult<usize> {
    if x.values.len() != y.values.len() && !x.scalar && !y.scalar {
        ensure_coordinate_len(x.values.len(), y.values.len(), "x", "y")?;
    }

    let mut len = x.values.len().max(y.values.len());
    if let Some(value) = z.as_ref() {
        len = len.max(value.values.len());
    }
    if let Some(value) = t.as_ref() {
        len = len.max(value.values.len());
    }
    let mismatch_name = if t.is_some() {
        "x, y, z, and t"
    } else if z.is_some() {
        "x, y, and z"
    } else {
        "x and y"
    };
    broadcast_coordinate_input(x, len, mismatch_name)?;
    broadcast_coordinate_input(y, len, mismatch_name)?;
    broadcast_optional_coordinate_input(z, len, mismatch_name)?;
    broadcast_optional_coordinate_input(t, len, mismatch_name)?;
    Ok(len)
}

pub(crate) fn broadcast_coordinate_group<const N: usize>(
    mut inputs: [(&mut CoordinateInput, &str); N],
    mismatch_name: &str,
) -> PyResult<usize> {
    let len = inputs
        .iter()
        .map(|(input, _)| input.values.len())
        .max()
        .unwrap_or(0);
    for (input, name) in &mut inputs {
        if input.values.len() != len && !input.scalar {
            return Err(InvalidGeometryError::new_err(format!(
                "{mismatch_name} must have the same length, got {} and {len}",
                input.values.len(),
            )));
        }
        broadcast_coordinate_input(input, len, name)?;
    }
    Ok(len)
}

pub(crate) fn broadcast_optional_coordinate_input(
    input: &mut Option<CoordinateInput>,
    len: usize,
    mismatch_name: &str,
) -> PyResult<()> {
    let Some(input) = input else {
        return Ok(());
    };
    if input.values.len() != len && !input.scalar {
        return Err(InvalidGeometryError::new_err(format!(
            "{mismatch_name} must have the same length, got {} and {len}",
            input.values.len(),
        )));
    }
    broadcast_coordinate_input(input, len, mismatch_name)
}

pub(crate) fn broadcast_coordinate_input(
    input: &mut CoordinateInput,
    len: usize,
    name: &str,
) -> PyResult<()> {
    if input.values.len() == len {
        return Ok(());
    }
    if input.scalar {
        let value = *input
            .values
            .first()
            .expect("scalar coordinate input has one admitted value");
        input.values.resize(len, value);
        return Ok(());
    }
    Err(InvalidGeometryError::new_err(format!(
        "{name} must have the same length, got {} and {len}",
        input.values.len(),
    )))
}

pub(crate) fn ensure_coordinate_len(
    left: usize,
    right: usize,
    left_name: &str,
    right_name: &str,
) -> PyResult<()> {
    if left == right {
        Ok(())
    } else if right_name.is_empty() {
        Err(InvalidGeometryError::new_err(format!(
            "{left_name} must have the same length, got {left} and {right}"
        )))
    } else {
        Err(InvalidGeometryError::new_err(format!(
            "{left_name} and {right_name} must have the same length, got {left} and {right}"
        )))
    }
}
