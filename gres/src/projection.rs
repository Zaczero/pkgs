//! Construct final Python rows directly from native values on the consuming asyncio task.
mod checks;

use std::sync::Arc;

use checks::Direct;
pub(crate) use checks::{Column, ColumnSpec, RowChecks, column_constructor};
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::{PyStopIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};

use crate::columnar::eager::{Compact, Finished, Page as TypedPage};
use crate::failure::Failure;
use crate::json::JsonDecoder;
use crate::query::{Description, Signature};
use crate::rows::{Codec, Layout, Value};

type Page = Vec<Option<Value>>;
/// Build dense pages of complete rows. Unlike a growable result-sized allocation,
/// completed pages never move and can be released as projection advances.
#[derive(Default)]
pub(crate) struct RowBuffer {
    compact: Option<Box<Compact>>,
    pages: Vec<Page>,
    tail: Page,
    count: usize,
}
impl RowBuffer {
    pub(crate) const fn len(&self) -> usize {
        self.count
    }
    pub(crate) fn push(&mut self, codecs: &[Codec], data: &[u8]) -> Result<(), Failure> {
        // A short result stays in its original allocation. Only examine the layout once,
        // after enough rows arrive to amortize a set of typed column builders.
        if self.count == Self::DENSE_PREFIX {
            self.compact = Compact::new(codecs).map(Box::new);
        }
        if let Some(compact) = &mut self.compact {
            compact.push(codecs, data)?;
        } else {
            self.push_dense(codecs, data)?;
        }
        self.count = self.count.wrapping_add(1);
        Ok(())
    }
    const DENSE_PREFIX: usize = 256;
    fn push_dense(&mut self, codecs: &[Codec], data: &[u8]) -> Result<(), Failure> {
        const PAGE_CELLS: usize = 64 * 1024 / size_of::<Option<Value>>();
        if self.tail.len() >= PAGE_CELLS {
            self.pages.push(std::mem::take(&mut self.tail));
        }
        let start = self.tail.len();
        if let Err(e) = Layout::append_row(codecs, data, &mut self.tail) {
            self.tail.truncate(start);
            return Err(e);
        }
        Ok(())
    }
    pub(crate) fn finish(mut self, width: usize) -> RowBatch {
        // The common singular result already fits in the tail. Do not allocate a page index for it.
        let active = if self.pages.is_empty() {
            self.tail
        } else {
            self.pages.push(self.tail);
            Vec::new()
        };
        let compact = self.compact.map(|b| {
            Box::new(CompactRows {
                pages: b.finish().into(),
                offset: 0,
                required_nulls: false,
            })
        });
        RowBatch {
            dense_remaining: if compact.is_some() {
                Self::DENSE_PREFIX
            } else {
                self.count
            },
            compact,
            pages: self.pages.into_iter(),
            active,
            offset: 0,
            width,
            count: self.count,
        }
    }
}
/// Own native cells until their Python rows have been constructed on the caller's task.
#[pyclass(module = "gres._lib")]
pub(crate) struct RowBatch {
    dense_remaining: usize,
    compact: Option<Box<CompactRows>>,
    pages: std::vec::IntoIter<Page>,
    active: Page,
    offset: usize,
    width: usize,
    count: usize,
}
struct CompactRows {
    pages: std::collections::VecDeque<TypedPage>,
    offset: usize,
    // Established at the first checked row of a compact page.
    required_nulls: bool,
}
impl CompactRows {
    fn project<'py>(&mut self, py: Python<'py>, plan: &Projection) -> PyResult<Bound<'py, PyAny>> {
        let page = self
            .pages
            .front_mut()
            .expect("count records every compact row");
        let (value, last) = match page {
            TypedPage::Row(row) => (plan.build(py, row), true),
            TypedPage::Columns(len, cols) => {
                let index = self.offset;
                (
                    plan.shape_row::<false, _>(
                        py,
                        cols.iter().enumerate().map(|(i, c)| Cell {
                            plan,
                            index: i,
                            value: (c, index),
                        }),
                    ),
                    index.wrapping_add(1) == *len,
                )
            },
        };
        self.advance(last);
        value
    }
    fn advance(&mut self, last: bool) {
        if last {
            self.pages.pop_front();
            self.offset = 0;
        } else {
            self.offset = self.offset.wrapping_add(1);
        }
    }
}
impl RowBatch {
    fn take_unchecked<'py>(
        &mut self,
        py: Python<'py>,
        plan: &Projection,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.count == 0 {
            return Err(PyStopIteration::new_err(()));
        }
        self.count = self.count.wrapping_sub(1);
        if self.dense_remaining != 0 {
            plan.build(py, self.next_dense())
        } else {
            self.compact
                .as_mut()
                .expect("remaining row belongs to a compact page")
                .project(py, plan)
        }
    }
    fn next_dense(&mut self) -> &mut [Option<Value>] {
        if self.width != 0 && self.offset == self.active.len() {
            self.active = self.pages.next().expect("pages contain complete rows");
            self.offset = 0;
        }
        self.dense_remaining = self.dense_remaining.wrapping_sub(1);
        let start = self.offset;
        self.offset = start.wrapping_add(self.width);
        self.active
            .get_mut(start..self.offset)
            .expect("one complete row")
    }
    fn single_with<'py>(
        &mut self,
        py: Python<'py>,
        required: bool,
        project: impl FnOnce(&mut Self) -> PyResult<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let message = match self.count {
            0 if !required => return Ok(py.None().into_bound(py)),
            0 => "expected exactly one row; received none",
            1 => return project(self),
            _ if required => "expected exactly one row; received at least 2",
            _ => "expected zero or one row; received at least 2",
        };
        Err(PyErr::from_value(
            py.import("gres.errors")?
                .getattr("CardinalityError")?
                .call1((message,))?,
        ))
    }
}
/// Longest stretch of row conversion before the event loop runs other tasks.
const CONVERSION_SLICE: std::time::Duration = std::time::Duration::from_micros(500);
/// Most rows converted between two clock reads within a slice.
const MAX_CLOCK_STRIDE: usize = 256;
#[pymethods]
impl RowBatch {
    const fn __len__(&self) -> usize {
        self.count
    }
    fn take_one<'py>(&mut self, py: Python<'py>, plan: &Projection) -> PyResult<Bound<'py, PyAny>> {
        if let Some(checks) = &plan.checks {
            let checks = checks.get();
            if checks.outputs.is_empty() {
                self.take_checked::<false>(py, plan, checks)
            } else {
                self.take_checked::<true>(py, plan, checks)
            }
        } else {
            self.take_unchecked(py, plan)
        }
    }
    /// Project a one-use native row on the caller without exposing a temporary Python plan.
    fn project_one<'py>(
        &mut self,
        py: Python<'py>,
        description: &Description,
        factory: Option<Py<PyAny>>,
        scalar: bool,
        json: &Bound<'_, PyAny>,
        temporal_exact: bool,
        required: bool,
        checks: Option<Py<RowChecks>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.single_with(py, required, |batch| {
            let plan = Projection::new(
                py,
                description,
                factory,
                scalar,
                None,
                json,
                temporal_exact,
                checks,
            );
            batch.take_one(py, &plan)
        })
    }
    /// Resolve a completed singular fetch before invoking a factory. A SQL NULL row is
    /// still one row; the optional case admits an empty result without calling the factory.
    pub(crate) fn single<'py>(
        &mut self,
        py: Python<'py>,
        plan: &Projection,
        required: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.single_with(py, required, |batch| batch.take_one(py, plan))
    }
    /// Append complete rows only. Return control to asyncio between conversion slices of about
    /// [`CONVERSION_SLICE`]; a user factory may run arbitrary code and must not see a half-initialized
    /// container. The number of rows between clock reads doubles from one, so a slow factory is
    /// observed after its first row while cheap rows rarely read the clock; a slice overruns its
    /// budget by at most the time it had already used.
    fn extend(
        &mut self,
        py: Python<'_>,
        plan: &Projection,
        result: &Bound<'_, PyList>,
    ) -> PyResult<bool> {
        if let Some(checks) = &plan.checks {
            let checks = checks.get();
            return if checks.outputs.is_empty() {
                self.extend_checked::<false>(py, plan, checks, result)
            } else {
                self.extend_checked::<true>(py, plan, checks, result)
            };
        }
        let start = std::time::Instant::now();
        let mut stride = 1_usize;
        while self.count != 0 {
            for _ in 0..stride.min(self.count) {
                result.append(self.take_unchecked(py, plan)?)?;
            }
            if start.elapsed() >= CONVERSION_SLICE {
                break;
            }
            stride = stride.wrapping_mul(2).min(MAX_CLOCK_STRIDE);
        }
        Ok(self.count != 0)
    }
}
enum Shape {
    Tuple(Arc<Signature>),
    Named {
        factory: Option<Py<PyAny>>,
        keys: Vec<Py<PyString>>,
    },
    Scalar {
        signature: Arc<Signature>,
        convert: Option<Py<PyAny>>,
    },
}
/// Column keys, optional spatial conversions, and the selected constructor live for one result set.
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct Projection {
    shape: Shape,
    decoders: Vec<Option<Py<PyAny>>>,
    temporal_exact: bool,
    checks: Option<Py<RowChecks>>,
}
#[pymethods]
impl Projection {
    // Factories and adapters can close over the consumer that owns this plan.
    #[expect(
        clippy::same_name_method,
        reason = "PyO3 requires the GC traversal slot name"
    )]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        match &self.shape {
            Shape::Named { factory, keys } => {
                visit.call(factory)?;
                for key in keys {
                    visit.call(key)?;
                }
            },
            Shape::Scalar { convert, .. } => {
                visit.call(convert)?;
            },
            Shape::Tuple(_) => {},
        }
        for decoder in self.decoders.iter().flatten() {
            visit.call(decoder)?;
        }
        visit.call(&self.checks)
    }
    /// Build directly from the admitted descriptor. Never export names, OIDs or JSON
    /// column indices to Python just to pass those lists back to the native projector.
    #[new]
    #[pyo3(signature=(description, factory, scalar, decoders, json, temporal_exact, checks=None))]
    fn new(
        py: Python<'_>,
        description: &Description,
        factory: Option<Py<PyAny>>,
        scalar: bool,
        decoders: Option<Vec<Option<Py<PyAny>>>>,
        json: &Bound<'_, PyAny>,
        temporal_exact: bool,
        checks: Option<Py<RowChecks>>,
    ) -> Self {
        let layout = &description.layout;
        let shape = if scalar {
            Shape::Scalar {
                signature: Arc::clone(&description.signature),
                convert: factory,
            }
        } else if factory
            .as_ref()
            .is_some_and(|f| f.bind(py).is(py.get_type::<PyTuple>()))
        {
            Shape::Tuple(Arc::clone(&description.signature))
        } else {
            let keys = checks
                .as_ref()
                .and_then(|checks| checks.get().keys.as_ref())
                .map_or_else(
                    || {
                        layout
                            .names
                            .iter()
                            .map(|s| PyString::new(py, s).unbind())
                            .collect()
                    },
                    |keys| keys.iter().map(|key| key.clone_ref(py)).collect(),
                );
            Shape::Named { factory, keys }
        };
        let mut decoders = decoders.unwrap_or_else(|| {
            let mut decoders = Vec::new();
            for (i, &oid) in layout.oids.iter().enumerate() {
                if Codec::from_oid(oid).is_some_and(Codec::json_document) {
                    decoders.resize_with(i, || None);
                    decoders.push(Some(json.clone().unbind()));
                }
            }
            decoders
        });
        decoders.truncate(
            decoders
                .iter()
                .rposition(Option::is_some)
                .map_or(0, |i| i.wrapping_add(1)),
        );
        Self {
            shape,
            decoders,
            temporal_exact,
            checks,
        }
    }
}
/// Cell storage produces the driver's ordinary Python value. Adapter invocation and error
/// attribution are shared regardless of where the wire value was stored.
trait ProjectCell {
    fn text(&self) -> Option<&str>;
    fn direct<'py>(&self, py: Python<'py>, target: Direct) -> Option<PyResult<Bound<'py, PyAny>>>;
    fn project_cell(self, py: Python<'_>, exact: bool) -> PyResult<Option<Bound<'_, PyAny>>>;
}
impl ProjectCell for Option<Value> {
    fn text(&self) -> Option<&str> {
        match self {
            Some(Value::Text(text)) => Some(text),
            _ => None,
        }
    }
    fn direct<'py>(&self, py: Python<'py>, target: Direct) -> Option<PyResult<Bound<'py, PyAny>>> {
        match self {
            Some(Value::Text(s)) => target.text(py, s),
            Some(Value::Bytes(b)) => target.bytes(py, b),
            Some(Value::Decimal(d)) => target.numeric(py, &d.0),
            Some(Value::Int(n)) => target.integer(py, *n),
            Some(Value::UInt(n)) => target.integer(py, i64::try_from(*n).ok()?),
            Some(Value::Bool(b)) => target.boolean(py, *b),
            Some(Value::Float(n)) => target.float(py, *n),
            _ => None,
        }
    }
    fn project_cell(self, py: Python<'_>, exact: bool) -> PyResult<Option<Bound<'_, PyAny>>> {
        self.map(|v| v.project(py, exact)).transpose()
    }
}
impl ProjectCell for (&Finished, usize) {
    fn text(&self) -> Option<&str> {
        let Finished::Text(column) = self.0 else {
            return None;
        };
        (!self.0.is_null(self.1)).then(|| column.value(self.1))
    }
    fn direct<'py>(&self, py: Python<'py>, target: Direct) -> Option<PyResult<Bound<'py, PyAny>>> {
        let (column, row) = *self;
        if column.is_null(row) {
            return None;
        }
        match column {
            Finished::Text(c) => target.text(py, c.value(row)),
            Finished::Int2(c) => target.integer(py, c.value(row).into()),
            Finished::Int4(c) => target.integer(py, c.value(row).into()),
            Finished::Int8(c) => target.integer(py, c.value(row)),
            Finished::U32(c) => target.integer(py, c.value(row).into()),
            Finished::U64(c) => target.integer(py, i64::try_from(c.value(row)).ok()?),
            Finished::Bool(c) => target.boolean(py, c.value(row)),
            Finished::Float4(c) => target.float(py, c.value(row).into()),
            Finished::Float8(c) => target.float(py, c.value(row)),
            Finished::Bytes(c) => target.bytes(py, c.value(row)),
        }
    }
    fn project_cell(self, py: Python<'_>, _exact: bool) -> PyResult<Option<Bound<'_, PyAny>>> {
        self.0.value(py, self.1)
    }
}
struct Cell<'a, V> {
    plan: &'a Projection,
    index: usize,
    value: V,
}
impl<'py, V: ProjectCell> IntoPyObject<'py> for Cell<'_, V> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let decoder = self.decoder();
        self.plan
            .column_result(py, self.index, self.decode(py, decoder))
    }
}
impl<'a, V: ProjectCell> Cell<'a, V> {
    fn decoder(&self) -> Option<&'a Py<PyAny>> {
        self.plan.decoders.get(self.index).and_then(Option::as_ref)
    }

    fn decode<'py>(
        self,
        py: Python<'py>,
        decoder: Option<&Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if let Some(f) = decoder
            && let Some(text) = self.value.text()
            && let Ok(json) = f.bind(py).cast_exact::<JsonDecoder>()
        {
            return json.get().parse(py, text);
        }
        let Some(value) = self.value.project_cell(py, self.plan.temporal_exact)? else {
            return Ok(py.None().into_bound(py));
        };
        match decoder {
            Some(f) => f.bind(py).call1((value,)),
            None => Ok(value),
        }
    }
}
impl Projection {
    /// Preserve the exception raised by a converter; label driver decoding errors at the cell boundary.
    fn column_result<T>(&self, py: Python<'_>, index: usize, result: PyResult<T>) -> PyResult<T> {
        match result {
            Err(err)
                if err
                    .value(py)
                    .is_instance(&py.import("gres.errors")?.getattr("DecodingError")?)? =>
            {
                let exception = err.value(py);
                exception.setattr("_phase", "decode")?;
                exception.setattr("_column_index", index)?;
                match &self.shape {
                    Shape::Named { keys, .. } => {
                        if let Some(key) = keys.get(index) {
                            exception.setattr("_column_name", key.bind(py))?;
                        }
                    },
                    // Positional rows only need SQL names on this error path.
                    Shape::Tuple(signature) | Shape::Scalar { signature, .. } => {
                        if let Some(name) = signature.layout.names.get(index) {
                            exception.setattr("_column_name", name.as_str())?;
                        }
                    },
                }
                Err(err)
            },
            other => other,
        }
    }
    fn build<'py>(
        &self,
        py: Python<'py>,
        row: &mut [Option<Value>],
    ) -> PyResult<Bound<'py, PyAny>> {
        let cells = row
            .iter_mut()
            .map(Option::take)
            .enumerate()
            .map(|(index, value)| Cell {
                plan: self,
                index,
                value,
            });
        self.shape_row::<false, _>(py, cells)
    }
    fn shape_row<'py, const CONVERT: bool, T>(
        &self,
        py: Python<'py>,
        mut cells: impl ExactSizeIterator<Item = T>,
    ) -> PyResult<Bound<'py, PyAny>>
    where
        T: IntoPyObject<'py, Target = PyAny, Output = Bound<'py, PyAny>, Error = PyErr>,
    {
        match &self.shape {
            Shape::Tuple(_) if CONVERT || !self.decoders.is_empty() => {
                // Run adapters before allocating the tuple, not while its item slots are being initialized.
                let values = cells
                    .map(|v| v.into_pyobject(py))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyTuple::new(py, values)?.into_any())
            },
            Shape::Tuple(_) => Ok(PyTuple::new(py, cells)?.into_any()),
            Shape::Named { factory, keys } => {
                if keys.len() != cells.len() {
                    return Err(PyValueError::new_err("column names do not match row width"));
                }
                let dict = PyDict::new(py);
                for (key, cell) in keys.iter().zip(cells) {
                    let value = cell.into_pyobject(py)?;
                    dict.set_item(key.bind(py), value)?;
                }
                if let Some(f) = factory {
                    f.bind(py).call((), Some(&dict))
                } else {
                    Ok(dict.into_any())
                }
            },
            Shape::Scalar { convert, .. } => {
                let cell = cells
                    .next()
                    .ok_or_else(|| PyValueError::new_err("empty scalar row"))?
                    .into_pyobject(py)?;
                if let Some(f) = convert {
                    self.column_result(py, 0, f.bind(py).call1((cell,)))
                } else {
                    Ok(cell)
                }
            },
        }
    }
}

/// A row with dynamic outputs passes a rule only to the cells that need one.
struct CheckedCell<'a, V>(Cell<'a, V>, Option<&'a checks::Column>);

impl<'py, V: ProjectCell> IntoPyObject<'py> for CheckedCell<'_, V> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let Self(cell, check) = self;
        let Some(check) = check else {
            return cell.into_pyobject(py);
        };
        let (plan, index) = (cell.plan, cell.index);
        let decoder = cell.decoder();
        if decoder.is_none()
            && let Some(target) = check.direct()
            && let Some(result) = cell.value.direct(py, target)
        {
            return plan.column_result(py, index, result);
        }
        let result = cell
            .decode(py, decoder)
            .and_then(|value| check.apply(value));
        plan.column_result(py, index, result)
    }
}

impl RowBatch {
    fn take_checked<'py, const OUTPUT: bool>(
        &mut self,
        py: Python<'py>,
        plan: &Projection,
        checks: &RowChecks,
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.count == 0 {
            return Err(PyStopIteration::new_err(()));
        }
        self.count = self.count.wrapping_sub(1);
        if self.dense_remaining != 0 {
            return plan.build_checked::<OUTPUT>(py, self.next_dense(), checks);
        }
        let compact = self
            .compact
            .as_mut()
            .expect("remaining row belongs to a compact page");
        let (value, last) = match compact
            .pages
            .front_mut()
            .expect("count records every compact row")
        {
            TypedPage::Row(row) => (plan.build_checked::<OUTPUT>(py, row, checks), true),
            TypedPage::Columns(len, columns) => {
                let offset = compact.offset;
                if offset == 0 {
                    compact.required_nulls = checks
                        .required
                        .iter()
                        .any(|(i, _)| columns.get(*i).is_some_and(Finished::has_nulls));
                }
                let value = if compact.required_nulls {
                    plan.require_values(py, checks, |i| {
                        columns.get(i).is_some_and(|c| c.is_null(offset))
                    })
                } else {
                    Ok(())
                };
                (
                    value.and_then(|()| {
                        plan.build_compact_checked::<OUTPUT>(py, columns, offset, checks)
                    }),
                    offset.wrapping_add(1) == *len,
                )
            },
        };
        compact.advance(last);
        value
    }

    fn extend_checked<const OUTPUT: bool>(
        &mut self,
        py: Python<'_>,
        plan: &Projection,
        checks: &RowChecks,
        result: &Bound<'_, PyList>,
    ) -> PyResult<bool> {
        let start = std::time::Instant::now();
        let mut stride = 1_usize;
        while self.count != 0 {
            for _ in 0..stride.min(self.count) {
                result.append(self.take_checked::<OUTPUT>(py, plan, checks)?)?;
            }
            if start.elapsed() >= CONVERSION_SLICE {
                break;
            }
            stride = stride.wrapping_mul(2).min(MAX_CLOCK_STRIDE);
        }
        Ok(self.count != 0)
    }
}

impl Projection {
    fn require_values(
        &self,
        py: Python<'_>,
        checks: &RowChecks,
        is_null: impl Fn(usize) -> bool,
    ) -> PyResult<()> {
        if let Some((index, label)) = checks.required.iter().find(|(index, _)| is_null(*index)) {
            return self.column_result(py, *index, Err(checks::null_field(py, label)));
        }
        Ok(())
    }

    fn build_checked<'py, const OUTPUT: bool>(
        &self,
        py: Python<'py>,
        row: &mut [Option<Value>],
        checks: &RowChecks,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.require_values(py, checks, |i| row.get(i).is_some_and(Option::is_none))?;
        if !OUTPUT {
            return self.build(py, row);
        }
        self.shape_row::<OUTPUT, _>(
            py,
            row.iter_mut()
                .zip(&checks.outputs)
                .enumerate()
                .map(|(index, (value, check))| {
                    CheckedCell(
                        Cell {
                            plan: self,
                            index,
                            value: value.take(),
                        },
                        check.as_ref(),
                    )
                }),
        )
    }

    fn build_compact_checked<'py, const OUTPUT: bool>(
        &self,
        py: Python<'py>,
        columns: &[Finished],
        row: usize,
        checks: &RowChecks,
    ) -> PyResult<Bound<'py, PyAny>> {
        if OUTPUT {
            self.shape_row::<OUTPUT, _>(
                py,
                columns
                    .iter()
                    .zip(&checks.outputs)
                    .enumerate()
                    .map(|(index, (column, check))| {
                        CheckedCell(
                            Cell {
                                plan: self,
                                index,
                                value: (column, row),
                            },
                            check.as_ref(),
                        )
                    }),
            )
        } else {
            self.shape_row::<OUTPUT, _>(
                py,
                columns.iter().enumerate().map(|(index, column)| Cell {
                    plan: self,
                    index,
                    value: (column, row),
                }),
            )
        }
    }
}
