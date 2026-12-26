//! Bounded extended-query groups for materialized, callback-free repeated writes.
use bytes::BytesMut;
use postgres_protocol::message::frontend as fe;
use pyo3::class::gc::{PyTraverseError, PyVisit};
use pyo3::exceptions::PyBaseException;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};
use tokio::io::AsyncWriteExt as _;

use crate::bindings::BatchSlots;
use crate::failure::Failure;

fn label_packing_error(error: &PyErr, py: Python<'_>, index: usize) -> PyResult<()> {
    if error
        .value(py)
        .is_instance(&py.import("gres.errors")?.getattr("Error")?)?
    {
        error.value(py).setattr("_batch_index", index)?;
    }
    Ok(())
}
use crate::query::Description;
use crate::wire::Wire;

/// Send a group of few, large commands once it reaches this size, rather than building
/// a longer TLS write burst. A target, not a limit: one row is indivisible.
const PAYLOAD_BYTES: usize = 64 * 1024;
/// From this many commands a group is dense: its short statements would otherwise each
/// wait on another round trip, so it may grow to `GROUP_BYTES`.
const DENSE_COMMANDS: usize = 256;
const GROUP_BYTES: usize = 4 * PAYLOAD_BYTES;
/// A single value at least this large ends the row count stride for the encoding-time check.
const TURN_BYTES: usize = 16 * 1024;
pub(crate) struct Group {
    bytes: BytesMut,
    count: usize,
}
#[pyclass(module = "gres._lib")]
pub(crate) struct PackedGroup {
    contents: Option<PackedContents>,
}
pub(crate) struct PackedContents {
    pub(crate) group: Group,
    // Raise this only after PostgreSQL has acknowledged all preceding valid inputs.
    pub(crate) pending: Option<Py<PyBaseException>>,
}
impl PackedGroup {
    pub(crate) const fn take(&mut self) -> Option<PackedContents> {
        self.contents.take()
    }
}
#[pymethods]
impl PackedGroup {
    #[expect(clippy::same_name_method, reason = "PyO3 garbage collector slot")]
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some(contents) = &self.contents {
            visit.call(&contents.pending)?;
        }
        Ok(())
    }
    fn __clear__(slf: &Bound<'_, Self>) -> PyResult<()> {
        let contents = slf.try_borrow_mut()?.take();
        drop(contents);
        Ok(())
    }
}
/// Pack ordinary materialized values on the caller task. Yield between small CPU slices,
/// but do not send any bytes until the whole group is ready. A row outside native admission returns
/// to the normal descriptor-directed path after all preceding executions are acknowledged.
#[pyfunction]
#[pyo3(signature=(description,slots,sets,start,max_value_bytes,first=None))]
pub(crate) async fn pack_group(
    description: Py<Description>,
    slots: Py<BatchSlots>,
    sets: Py<PyAny>,
    start: usize,
    max_value_bytes: Option<u32>,
    mut first: Option<Vec<Py<PyAny>>>,
) -> PyResult<Option<PackedGroup>> {
    let width = slots.get().positional_width();
    let mut group = Group {
        bytes: BytesMut::new(),
        count: 0,
    };
    let pending = loop {
        let progress = Python::attach(|py| {
            group.pack_turn(
                description.bind(py),
                slots.get(),
                sets.bind(py),
                start,
                max_value_bytes,
                first.take(),
                width,
            )
        })?;
        match progress {
            Turn::Done(error) => break error,
            Turn::Yield => tokio::task::yield_now().await,
        }
    };
    if group.count == 0 {
        return pending.map_or(Ok(None), Err);
    }
    fe::sync(&mut group.bytes);
    Ok(Some(PackedGroup {
        contents: Some(PackedContents {
            group,
            // Store the exception itself so traversal can report it without touching Python.
            pending: pending.map(|err| Python::attach(|py| err.into_value(py))),
        }),
    }))
}
/// Synchronous equivalent of [`pack_group`]: packs materialized values directly on the calling
/// thread, checking Python signals at CPU-slice boundaries without constructing a coroutine.
#[pyfunction]
#[pyo3(signature=(description,slots,sets,start,max_value_bytes,first=None))]
pub(crate) fn pack_group_sync(
    py: Python<'_>,
    description: &Bound<'_, Description>,
    slots: &BatchSlots,
    sets: &Bound<'_, PyAny>,
    start: usize,
    max_value_bytes: Option<u32>,
    mut first: Option<Vec<Py<PyAny>>>,
) -> PyResult<Option<PackedGroup>> {
    let width = slots.positional_width();
    let mut group = Group {
        bytes: BytesMut::new(),
        count: 0,
    };
    let pending = loop {
        match group.pack_turn(
            description,
            slots,
            sets,
            start,
            max_value_bytes,
            first.take(),
            width,
        )? {
            Turn::Done(error) => break error,
            Turn::Yield => py.check_signals()?,
        }
    };
    if group.count == 0 {
        return pending.map_or(Ok(None), Err);
    }
    fe::sync(&mut group.bytes);
    Ok(Some(PackedGroup {
        contents: Some(PackedContents {
            group,
            pending: pending.map(|err| err.into_value(py)),
        }),
    }))
}
enum Turn {
    Done(Option<PyErr>),
    Yield,
}
impl Group {
    fn pack_turn(
        &mut self,
        description: &Bound<'_, Description>,
        slots: &BatchSlots,
        sets: &Bound<'_, PyAny>,
        start: usize,
        max_value_bytes: Option<u32>,
        mut first: Option<Vec<Py<PyAny>>>,
        width: Option<usize>,
    ) -> PyResult<Turn> {
        let py = sets.py();
        let bytes = &mut self.bytes;
        let began = std::time::Instant::now();
        let mut pending = None;
        let desc = description.get();
        let mut params = Vec::with_capacity(desc.params.len());
        // Keep the first row's binding even if its provider changed the sequence during Describe.
        let mut rest = start
            .wrapping_add(self.count)
            .wrapping_add(usize::from(first.is_some()))..sets.len()?;
        loop {
            let mut extract = |values: Vec<Py<PyAny>>| {
                Ok(desc
                    .extract_group_params(values.iter().map(|v| v.bind_borrowed(py)), &mut params))
            };
            let extracted = if let Some(values) = first.take() {
                extract(values)
            } else {
                let Some(index) = rest.next() else { break };
                let row = sets.get_item(index)?;
                if let Some(n) = width
                    && let Ok(tuple) = row.cast_exact::<PyTuple>()
                    && tuple.len() == n
                {
                    Ok(desc.extract_group_params(tuple.iter_borrowed(), &mut params))
                } else {
                    if !(row.is_exact_instance_of::<PyTuple>()
                        || row.is_exact_instance_of::<PyList>()
                        || row.cast_exact::<PyDict>().is_ok_and(|d| {
                            d.iter().all(|(k, _)| k.is_exact_instance_of::<PyString>())
                        }))
                    {
                        break;
                    }
                    slots.bind(&row).and_then(extract)
                }
            };
            let start = bytes.len();
            match extracted.and_then(|eligible| {
                if eligible {
                    desc.bind_group_row(&params, bytes, max_value_bytes)?;
                }
                Ok(eligible)
            }) {
                Ok(true) => {},
                Ok(false) => break,
                Err(error) => {
                    bytes.truncate(start);
                    label_packing_error(&error, py, self.count)?;
                    pending = Some(error);
                    break;
                },
            }
            fe::execute("", 0, bytes)?;
            self.count = self.count.wrapping_add(1);
            if rest.is_empty()
                || bytes.len() >= GROUP_BYTES
                || (bytes.len() >= PAYLOAD_BYTES && self.count < DENSE_COMMANDS)
            {
                break;
            }
            if (self.count.is_multiple_of(16) || bytes.len().wrapping_sub(start) >= TURN_BYTES)
                && began.elapsed() >= std::time::Duration::from_micros(125)
            {
                return Ok(Turn::Yield);
            }
        }
        Ok(Turn::Done(pending))
    }
}

/// PostgreSQL CommandComplete tags only carry affected-row counts for these commands.
#[pyfunction]
pub(crate) fn row_count(tag: &str) -> Option<u64> {
    let (verb, rest) = tag.split_once(' ')?;
    if !matches!(
        verb,
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "SELECT" | "MOVE" | "FETCH" | "COPY"
    ) {
        return None;
    }
    rest.rsplit(' ').next()?.parse().ok()
}
impl Group {
    pub(crate) async fn run(self, wire: &mut Wire) -> Result<(usize, u128), Failure> {
        let Self { bytes, count } = self;
        wire.admit_target()?;
        let (mut reader, mut writer) = wire.duplex();
        // The send future owns the group, so completed writes do not retain its bytes
        // while the read future drains responses.
        let send = async move {
            writer.write_all(&bytes).await?;
            writer.flush().await?;
            Ok(())
        };
        let receive = async {
            let mut completed = 0_usize;
            let mut bound = false;
            let mut total = 0_u128;
            let mut error = None;
            loop {
                let (tag, len) = reader.header().await?;
                match tag {
                    b'2' if len == 0 && !bound && error.is_none() => bound = true,
                    b'N' => reader.notice(len).await?,
                    b'A' => reader.drain_into(len, &mut [0; 1024]).await?,
                    b'C' if bound && error.is_none() => {
                        bound = false;
                        let tag = reader.command_tag(len).await?;
                        if completed >= count {
                            return Err(Failure::Protocol("too many DML completions"));
                        }
                        // At most usize::MAX terms of at most u64::MAX each.
                        total =
                            total
                                .wrapping_add(u128::from(row_count(&tag).ok_or(
                                    Failure::Protocol("expected repeated DML completion"),
                                )?));
                        completed = completed.wrapping_add(1);
                    },
                    b'E' => {
                        error = Some(
                            Failure::server(&reader.payload(len).await?)?.at_batch_index(completed),
                        );
                    },
                    b'Z' if len == 1 => {
                        let status = reader.read_status(len).await?;
                        if let Some(err) = error {
                            return Err(err);
                        }
                        if bound || completed != count || status != b'T' {
                            return Err(Failure::Protocol("incomplete DML group"));
                        }
                        return Ok(total);
                    },
                    _ => return Err(Failure::Protocol("unexpected repeated DML response")),
                }
            }
        };
        let ((), n) = tokio::try_join!(send, receive)?;
        Ok((count, n))
    }
}
