//! Admit statement signatures and encode Bind/Execute against the selected physical backend.
use std::borrow::Cow;
use std::sync::Arc;

use bytes::BytesMut;
use postgres_protocol::IsNull;
use postgres_protocol::message::frontend as fe;
use pyo3::prelude::*;

use crate::failure::Failure;
use crate::rows::{Codec, Fields, Layout, Value};
use crate::transport::bounded::CALLER_BYTES;
use crate::wire::Wire;

/// Signature identities; never reused, so a retired signature cannot alias a new one.
static SIGNATURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Values were converted, and rows planned, for a description the backend no longer holds.
pub(crate) const DESCRIPTION_CHANGED: &str = "statement description changed before execution";

mod description;
pub(crate) mod fetch;

use description::ResultShape;
pub(crate) use description::{Description, RowSignature, Signature, WirePlan};

/// Parameter types bound in text format alongside `numeric`.
const INT2VECTOR: u32 = 22;
const OIDVECTOR: u32 = 30;
const TSVECTOR: u32 = 3614;
const TSQUERY: u32 = 3615;

pub(crate) struct Query {
    pub(crate) description: pyo3::Py<Description>,
    pub(crate) plan: Option<pyo3::Py<WirePlan>>,
    /// A prepared projection admitted independently of this call's parameter formats.
    pub(crate) result_plan: Option<Py<WirePlan>>,
    pub(crate) params: Vec<Option<Value<pyo3::pybacked::PyBackedBytes>>>,
}
/// Bound the work admitted to the opt-in caller poll before it builds a packet.
/// This is a conservative scheduling estimate, not a wire size or an input limit.
fn caller_bind_fits(
    sql_bytes: usize,
    columns: usize,
    params: &[Option<Value<pyo3::pybacked::PyBackedBytes>>],
) -> bool {
    // Charge for result format and codec work, including custom plans with wide results.
    let remaining = CALLER_BYTES
        .saturating_sub(sql_bytes)
        .saturating_sub(columns.saturating_mul(8));
    // Include per-field framing and a fixed allowance for Parse/Bind headers.
    let Some(remaining) = remaining.checked_sub(128) else {
        return false;
    };
    params
        .iter()
        .try_fold(remaining, |left, value| {
            let left = left.checked_sub(8)?;
            let payload = match value {
                None => 0,
                Some(Value::Bytes(b)) => b.len(),
                Some(Value::Text(s)) => s.len(),
                Some(Value::Decimal(n)) => n.0.len(),
                Some(Value::Bits(b)) => b.bytes_ref().len().saturating_add(4),
                Some(Value::Geometry(g)) => g.wire_len(),
                Some(Value::Vector(v)) => v.text_bound(),
                Some(Value::Dense(v)) => v.wire_len(),
                Some(Value::Sparse(v)) => v.wire_len(),
                Some(Value::Hstore(h)) => return h.remaining_after(left),
                // A few shortest-round-trip float strings, not a geometry collection.
                Some(Value::BoundingBox(b)) => {
                    16_usize.wrapping_add(32_usize.wrapping_mul(b.values().len()))
                },
                Some(
                    Value::Bool(_)
                    | Value::Int(_)
                    | Value::UInt(_)
                    | Value::Float(_)
                    | Value::Uuid(_)
                    | Value::Tid(_)
                    | Value::Date(_)
                    | Value::Interval(_)
                    | Value::Time(_)
                    | Value::Network(_)
                    | Value::Timestamp(_),
                ) => 20,
            };
            left.checked_sub(payload)
        })
        .is_some()
}

#[derive(Clone, Copy)]
enum ResultCodecs<'a> {
    Discard,
    Rows(Option<&'a WirePlan>),
}

/// How much of a completed execution to keep. A singular read needs two rows
/// to distinguish a cardinality error from success; it still drains to ReadyForQuery.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Retention {
    Discard,
    Singular,
    All,
}
impl Retention {
    pub(crate) const fn fetch(singular: bool) -> Self {
        if singular { Self::Singular } else { Self::All }
    }
    const fn limit(self) -> usize {
        match self {
            Self::Discard => 0,
            Self::Singular => 2,
            Self::All => usize::MAX,
        }
    }
}
pub(crate) type Rows = (String, crate::projection::RowBatch);
/// Row methods require a layout, command execution discards it, and COPY excludes row results before dispatch.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ResultMode {
    Rows {
        named: bool,
    },
    /// Retain a row description if present; command completion alone is also a valid result.
    RowsOrCommand {
        named: bool,
    },
    Discard,
    Copy,
}
/// A checkpoint releases an idle backend. A dependent exchange retains it through Bind.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Boundary {
    Checkpoint,
    Dependent,
}

impl Boundary {
    /// Synchronize only if a description was flushed without its terminating Sync.
    pub(crate) async fn release(self, wire: &mut Wire) -> Result<(), Failure> {
        if self == Self::Dependent {
            end_description(wire).await?;
        }
        Ok(())
    }
}

/// How to recover a validated target when the caller returns with its parameters.
pub(crate) enum Target {
    Attached,
    Cached(crate::statements::Cached),
    Released(String),
    /// A discard-only command with stable built-in input OIDs; never a server statement name.
    Inferred(String, u64),
    Tracked(Arc<str>),
    /// Fixed signature on this physical session; explicit handles may also require literal checks.
    Prepared(Arc<str>, Option<Py<crate::literal::LiteralChecks>>),
    Literal(String, Py<crate::literal::LiteralChecks>),
}
impl Target {
    fn bind_name(&self) -> &str {
        match self {
            Self::Tracked(n) | Self::Prepared(n, _) => n,
            Self::Cached(c) => c.name(),
            Self::Attached | Self::Released(_) | Self::Inferred(..) | Self::Literal(..) => "",
        }
    }
}
/// One protocol statement identity. Registration reports ParseComplete even on later shape failure.
pub(crate) enum Statement<'a> {
    Unnamed(&'a str),
    Named(&'a str),
    Register {
        sql: &'a str,
        name: &'a str,
        registered: &'a mut bool,
        evict: Option<&'a str>,
    },
}

pub(crate) async fn describe_released(
    wire: &mut Wire,
    sql: String,
    mode: ResultMode,
    boundary: Boundary,
) -> Result<Description, Failure> {
    let mut desc = describe(wire, Statement::Unnamed(&sql), mode, boundary).await?;
    desc.target = Target::Released(sql);
    Ok(desc)
}
pub(crate) async fn describe(
    wire: &mut Wire,
    mut statement: Statement<'_>,
    mode: ResultMode,
    boundary: Boundary,
) -> Result<Description, Failure> {
    let mut buf = BytesMut::new();
    let (name, sql, mut closing) = match &statement {
        Statement::Unnamed(sql) => ("", Some(*sql), false),
        Statement::Named(name) => (*name, None, false),
        Statement::Register {
            sql, name, evict, ..
        } => {
            if let Some(old) = evict {
                // Close of an absent name succeeds too. Wait for its acknowledgement
                // in this flight, before admitting any result from the replacement.
                fe::close(b'S', old, &mut buf)?;
            }
            (*name, Some(*sql), evict.is_some())
        },
    };
    if let Some(sql) = sql {
        fe::parse(name, sql, [], &mut buf)?;
    }
    fe::describe(b'S', name, &mut buf)?;
    match boundary {
        Boundary::Checkpoint => fe::sync(&mut buf),
        Boundary::Dependent => fe::flush(&mut buf),
    }
    wire.send(&buf).await?;
    drop(buf);
    let mut params = None;
    let mut layout = None;
    let mut error = None;
    loop {
        let (tag, len) = wire.header().await?;
        if tag == b'N' {
            wire.notice(len).await?;
            continue;
        }
        let body = wire.payload(len).await?;
        if closing && tag != b'A' {
            if tag != b'3' || !body.is_empty() {
                return Err(Failure::Protocol("could not release prepared statement"));
            }
            closing = false;
            continue;
        }
        match tag {
            b'1' if body.is_empty() => {
                if let Statement::Register { registered, .. } = &mut statement {
                    **registered = true;
                }
            },
            b't' => {
                let mut f = Fields(&body);
                let n = f.count()?;
                let mut oids = Vec::with_capacity(n);
                for _ in 0..n {
                    oids.push(f.oid()?);
                }
                f.finish()?;
                if matches!(mode, ResultMode::Copy) && !oids.is_empty() {
                    error = Some(Failure::Shape("COPY cannot bind server parameters"));
                }
                params = Some(oids);
            },
            b'T' => match mode {
                ResultMode::Rows { named } | ResultMode::RowsOrCommand { named } => {
                    match Layout::parse(&body, named) {
                        Ok(l) => layout = Some(l),
                        Err(e) => error = Some(e),
                    }
                },
                ResultMode::Copy => {
                    error = Some(Failure::Shape(
                        "COPY does not accept a row-returning statement",
                    ));
                },
                ResultMode::Discard => layout = Some(Layout::default()),
            },
            b'n' if body.is_empty() => {
                if matches!(mode, ResultMode::Rows { .. }) {
                    error = Some(Failure::Shape("statement has no result columns"));
                }
            },
            b'E' => error = Some(Failure::server(&body)?),
            b'A' => {},
            b'Z' if boundary == Boundary::Checkpoint => {
                wire.ready(&body)?;
                break;
            },
            _ => return Err(Failure::Protocol("unexpected statement description")),
        }
        if boundary == Boundary::Dependent && matches!(tag, b'T' | b'n' | b'E') {
            if error.is_some() {
                end_description(wire).await?;
            }
            break;
        }
    }
    if let Some(e) = error {
        return Err(e);
    }
    let oids = params.ok_or(Failure::Protocol("missing parameter descriptor"))?;
    let shape = match mode {
        ResultMode::Rows { .. } if layout.is_none() => {
            return Err(Failure::Protocol("missing result descriptor"));
        },
        ResultMode::Rows { .. } => ResultShape::Rows,
        ResultMode::RowsOrCommand { .. } => {
            if layout.is_some() {
                ResultShape::Rows
            } else {
                ResultShape::Command
            }
        },
        ResultMode::Discard if layout.is_some() => ResultShape::Discard,
        ResultMode::Discard | ResultMode::Copy => ResultShape::Command,
    };
    let layout = layout.unwrap_or_default();
    let outputs = layout
        .oids
        .iter()
        .map(|&id| Codec::from_oid(id).ok_or(id))
        .collect();
    let binary_results = layout.oids.iter().copied().all(binary_result);
    Ok(Description {
        origins: None,
        signature: Arc::new(Signature {
            id: SIGNATURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            params: oids,
            layout,
            shape,
            outputs,
            binary_results,
        }),
        target: Target::Attached,
    })
}

/// Release a rejected dependent description without submitting the target.
pub(crate) async fn end_description(wire: &mut Wire) -> Result<(), Failure> {
    let mut sync = BytesMut::new();
    fe::sync(&mut sync);
    wire.send(&sync).await?;
    loop {
        let (tag, len) = wire.header().await?;
        match tag {
            b'Z' => {
                return wire.read_status(len).await.map(drop);
            },
            b'N' => wire.notice(len).await?,
            b'A' => wire.skip(len).await?,
            _ => {
                return Err(Failure::Protocol(
                    "unexpected description synchronization frame",
                ));
            },
        }
    }
}

impl Query {
    pub(crate) fn caller_eligible(&self) -> bool {
        let desc = self.description.get();
        let sql_bytes = match &desc.target {
            Target::Cached(hit) => hit.sql().len(),
            Target::Released(sql) | Target::Inferred(sql, _) | Target::Literal(sql, _) => sql.len(),
            Target::Attached | Target::Tracked(_) | Target::Prepared(..) => 0,
        };
        caller_bind_fits(sql_bytes, desc.layout.oids.len(), &self.params)
    }

    /// Retain the result layout for a live portal without keeping bound parameters alive.
    pub(crate) fn into_description(self) -> Py<Description> {
        self.description
    }
    pub(crate) fn extract(
        description: Py<Description>,
        params: Vec<Py<PyAny>>,
        plan: Option<Py<WirePlan>>,
    ) -> PyResult<Self> {
        let mut extracted = Vec::with_capacity(params.len());
        Python::attach(|py| {
            description.get().extract_params(
                params.into_iter().map(|v| v.into_bound(py)),
                plan.as_ref().map(Py::get),
                &mut extracted,
            )
        })?;
        Ok(Self {
            description,
            plan,
            result_plan: None,
            params: extracted,
        })
    }

    /// Encode against the admitted descriptor first, then confirm the actual execution backend
    /// still describes the same parameters and result. Never retry a submitted Bind/Execute.
    pub(crate) async fn prepare_bind(
        &self,
        wire: &mut Wire,
        discard: bool,
    ) -> Result<(BytesMut, Cow<'_, [Codec]>), Failure> {
        let mut buf = BytesMut::new();
        let admitted = self.description.get();
        if self.plan.as_ref().is_some_and(|p| p.get().array_nulls) {
            crate::array::require_array_nulls(
                wire,
                matches!(
                    admitted.target,
                    Target::Attached | Target::Prepared(..) | Target::Cached(_)
                ),
            )
            .await?;
        }
        // No further request can evict this name while the worker owns the wire. A changed
        // entry requires a fresh Parse/Describe, never another call to a Python encoder.
        let stale = matches!(&admitted.target, Target::Cached(hit) if !hit.current(wire, self.plan.is_some())?);
        if let Target::Inferred(sql, generation) = &admitted.target {
            if *generation != wire.statement_generation() {
                return Err(Failure::Shape(DESCRIPTION_CHANGED));
            }
            if self.plan.is_none() {
                fe::parse("", sql, admitted.params.iter().copied(), &mut buf)?;
            }
        }
        let codecs = admitted.encode_bind(
            if stale {
                ""
            } else {
                admitted.target.bind_name()
            },
            &self.params,
            self.plan.as_ref().map(Py::get),
            &mut buf,
            wire.max_value_bytes,
            if discard {
                ResultCodecs::Discard
            } else {
                ResultCodecs::Rows(
                    self.result_plan
                        .as_ref()
                        .or(self.plan.as_ref())
                        .map(Py::get),
                )
            },
        )?;
        let statement = match &admitted.target {
            Target::Cached(hit) => stale.then(|| Statement::Unnamed(hit.sql())),
            Target::Attached => None,
            Target::Released(sql) => Some(Statement::Unnamed(sql)),
            Target::Inferred(sql, _) => self.plan.is_some().then_some(Statement::Unnamed(sql)),
            Target::Tracked(name) => Some(Statement::Named(name)),
            Target::Prepared(_, checks) => {
                if let Some(checks) = checks {
                    checks.get().confirm(wire).await?;
                }
                None
            },
            Target::Literal(sql, types) => {
                types.get().confirm(wire).await?;
                Some(Statement::Unnamed(sql))
            },
        };
        if let Some(statement) = statement {
            let mode = match admitted.shape {
                ResultShape::Rows => ResultMode::Rows { named: false },
                ResultShape::Command => ResultMode::RowsOrCommand { named: false },
                ResultShape::Discard => ResultMode::Discard,
            };
            let current = describe(wire, statement, mode, Boundary::Dependent).await?;
            if !admitted.signature.matches(&current.signature) {
                end_description(wire).await?;
                return Err(Failure::Shape(DESCRIPTION_CHANGED));
            }
        }
        Ok((buf, codecs))
    }
    pub(crate) async fn run(
        self,
        wire: &mut Wire,
        sent: &mut bool,
        retain: Retention,
    ) -> Result<Rows, Failure> {
        let (buf, codecs) = self
            .prepare_bind(wire, matches!(retain, Retention::Discard))
            .await?;
        self.description
            .get()
            .execute_bound(wire, sent, buf, &codecs, retain)
            .await
    }
}
const fn binary_result(oid: u32) -> bool {
    !matches!(oid, crate::numeric::OID | TSVECTOR | TSQUERY)
}
impl Description {
    /// Extract one row against its server signature. A materialized batch reuses its scratch
    /// between rows; an individual query owns its extracted values until dispatch.
    pub(crate) fn extract_params<'py>(
        &self,
        values: impl ExactSizeIterator<Item = Bound<'py, PyAny>>,
        plan: Option<&WirePlan>,
        out: &mut Vec<Option<Value<pyo3::pybacked::PyBackedBytes>>>,
    ) -> PyResult<()> {
        if self.params.len() != values.len() {
            return Err(
                Failure::Encoding("parameter count does not match SQL").python(false, false)
            );
        }
        out.clear();
        for (index, (value, &oid)) in values.zip(&self.params).enumerate() {
            if value.is_none() {
                out.push(None);
                continue;
            }
            let codec = match plan {
                Some(p) if p.raw_inputs.contains_key(&index) => None,
                Some(p) => p.codec(oid),
                None => Codec::from_oid(oid),
            };
            let v = Value::extract(&value, codec).map_err(|err| -> PyErr {
                let py = value.py();
                let label = || -> PyResult<()> {
                    let error = err.value(py);
                    if error.is_instance(&py.import("gres.errors")?.getattr("EncodingError")?)? {
                        self.label_parameter(index, error)?;
                        error.setattr("_phase", "encode")?;
                        error.setattr("_python_type", value.get_type())?;
                    }
                    Ok(())
                };
                label().err().unwrap_or(err)
            })?;
            out.push(Some(v));
        }
        Ok(())
    }
    /// Try the built-in path without running user conversions. A rejected row goes
    /// back through ordinary admission, which discovers carriers across the whole row
    /// before extracting values (and so owns same-row failure precedence).
    pub(crate) fn extract_group_params<'a, 'py>(
        &self,
        values: impl ExactSizeIterator<Item = Borrowed<'a, 'py, PyAny>>,
        out: &mut Vec<Option<Value<pyo3::pybacked::PyBackedBytes>>>,
    ) -> bool {
        if self.params.len() != values.len() {
            return false;
        }
        out.clear();
        for (value, &oid) in values.zip(&self.params) {
            if value.is_none() {
                out.push(None);
            } else if let Ok(Some(value)) = Value::extract_group(
                &value,
                Codec::from_oid(oid).expect("group admits built-in OIDs"),
            ) {
                out.push(Some(value));
            } else {
                return false;
            }
        }
        true
    }
    pub(crate) fn bind_group_row(
        &self,
        params: &[Option<Value<pyo3::pybacked::PyBackedBytes>>],
        buf: &mut BytesMut,
        max_value_bytes: Option<u32>,
    ) -> PyResult<()> {
        self.encode_bind(
            self.target.bind_name(),
            params,
            None,
            buf,
            max_value_bytes,
            ResultCodecs::Discard,
        )
        .map(drop)
        .map_err(|e| e.python(false, false))
    }
    /// Encode one Bind against the admitted parameter and output formats, without dispatch.
    fn encode_bind(
        &self,
        name: &str,
        params: &[Option<Value<pyo3::pybacked::PyBackedBytes>>],
        plan: Option<&WirePlan>,
        buf: &mut BytesMut,
        max_value_bytes: Option<u32>,
        results: ResultCodecs<'_>,
    ) -> Result<Cow<'_, [Codec]>, Failure> {
        let description = self;
        let layout = &description.layout;
        let oids = &description.params;
        let codec = |id: u32| {
            plan.map_or_else(|| Codec::from_oid(id), |p| p.codec(id))
                .ok_or(Failure::Unsupported(id))
        };
        let discard = matches!(results, ResultCodecs::Discard);
        let output = match results {
            ResultCodecs::Discard => None,
            ResultCodecs::Rows(p) => p,
        };
        let codecs = if discard {
            Cow::Borrowed(&[][..])
        } else if let Some(plan) = output {
            Cow::Owned(
                layout
                    .oids
                    .iter()
                    .enumerate()
                    .map(|(i, &id)| {
                        if plan.raw_outputs.contains_key(&i) {
                            Ok(Codec::Bytea)
                        } else {
                            plan.codec(id).ok_or(Failure::Unsupported(id))
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            )
        } else {
            Cow::Borrowed(
                self.outputs
                    .as_deref()
                    .map_err(|&id| Failure::Unsupported(id))?,
            )
        };
        debug_assert_eq!(oids.len(), params.len());
        // Send one binary format code on the common path. Never expand all columns
        // merely to request their native formats.
        // A str bound to a type whose binary payload is not text, registered-object aliases
        // such as regclass included, is that type's text form for the server's input function.
        let raw_input = |i: usize, oid: u32| {
            plan.and_then(|p| p.raw_inputs.get(&i).copied())
                .or_else(|| {
                    (matches!(params.get(i), Some(Some(Value::Text(_))))
                        && !codec(oid).is_ok_and(Codec::text_payload))
                    .then_some(false)
                })
        };
        let parameter_code = |(i, &oid): (usize, &u32)| {
            i16::from(raw_input(i, oid).unwrap_or_else(|| {
                !matches!(
                    plan.map_or(oid, |p| p.storage(oid)),
                    crate::numeric::OID | INT2VECTOR | OIDVECTOR | TSVECTOR | TSQUERY
                ) && !codec(oid).is_ok_and(Codec::text_only)
            }))
        };
        let result_code = |(i, &oid): (usize, &u32)| {
            if let Some(binary) = output.and_then(|p| p.raw_outputs.get(&i)) {
                return i16::from(*binary);
            }
            i16::from(
                binary_result(output.map_or(oid, |p| p.storage(oid)))
                    && !output.is_some_and(|p| {
                        p.opaque.contains_key(&oid)
                            || p.scalar_codec(oid).is_some_and(Codec::text_only)
                            || p.arrays
                                .get(&oid)
                                .is_some_and(|e| e.wire.binary_codec().is_none())
                    }),
            )
        };
        let parameter_formats = oids
            .iter()
            .enumerate()
            .any(|slot| parameter_code(slot) == 0)
            .then(|| {
                oids.iter()
                    .enumerate()
                    .map(parameter_code)
                    .collect::<Vec<_>>()
            });
        let mixed = if discard {
            false
        } else if output.is_some() {
            layout
                .oids
                .iter()
                .enumerate()
                .any(|slot| result_code(slot) == 0)
        } else {
            !self.binary_results
        };
        let result_formats = mixed.then(|| {
            layout
                .oids
                .iter()
                .enumerate()
                .map(result_code)
                .collect::<Vec<_>>()
        });
        fe::bind(
            "",
            name,
            parameter_formats.as_deref().unwrap_or(&[1]).iter().copied(),
            oids.iter().copied().zip(params).enumerate(),
            |(index, (oid, value)), buf| {
                if let Some(v) = value {
                    let mut encode = || -> Result<(), Failure> {
                        let input_codec = match raw_input(index, oid) {
                            Some(true) => Codec::Bytea,
                            Some(false) => {
                                if let Value::Bytes(data) = v {
                                    std::str::from_utf8(data).map_err(|_| {
                                        Failure::Encoding("text codec did not produce UTF-8")
                                    })?;
                                    Codec::Bytea
                                } else {
                                    Codec::Text
                                }
                            },
                            None => codec(oid)?,
                        };
                        let start = buf.len();
                        input_codec.encode(v, buf, max_value_bytes)?;
                        if max_value_bytes
                            .is_some_and(|n| buf.len().wrapping_sub(start) > n as usize)
                        {
                            return Err(Failure::Encoding("parameter exceeds max_value_bytes"));
                        }
                        Ok(())
                    };
                    encode().map_err(|e| {
                        if let Failure::Encoding(message) = e {
                            Failure::ParameterEncoding {
                                message,
                                origin: Box::new(
                                    crate::bindings::Origins::key(
                                        description.origins.as_ref().map(Py::get),
                                        index,
                                    )
                                    .owned(),
                                ),
                            }
                        } else {
                            e
                        }
                    })?;
                    Ok(IsNull::No)
                } else {
                    Ok(IsNull::Yes)
                }
            },
            result_formats
                .as_deref()
                .unwrap_or(if discard { &[] } else { &[1] })
                .iter()
                .copied(),
            buf,
        )
        .map_err(|e| match e {
            fe::BindError::Conversion(e) => e
                .downcast::<Failure>()
                .map_or(Failure::Encoding("cannot encode parameter"), |e| *e),
            fe::BindError::Serialization(_) => {
                Failure::Encoding("bind message exceeds PostgreSQL wire limits")
            },
        })?;
        Ok(codecs)
    }
    async fn execute_bound(
        &self,
        wire: &mut Wire,
        sent: &mut bool,
        mut buf: BytesMut,
        codecs: &[Codec],
        retain: Retention,
    ) -> Result<Rows, Failure> {
        let mut error = None;
        fe::execute("", 0, &mut buf)?;
        fe::sync(&mut buf);
        *sent = true;
        wire.send_target(&buf).await?;
        // The serialized parameters are independent of the response, which may be large
        // or delayed. Clearing the buffer here would retain the entire allocation.
        drop(buf);
        let limit = if self.returns_rows() {
            retain.limit()
        } else {
            0
        };
        let mut rows = crate::projection::RowBuffer::default();
        let mut completed = None;
        loop {
            let (tag, len) = wire.header().await?;
            match tag {
                b'1' if len == 0 && matches!(self.target, Target::Inferred(..)) => {},
                b'2' if len == 0 => {},
                b'I' if len == 0 && !self.returns_rows() => completed = Some(String::new()),
                b'D' => {
                    let collect = rows.len() < limit && error.is_none();
                    let row = if collect {
                        wire.decode_row(len, |data| rows.push(codecs, data)).await
                    } else {
                        wire.discard_row(len).await
                    };
                    match row {
                        Ok(()) => {},
                        Err(e) if e.is_decoding() => {
                            error.get_or_insert_with(|| e.with_columns(&self.layout));
                        },
                        Err(e) => return Err(e),
                    }
                },
                b'N' => wire.notice(len).await?,
                b'A' => wire.skip(len).await?,
                b'C' => {
                    completed = Some(wire.command_tag(len).await?);
                },
                b'E' => error = Some(Failure::server(&wire.payload(len).await?)?),
                b'Z' if len == 1 => {
                    wire.read_status(len).await?;
                    break;
                },
                _ => return Err(Failure::Protocol("unexpected execution response")),
            }
        }
        if let Some(e) = error {
            return Err(e);
        }
        Ok((
            completed.ok_or(Failure::Protocol("missing command completion"))?,
            rows.finish(codecs.len()),
        ))
    }
}

/// Run a driver-owned read on this session without replacing the unnamed user statement.
/// Close the temporary statement after Bind: its portal remains valid through Execute.
pub(crate) async fn catalog(
    wire: &mut Wire,
    sql: &str,
    params: &[String],
    preserve_target: bool,
) -> Result<Vec<Vec<Option<String>>>, Failure> {
    const NAME: &str = "__gres_catalog";
    let mut buf = BytesMut::new();
    let name = if preserve_target { NAME } else { "" };
    fe::parse(name, sql, [], &mut buf)?;
    fe::bind(
        "",
        name,
        [],
        params.iter(),
        |text, out| {
            out.extend_from_slice(text.as_bytes());
            Ok(IsNull::No)
        },
        [],
        &mut buf,
    )
    .map_err(|_| Failure::Protocol("cannot frame internal catalog read"))?;
    if preserve_target {
        fe::close(b'S', NAME, &mut buf)?;
    }
    fe::execute("", 0, &mut buf)?;
    fe::sync(&mut buf);
    wire.send(&buf).await?;
    drop(buf);
    let mut error = None;
    let mut rows = Vec::new();
    let mut named = false;
    let mut recovering = false;
    loop {
        let (tag, len) = wire.header().await?;
        if tag == b'N' {
            wire.notice(len).await?;
            continue;
        }
        let body = wire.payload(len).await?;
        match tag {
            b'1' if body.is_empty() => named = preserve_target,
            b'2' if body.is_empty() => {},
            b'3' if body.is_empty() => named = false,
            b'A' | b'C' => {},
            b'E' => error = Some(Failure::server(&body)?),
            b'D' => {
                let mut fields = Fields(&body);
                let n = fields.count()?;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    row.push(
                        fields
                            .value()?
                            .map(str::from_utf8)
                            .transpose()
                            .map_err(|_| Failure::Protocol("invalid catalog text"))?
                            .map(str::to_owned),
                    );
                }
                fields.finish()?;
                rows.push(row);
            },
            b'Z' => {
                wire.ready(&body)?;
                if !named {
                    break;
                }
                if recovering || error.is_none() {
                    return Err(Failure::Protocol("catalog statement was not released"));
                }
                // A failed Bind skips the pipelined Close until Sync. Close the
                // admitted statement before its name can be reused, even in a failed transaction.
                let mut buf = BytesMut::new();
                fe::close(b'S', NAME, &mut buf)?;
                fe::sync(&mut buf);
                wire.send(&buf).await?;
                recovering = true;
            },
            _ => return Err(Failure::Protocol("unexpected catalog read response")),
        }
    }
    error.map_or(Ok(rows), Err)
}
