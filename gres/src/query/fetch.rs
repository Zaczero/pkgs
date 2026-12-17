//! Bind and fetch in one native operation, reusing the admitted signature when eligible.
use std::sync::Arc;

use bytes::BytesMut;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use super::{Boundary, Description, ResultMode, RowSignature, Rows, Signature, Target};
use crate::bindings::Origins;
use crate::failure::Failure;
use crate::projection::RowChecks;
use crate::rows::{Codec, Integer, Value};
use crate::wire::Wire;

/// One native bind and fetch. Values the worker cannot bind on its own return the
/// statement to the caller's task for the normal descriptor-directed admission.
pub(crate) struct Fetch {
    pub(crate) auto: bool,
    pub(crate) sql: String,
    pub(crate) mode: ResultMode,
    pub(crate) scalar: bool,
    pub(crate) singular: bool,
    pub(crate) origins: Option<Py<Origins>>,
    pub(crate) params: Option<Params>,
    /// A statement-cache hit the caller already read; the worker revalidates it instead of
    /// looking the SQL up again.
    pub(crate) cached: Option<Description>,
    /// What the caller's typed row form has accepted. A row type that cannot fit the result
    /// must be refused before the statement runs, so only an accepted signature executes.
    pub(crate) checked: Checked,
}

pub(crate) type Plans = (Py<PyDict>, Py<PyTuple>);
pub(crate) type Completed = (Rows, Option<Py<RowChecks>>);

/// A matching result may need no per-row conversion at all.
struct Selected(Option<Py<RowChecks>>);

/// A prepared signature or a snapshot of the last few layouts for this row
/// declaration. No Python callbacks or mutable lookups on the wire worker.
pub(crate) enum Checked {
    /// No row type constrains the result.
    Unconstrained,
    Accepted(Arc<Signature>, Option<Py<RowChecks>>),
    Recent(Vec<(Py<RowSignature>, Option<Py<RowChecks>>)>),
    /// The row check has seen no description yet; describe without executing.
    Pending,
}
impl Checked {
    /// Keep a strong reference to the matching plan across the exchange. A missing
    /// entry requires planning, but a stored None means no residual checks.
    pub(crate) fn lookup(
        check: Option<Plans>,
        cached: Option<&Description>,
        held: bool,
    ) -> PyResult<Self> {
        let Some((plans, recent)) = check else {
            return Ok(Self::Unconstrained);
        };
        Python::attach(|py| {
            if let Some(desc) = cached {
                if let Some(rules) = plans.bind(py).get_item(desc.id)? {
                    return Ok(Self::Accepted(
                        Arc::clone(&desc.signature),
                        rules.extract()?,
                    ));
                }
            } else if held && !recent.bind(py).is_empty() {
                return Ok(Self::Recent(recent.extract(py)?));
            }
            Ok(Self::Pending)
        })
    }

    /// A miss returns the description to the caller before executing.
    fn select(self, desc: &Description) -> Option<Selected> {
        match self {
            Self::Unconstrained => Some(Selected(None)),
            Self::Accepted(signature, rules) => (Arc::ptr_eq(&signature, &desc.signature)
                || signature.same_result(desc))
            .then_some(Selected(rules)),
            Self::Recent(plans) => plans
                .into_iter()
                .find(|(result, _)| result.get().matches(desc))
                .map(|(_, rules)| Selected(rules)),
            Self::Pending => None,
        }
    }
}

/// Parameter values converted on the caller's thread, where Python objects are readable.
pub(crate) enum Params {
    /// Exact primitives; each must suit the codec of the parameter the worker finds.
    Primitive(Vec<Option<Value<PyBackedBytes>>>),
    /// Converted for one cached signature exactly as the caller's admission converts them.
    /// Like that admission, they bind only while the backend still describes the statement
    /// identically; any other description is a `QueryShapeError`, since conversion has run.
    Converted(Arc<Signature>, Vec<Option<Value<PyBackedBytes>>>),
}
impl Params {
    /// Exact primitives, which convert without running user code. `None` returns to the
    /// caller for descriptor-directed conversion.
    pub(crate) fn primitive(values: &Bound<'_, PyList>) -> Option<Self> {
        values
            .iter()
            .map(|v| {
                if v.is_none() {
                    return Some(None);
                }
                let primitive = if v.is_exact_instance_of::<PyInt>() {
                    Value::Int(v.extract().ok()?)
                } else if let Ok(value) = v.cast_exact::<PyBool>() {
                    Value::Bool(value.is_true())
                } else if let Ok(value) = v.cast_exact::<PyFloat>() {
                    Value::Float(value.value())
                } else if let Ok(value) = v.cast_exact::<PyString>() {
                    Value::Text(value.to_str().ok()?.to_owned())
                } else if let Ok(value) = v.cast_into_exact::<PyBytes>() {
                    Value::Bytes(value.into())
                } else {
                    return None;
                };
                Some(Some(primitive))
            })
            .collect::<Option<_>>()
            .map(Self::Primitive)
    }
    /// Values for a statement-cache hit. Primitives that suit their codecs keep the cheapest
    /// snapshot; anything else converts exactly as the caller's admission does when no type
    /// plan is needed. A warm statement therefore binds any built-in type, such as
    /// `uuid.UUID`, `datetime` or `Decimal`, in the same single native operation as an
    /// `int`, instead of a second dispatch through Python admission.
    ///
    /// `Ok(None)` leaves the values to that admission: a catalog-described parameter or
    /// result type, or a `PgValue` carrier. The decision precedes any conversion, which can
    /// run user code or consume an iterator, so no value converts twice; a rejected value
    /// raises here with the caller's labelled error.
    pub(crate) fn cached(values: &Bound<'_, PyList>, desc: &Description) -> PyResult<Option<Self>> {
        if let Some(primitive) = Self::primitive(values).filter(|p| p.executes(desc)) {
            return Ok(Some(primitive));
        }
        if values.len() != desc.params.len()
            || desc.outputs.is_err()
            || desc
                .params
                .iter()
                .any(|&oid| Codec::from_oid(oid).is_none())
        {
            return Ok(None);
        }
        for value in values {
            if crate::literal::is_carrier(&value)? {
                return Ok(None);
            }
        }
        let mut out = Vec::with_capacity(values.len());
        desc.extract_params(values.to_tuple().iter(), None, &mut out)?;
        Ok(Some(Self::Converted(Arc::clone(&desc.signature), out)))
    }
    /// Whether the worker can bind these values for `desc` without the caller: every result
    /// column decodes natively and each value suits its parameter's codec.
    pub(crate) fn executes(&self, desc: &Description) -> bool {
        desc.outputs.is_ok()
            && match self {
                Self::Converted(signature, _) => {
                    Arc::ptr_eq(signature, &desc.signature) || signature.matches(&desc.signature)
                },
                Self::Primitive(values) => {
                    values.len() == desc.params.len()
                        && values.iter().zip(&desc.params).all(|(v, &id)| {
                            (v.is_none() && crate::array::builtin_binary_null(id))
                                || matches!(
                                    (v, Codec::from_oid(id)),
                                    (None, Some(_))
                                        | (Some(Value::Bool(_)), Some(Codec::Bool))
                                        | (
                                            Some(Value::Int(_)),
                                            Some(
                                                Codec::Integer(
                                                    Integer::I16 | Integer::I32 | Integer::I64
                                                ) | Codec::Float4
                                                    | Codec::Float8
                                            )
                                        )
                                        | (
                                            Some(Value::Float(_)),
                                            Some(Codec::Float4 | Codec::Float8)
                                        )
                                        | (Some(Value::Text(_)), Some(Codec::Text))
                                        | (Some(Value::Bytes(_)), Some(Codec::Bytea))
                                )
                        })
                },
            }
    }
    fn values(&self) -> &[Option<Value<PyBackedBytes>>] {
        match self {
            Self::Primitive(values) | Self::Converted(_, values) => values,
        }
    }
}

impl Fetch {
    pub(crate) fn caller_eligible(&self) -> bool {
        self.singular
            && super::caller_bind_fits(
                self.sql.len(),
                self.cached.as_ref().map_or(0, |d| d.layout.oids.len()),
                self.params.as_ref().map_or(&[], Params::values),
            )
    }

    /// Hold the described backend through Bind. If caller-side conversion is required,
    /// Sync releases it; the retained target selects and revalidates the execution backend.
    pub(crate) async fn run(
        self,
        wire: &mut Wire,
        sent: &mut bool,
        session_affinity: bool,
        tracked: Option<&mut Option<crate::statements::Statements>>,
    ) -> Result<(Description, Option<Completed>), Failure> {
        // A previous row layout is a prediction, not a prepared statement. Send
        // Sync with Describe so a mismatch needs no extra round trip to release it.
        let predicted = matches!(self.checked, Checked::Recent(_));
        let boundary = if self.params.is_some() && !predicted {
            Boundary::Dependent
        } else {
            Boundary::Checkpoint
        };
        let hit = self
            .cached
            .filter(|_| session_affinity && tracked.is_some())
            .and_then(|hit| crate::statements::admit_hit(wire, hit));
        let (mut desc, boundary) = match hit {
            Some(desc) => (desc, Boundary::Checkpoint),
            None => {
                crate::statements::describe(
                    wire,
                    self.sql,
                    self.mode,
                    boundary,
                    session_affinity,
                    tracked,
                )
                .await?
            },
        };
        desc.origins = self.origins;
        if self.scalar
            && let Err(error) = desc.scalar_shape()
        {
            boundary.release(wire).await?;
            return Err(error);
        }
        // Sync on an idle transaction pooler can release even a tracked backend.
        // Query::run must re-describe against the backend that will actually bind.
        if predicted && matches!(desc.target, Target::Released(_) | Target::Tracked(_)) {
            return Ok((desc, None));
        }
        let params = match self.params {
            Some(params) if params.executes(&desc) => params,
            Some(Params::Converted(..)) => {
                boundary.release(wire).await?;
                return Err(Failure::Shape(super::DESCRIPTION_CHANGED));
            },
            _ => {
                boundary.release(wire).await?;
                return Ok((desc, None));
            },
        };
        // Placed after the conversion guard: converted values either bind to the signature
        // they were converted for, which the check accepted, or fail above; never twice.
        let Some(Selected(rules)) = self.checked.select(&desc) else {
            boundary.release(wire).await?;
            return Ok((desc, None));
        };
        let mut buf = BytesMut::new();
        let codecs = match desc.encode_bind(
            desc.target.bind_name(),
            params.values(),
            None,
            &mut buf,
            wire.max_value_bytes,
            if matches!(self.mode, ResultMode::Discard) {
                super::ResultCodecs::Discard
            } else {
                super::ResultCodecs::Rows(None)
            },
        ) {
            Ok(codecs) => codecs,
            Err(e) => {
                boundary.release(wire).await?;
                return Err(e);
            },
        };
        drop(params);
        let rows = desc
            .execute_bound(
                wire,
                sent,
                buf,
                &codecs,
                super::Retention::fetch(self.singular),
            )
            .await?;
        Ok((desc, Some((rows, rules))))
    }
}
