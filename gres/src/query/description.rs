//! The admitted statement: its backend signature, execution target and per-operation wire codecs.
use std::collections::HashMap;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::{PyList, PyType};

use super::Target;
use crate::failure::Failure;
use crate::rows::{Codec, Layout};

/// What the consumer admitted before dispatch. An ignored descriptor is not proof of NoData.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ResultShape {
    Discard,
    Command,
    Rows,
}
/// Signature, parameter error labels, and execution target for one admitted operation.
#[pyo3::pyclass(frozen, module = "gres._lib")]
pub(crate) struct Description {
    pub(crate) origins: Option<Py<crate::bindings::Origins>>,
    pub(crate) signature: Arc<Signature>,
    // A released backend requires revalidation; a held prepared statement keeps its identity.
    pub(crate) target: Target,
}
/// A row declaration can reuse native plans without retaining the SQL,
/// statement handle, parameter labels or other Python objects in Description.
#[pyo3::pyclass(frozen, module = "gres._lib")]
pub(crate) struct RowSignature(Arc<Signature>);

#[pyo3::pymethods]
impl RowSignature {
    pub(crate) fn matches(&self, desc: &Description) -> bool {
        self.0.same_result(desc)
    }
}

/// Backend descriptor, shareable across admitted operations. Never retains Python values.
pub(crate) struct Signature {
    /// Unique among this process's signatures. A statement-cache hit returns the same
    /// signature, so Python plans derived from it can be reused under this key.
    pub(crate) id: u64,
    pub(crate) params: Vec<u32>,
    pub(crate) layout: Layout,
    pub(super) shape: ResultShape,
    /// Immutable native output codecs, or the first OID requiring catalog-directed decoding.
    pub(super) outputs: Result<Box<[Codec]>, u32>,
    pub(super) binary_results: bool,
}
impl Signature {
    pub(crate) fn retained_bytes(&self) -> usize {
        [
            self.outputs.as_ref().map_or(0, |out| size_of_val(&**out)),
            self.params.capacity().wrapping_mul(size_of::<u32>()),
            self.layout.oids.capacity().wrapping_mul(size_of::<u32>()),
            self.layout
                .typmods
                .capacity()
                .wrapping_mul(size_of::<i32>()),
            self.layout
                .names
                .capacity()
                .wrapping_mul(size_of::<String>()),
        ]
        .into_iter()
        .chain(self.layout.names.iter().map(String::capacity))
        .sum()
    }
    /// Whether `current` describes the same parameters and result, so values converted and
    /// rows planned against this signature remain valid for it.
    pub(crate) fn matches(&self, current: &Self) -> bool {
        self.params == current.params && self.same_result(current)
    }
    /// Parameter codecs are checked independently of the result projection.
    pub(crate) fn same_result(&self, current: &Self) -> bool {
        self.shape == current.shape
            && self.layout.oids == current.layout.oids
            && self.layout.typmods == current.layout.typmods
            && self.layout.names == current.layout.names
    }
}
impl std::ops::Deref for Description {
    type Target = Signature;
    fn deref(&self) -> &Signature {
        &self.signature
    }
}
impl Description {
    fn unknown_oids(&self, results: bool) -> Vec<u32> {
        let mut ids = self
            .params
            .iter()
            .chain(if results {
                self.layout.oids.as_slice()
            } else {
                &[]
            })
            .copied()
            .filter(|&id| Codec::from_oid(id).is_none())
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids.dedup();
        ids
    }
    pub(crate) fn scalar_shape(&self) -> Result<(), Failure> {
        if self.layout.oids.len() == 1 {
            Ok(())
        } else {
            Err(Failure::Shape("scalar requires exactly one result column"))
        }
    }
}
#[pyo3::pymethods]
impl Description {
    #[getter(params)]
    fn parameter_oids(&self) -> Vec<u32> {
        self.signature.params.clone()
    }
    #[getter]
    fn signature_id(&self) -> u64 {
        self.signature.id
    }
    #[getter]
    fn row_signature(&self) -> Option<RowSignature> {
        // Keep only small layouts. Large results still use statement-id lookups.
        (self.outputs.is_ok() && self.retained_bytes() <= 16 * 1024)
            .then(|| RowSignature(Arc::clone(&self.signature)))
    }
    /// Label a failure with the caller's placeholder, not its renumbered Bind slot.
    pub(super) fn label_parameter(&self, index: usize, error: &Bound<'_, PyAny>) -> PyResult<()> {
        crate::bindings::Origins::key(self.origins.as_ref().map(Py::get), index).label(error)
    }
    /// A group needs NoData and a statement already admitted on its execution backend.
    /// A tracked, cached, released, inferred or literal target may need revalidation.
    /// Unknown types need a catalog plan; built-in codecs admit individual values during packing.
    #[getter]
    fn groupable(&self) -> bool {
        matches!(self.target, Target::Attached | Target::Prepared(_, None))
            && self.signature.shape == ResultShape::Command
            && self
                .params
                .iter()
                .all(|&oid| Codec::from_oid(oid).is_some())
    }
    /// PostgreSQL has already parsed one command without a row description. A direct
    /// DML keyword lets its first execution join the group. WITH, leading comments
    /// and other accepted forms use the server's actual first completion tag instead.
    fn direct_dml(&self, sql: &str) -> bool {
        self.groupable()
            && sql.split_ascii_whitespace().next().is_some_and(|word| {
                ["insert", "update", "delete", "merge"]
                    .iter()
                    .any(|verb| word.eq_ignore_ascii_case(verb))
            })
    }
    /// A RowDescription exists even for a SELECT with zero columns.
    #[getter]
    pub(crate) fn returns_rows(&self) -> bool {
        matches!(self.shape, ResultShape::Rows)
    }
    #[getter]
    fn names<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        PyList::new(py, self.layout.names.iter().map(String::as_str))
    }
    #[getter]
    fn columns(&self) -> Vec<u32> {
        self.layout.oids.clone()
    }
    /// Reject a scalar row shape before the target can execute.
    fn require_scalar(&self) -> PyResult<()> {
        self.scalar_shape().map_err(|e| e.python(false, false))
    }
    /// Native classes for a projected column after resolving catalog wire codecs.
    fn row_classes<'py>(
        &self,
        py: Python<'py>,
        index: usize,
        plan: Option<&WirePlan>,
        exact: bool,
        json: Vec<Bound<'py, PyType>>,
    ) -> PyResult<Vec<Bound<'py, PyType>>> {
        self.layout
            .oids
            .get(index)
            .and_then(|&oid| plan.map_or_else(|| Codec::from_oid(oid), |p| p.codec(oid)))
            .map_or_else(
                || Ok(Vec::new()),
                |codec| {
                    if codec.json_document() && !json.is_empty() {
                        Ok(json)
                    } else {
                        codec.python_classes(py, exact)
                    }
                },
            )
    }
    /// PostgreSQL result type modifiers, in projection order; negative means unspecified.
    #[getter]
    fn column_modifiers(&self) -> Vec<i32> {
        self.layout.typmods.clone()
    }
    /// Decide whether catalog work is necessary without materializing OID lists in Python
    /// for native-only queries. Slots reference only the values selected by the SQL binder.
    fn discovery(
        &self,
        values: &Bound<'_, PyList>,
        carrier: &Bound<'_, PyType>,
        results: bool,
        force: bool,
    ) -> PyResult<Option<(Vec<u32>, Vec<usize>)>> {
        if self.params.len() != values.len() {
            return Err(
                Failure::Encoding("parameter count does not match SQL").python(false, false)
            );
        }
        let unknown = self.unknown_oids(results);
        let mut slots = Vec::new();
        for (i, v) in values.iter().enumerate() {
            if v.is_instance(carrier)? {
                slots.push(i);
            }
        }
        // A NULL built-in array binds without an element codec. This matters
        // on a cold typed fetch: row acceptance split Describe from Bind.
        if !force
            && !unknown.is_empty()
            && slots.is_empty()
            && (!results || self.outputs.is_ok())
            && self.params.iter().zip(values.iter()).all(|(&oid, value)| {
                Codec::from_oid(oid).is_some()
                    || (value.is_none() && crate::array::builtin_binary_null(oid))
            })
        {
            return Ok(None);
        }
        Ok((force || !unknown.is_empty() || !slots.is_empty()).then_some((unknown, slots)))
    }
    #[getter]
    fn unknown(&self) -> Vec<u32> {
        self.unknown_oids(true)
    }
    /// Only known built-in arrays need discovery. Their declarations cannot refer to
    /// temporary types, so a clean pool scrub need not force another catalog dispatch.
    #[getter]
    fn builtin_array_dependencies(&self) -> bool {
        self.params
            .iter()
            .chain(&self.layout.oids)
            .all(|&oid| Codec::from_oid(oid).is_some() || crate::array::builtin_binary_null(oid))
    }
}

/// Per-operation additions to the built-in binary codecs. Input formats belong to
/// parameter positions: two values of the same SQL type may use different formats.
#[pyo3::pyclass(frozen, module = "gres._lib")]
pub(crate) struct WirePlan {
    pub(crate) spatial: HashMap<u32, String>,
    pub(crate) opaque: HashMap<u32, (String, String)>,
    pub(crate) raw_inputs: HashMap<usize, bool>,
    pub(crate) arrays: HashMap<u32, crate::array::ArrayElement>,
    pub(crate) raw_outputs: HashMap<usize, bool>,
    scalars: HashMap<u32, crate::catalog::Scalar>,
    pub(super) array_nulls: bool,
}
#[pyo3::pymethods]
impl WirePlan {
    #[new]
    fn new(
        spatial: HashMap<u32, String>,
        opaque: HashMap<u32, (String, String)>,
        raw_inputs: HashMap<usize, bool>,
        arrays: HashMap<u32, crate::array::ArrayElement>,
        raw_outputs: HashMap<usize, bool>,
        scalars: HashMap<u32, PyRef<'_, crate::catalog::Entry>>,
        array_nulls: bool,
    ) -> Self {
        Self {
            spatial,
            opaque,
            raw_inputs,
            arrays,
            raw_outputs,
            scalars: scalars
                .into_iter()
                .filter_map(|(oid, e)| e.scalar.map(|s| (oid, s)))
                .collect(),
            array_nulls,
        }
    }
}
impl WirePlan {
    /// Scalar storage may differ from a declared domain's OID. Enum labels share text's UTF-8 representation.
    pub(crate) fn storage(&self, oid: u32) -> u32 {
        self.scalars.get(&oid).map_or(oid, |t| t.oid)
    }
    pub(crate) fn scalar_codec(&self, oid: u32) -> Option<Codec> {
        self.scalars
            .get(&oid)
            .map_or_else(|| Codec::from_oid(oid), |t| t.codec())
    }
    pub(crate) fn codec(&self, oid: u32) -> Option<Codec> {
        self.scalar_codec(oid)
            .or_else(|| self.arrays.get(&oid).map(|e| Codec::Array(e.wire)))
            .or_else(|| self.spatial.contains_key(&oid).then_some(Codec::Bytea))
            .or_else(|| self.opaque.contains_key(&oid).then_some(Codec::Text))
    }
}
