//! Type identities for one physical session. Only catalog structure is reusable: value codecs,
//! spatial reference definitions and application objects remain with the operation that needs them.
mod records;
mod scalar;
use std::collections::HashMap;
use std::fmt::Write as _;

use pyo3::prelude::*;
use pyo3::types::PyType;
pub(crate) use records::RecordLayouts;
pub(crate) use scalar::{Extension, Scalar};

use crate::array::{ArrayElement, ElementType};
use crate::failure::Failure;
use crate::query;
use crate::rows::{Codec, bbox};
use crate::wire::{TypeState, Wire};

/// Base types supplied by the extensions whose native representation Gres understands.
const EXTENSION_MEMBERS: &str = "SELECT t.oid,n.nspname,t.typname FROM pg_catalog.pg_extension e
                 JOIN pg_catalog.pg_depend d ON d.refobjid=e.oid AND d.deptype='e'
                      AND d.refclassid='pg_catalog.pg_extension'::pg_catalog.regclass
                      AND d.classid='pg_catalog.pg_type'::pg_catalog.regclass
                 JOIN pg_catalog.pg_type t ON t.oid=d.objid AND t.typnamespace=e.extnamespace
                 JOIN pg_catalog.pg_namespace n ON n.oid=t.typnamespace
                 WHERE t.typtype='b' AND ((e.extname='postgis' AND t.typname IN ('geometry','geography','box2d','box3d')) OR (e.extname='hstore' AND t.typname='hstore') OR (e.extname='vector' AND t.typname IN ('vector','halfvec','sparsevec')))";

/// Resolve embedding literals independently of the search path. PostgreSQL itself quotes both identifiers.
pub(crate) async fn embedding_types(
    wire: &mut Wire,
    affine: bool,
) -> Result<HashMap<String, (u32, String)>, Failure> {
    let sql = format!(
        "SELECT typname,oid,pg_catalog.format('%I.%I',nspname,typname) FROM ({EXTENSION_MEMBERS}) members WHERE typname IN ('vector','halfvec','sparsevec')"
    );
    let mut members = HashMap::new();
    for row in query::catalog(wire, &sql, &[], affine).await? {
        let [Some(member), Some(id), Some(qualified)]: [Option<String>; 3] = row
            .try_into()
            .map_err(|_| Failure::Protocol("invalid extension member row"))?
        else {
            return Err(Failure::Protocol("incomplete extension member row"));
        };
        members.insert(
            member,
            (
                id.parse()
                    .map_err(|_| Failure::Protocol("invalid extension member OID"))?,
                qualified,
            ),
        );
    }
    Ok(members)
}

/// I/O routines provided by a PostgreSQL type. A container cannot supply a missing leaf routine.
#[expect(
    clippy::struct_excessive_bools,
    reason = "four independent catalog routines, not mutually exclusive states"
)]
#[derive(Clone, Copy)]
#[pyo3::pyclass(frozen, get_all, module = "gres._lib")]
pub(crate) struct TypeIo {
    pub(crate) text_input: bool,
    pub(crate) binary_input: bool,
    pub(crate) text_output: bool,
    pub(crate) binary_output: bool,
}
/// Structural information reusable for one physical session and metadata generation. No Python values.
#[derive(Clone)]
#[pyo3::pyclass(frozen, module = "gres._lib")]
pub(crate) struct Entry {
    #[pyo3(get)]
    pub(crate) oid: u32,
    #[pyo3(get)]
    pub(crate) parts: (String, String),
    /// PostgreSQL assigns `pg_temp` only to the querying backend’s temporary schema.
    own_temp_schema: bool,
    #[pyo3(get)]
    pub(crate) kind: String,
    #[pyo3(get)]
    pub(crate) io: TypeIo,
    #[pyo3(get)]
    pub(crate) spatial_type: Option<(String, String)>,
    #[pyo3(get)]
    pub(crate) element: Option<ArrayElement>,
    pub(crate) scalar: Option<Scalar>,
    /// Effective type modifier inherited through a domain, or -1 for unconstrained storage.
    #[pyo3(get)]
    pub(crate) modifier: i32,
    /// Base composite, including a domain or array whose element stores this record.
    #[pyo3(get)]
    pub(crate) record_oid: Option<u32>,
    /// Structural edge for a range or multirange (including array elements and domains):
    /// declared child OID, and whether each child is a range rather than an endpoint.
    #[pyo3(get)]
    pub(crate) range_child: Option<(u32, bool)>,
}
impl Entry {
    /// The declared type, not its base, owns the text input routine selected by a cast.
    pub(crate) fn text_destination(self) -> Result<Self, Failure> {
        if self.kind == "p" || !self.io.text_input {
            return Err(Failure::Encoding(
                "literal destination has no usable text input",
            ));
        }
        Ok(self)
    }
}
#[pyo3::pymethods]
impl Entry {
    #[getter]
    fn temporary_alias(&self) -> Option<(&'static str, &str)> {
        self.own_temp_schema.then_some(("pg_temp", &self.parts.1))
    }
    #[getter]
    pub(crate) fn scalar_oid(&self) -> Option<u32> {
        self.scalar.map(|s| s.oid)
    }
    fn row_classes<'py>(&self, py: Python<'py>, exact: bool) -> PyResult<Vec<Bound<'py, PyType>>> {
        self.scalar
            .and_then(Scalar::codec)
            .map_or_else(|| Ok(Vec::new()), |codec| codec.python_classes(py, exact))
    }
    /// Descriptor used to plan this value's structured storage, before wrapping an outer array.
    #[getter]
    pub(crate) const fn container_oid(&self) -> Option<u32> {
        if self.range_child.is_some() {
            Some(self.oid)
        } else {
            self.record_oid
        }
    }
    /// Modifier of the stored value, including a domain on an array element.
    #[getter]
    pub(crate) fn value_modifier(&self) -> i32 {
        self.element.as_ref().map_or(self.modifier, |e| {
            if e.modifier >= 0 {
                e.modifier
            } else {
                self.modifier
            }
        })
    }
}
struct CachedType {
    entry: Entry,
    /// Loaded only if a native record codec reaches the composite.
    attributes: Option<Vec<(String, u32, i32)>>,
    /// Lives in a `pg_temp` schema: specific to one backend and gone after DISCARD TEMP.
    temporary: bool,
    /// May outlive the transaction that learned it.
    lasting: bool,
}
/// Bounded caches of positive descriptions. Exceeding the retention budget never limits a query.
///
/// `entries` holds facts that hold beyond one transaction, so a transaction per request
/// still reads each type once per session. Facts learned inside a transaction wait in
/// `pending` until it ends: one that changed types can roll the change back, and one told
/// of another session's change may still read through an older snapshot.
#[derive(Default)]
pub(crate) struct Catalog {
    generation: u64,
    temporary: u64,
    transaction: u64,
    entries: HashMap<u32, CachedType>,
    pending: HashMap<u32, CachedType>,
}
/// Count lookup keys, not SQL queries: one catalog request can resolve many missing OIDs.
fn report_lookups(wire: &Wire, keys: usize, missing: usize) {
    use crate::metrics::Event;
    if let Some(c) = wire.counters() {
        c.add(Event::TypeHit, keys.wrapping_sub(missing) as u64);
        c.add(Event::TypeMiss, missing as u64);
    }
}
/// Descriptions retained per cache; a full cache starts over rather than tracking age.
const RETAINED_TYPES: usize = 256;
fn retain(cache: &mut HashMap<u32, CachedType>, oid: u32, cached: CachedType) {
    if cache.len() >= RETAINED_TYPES && !cache.contains_key(&oid) {
        cache.clear();
    }
    cache.insert(oid, cached);
}
impl Catalog {
    fn synchronize(&mut self, wire: &Wire) -> TypeState {
        let state = wire.type_state();
        if state.generation != self.generation {
            self.entries.clear();
            self.pending.clear();
            self.generation = state.generation;
        }
        if state.temporary != self.temporary {
            self.entries.retain(|_, cached| !cached.temporary);
            self.pending.retain(|_, cached| !cached.temporary);
            self.temporary = state.temporary;
        }
        if state.transaction != self.transaction {
            // The transaction that taught `pending` has ended without invalidating it.
            let pending = std::mem::take(&mut self.pending);
            if self.entries.len().saturating_add(pending.len()) > RETAINED_TYPES {
                self.entries.clear();
            }
            self.entries
                .extend(pending.into_iter().filter(|(_, cached)| cached.lasting));
            self.transaction = state.transaction;
        }
        state
    }
    fn cached(&self, oid: u32) -> Option<&CachedType> {
        self.pending.get(&oid).or_else(|| self.entries.get(&oid))
    }
    fn cached_mut(&mut self, oid: u32) -> Option<&mut CachedType> {
        match self.pending.get_mut(&oid) {
            Some(cached) => Some(cached),
            None => self.entries.get_mut(&oid),
        }
    }
    pub(crate) async fn describe(
        &mut self,
        wire: &mut Wire,
        oids: &[u32],
        affine: bool,
    ) -> Result<Vec<Entry>, Failure> {
        let state = self.synchronize(wire);
        let in_transaction = wire.in_transaction();
        let mut result = Vec::with_capacity(oids.len());
        let mut missing = Vec::new();
        for &oid in oids {
            if let Some(cached) = self.cached(oid) {
                result.push(cached.entry.clone());
            } else {
                missing.push(oid);
            }
        }
        report_lookups(wire, oids.len(), missing.len());
        if missing.is_empty() {
            return Ok(result);
        }
        // Domain receive functions delegate to the ultimate base. Their presence alone does not admit binary input.
        let domain_modifier = |alias: &str| {
            format!("CASE WHEN {alias}.typtype='d' THEN (WITH RECURSIVE chain AS (
                    SELECT {alias}.typbasetype, {alias}.typtypmod
                    UNION ALL SELECT d.typbasetype,d.typtypmod FROM chain c JOIN pg_catalog.pg_type d ON d.oid=c.typbasetype
                    WHERE d.typtype='d' AND c.typtypmod=-1
                ) SELECT max(typtypmod) FROM chain) ELSE -1 END")
        };
        let mut sql = format!(
            "SELECT t.oid, n.nspname, t.typname, t.typtype,
                    t.typsend <> 0 AND storage.typsend <> 0, t.typoutput <> 0, t.typinput <> 0,
                    t.typreceive <> 0 AND storage.typreceive <> 0,
                    ext.nspname, ext.typname, elem.oid, elem.typdelim,
                    CASE WHEN leaf.typtype='e' THEN 'pg_catalog.text'::pg_catalog.regtype::pg_catalog.oid ELSE leaf.oid END,
                    {element_modifier}, {domain_modifier},
                    dn.nspname, elem.typname, elem.typtype, COALESCE(elem.typreceive<>0 AND leaf.typreceive<>0,false), COALESCE(elem.typinput<>0,false), COALESCE(elem.typoutput<>0,false), COALESCE(elem.typsend<>0 AND leaf.typsend<>0,false),
                    CASE WHEN storage.typtype='c' THEN storage.oid WHEN leaf.typtype='c' THEN leaf.oid END,
                    CASE WHEN storage.typtype='e' THEN 'pg_catalog.text'::pg_catalog.regtype::pg_catalog.oid ELSE storage.oid END,
                    COALESCE(r.rngsubtype,m.rngtypid), m.rngtypid IS NOT NULL,
                    n.oid=pg_catalog.pg_my_temp_schema(), COALESCE(dn.oid=pg_catalog.pg_my_temp_schema(),false)
             FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
             JOIN pg_catalog.pg_type storage ON storage.oid=pg_catalog.pg_basetype(t.oid)
             LEFT JOIN pg_catalog.pg_type elem ON elem.oid=storage.typelem AND elem.typarray=storage.oid
             LEFT JOIN pg_catalog.pg_type leaf ON leaf.oid=pg_catalog.pg_basetype(elem.oid)
             LEFT JOIN pg_catalog.pg_range r ON r.rngtypid=COALESCE(leaf.oid,storage.oid)
             LEFT JOIN pg_catalog.pg_range m ON m.rngmultitypid=COALESCE(leaf.oid,storage.oid)
             LEFT JOIN pg_catalog.pg_namespace dn ON dn.oid=elem.typnamespace
             LEFT JOIN ({EXTENSION_MEMBERS}) ext
                 ON ext.oid=COALESCE(leaf.oid,storage.oid)
             WHERE t.oid IN (", element_modifier=domain_modifier("elem"),domain_modifier=domain_modifier("t"),
        );
        for (i, oid) in missing.iter().enumerate() {
            if i != 0 {
                sql.push(',');
            }
            write!(sql, "{oid}").expect("String formatting");
        }
        sql.push(')');
        // A transaction pooler can move an idle session to another backend; an unnamed
        // statement then cannot replace one it does not own.
        let rows = query::catalog(wire, &sql, &[], affine || in_transaction).await?;
        if rows.len() != missing.len() {
            return Err(Failure::MissingType);
        }
        // An invalidation that overlapped the read leaves its result to this operation.
        let publish = wire.type_state().generation == state.generation;
        for row in rows {
            let [
                Some(oid),
                Some(schema),
                Some(name),
                Some(kind),
                Some(send),
                Some(output),
                Some(input),
                Some(binary),
                ext_schema,
                ext_type,
                element,
                delimiter,
                base,
                Some(modifier),
                Some(domain_modifier),
                domain_schema,
                domain_name,
                element_kind,
                Some(elem_binary),
                Some(elem_input),
                Some(elem_output),
                Some(elem_send),
                record,
                Some(scalar),
                child,
                Some(multirange),
                Some(own_temp_schema),
                Some(element_own_temp_schema),
            ]: [Option<String>; 28] = row
                .try_into()
                .map_err(|_| Failure::Protocol("wrong type catalog row width"))?
            else {
                return Err(Failure::Protocol("incomplete type catalog entry"));
            };
            let oid = oid
                .parse()
                .map_err(|_| Failure::Protocol("invalid type catalog OID"))?;
            // The description also depends on the array element's namespace: a persistent
            // domain can wrap a temporary array. DISCARD TEMP drops such dependents too, and
            // a transaction pooler may serve the next transaction from another backend.
            let is_temporary = |namespace: &str| {
                namespace.starts_with("pg_temp_") || namespace.starts_with("pg_toast_temp_")
            };
            let temporary =
                is_temporary(&schema) || domain_schema.as_deref().is_some_and(is_temporary);
            let storage = scalar
                .parse()
                .map_err(|_| Failure::Protocol("invalid scalar storage OID"))?;
            let (gis, extension) = match ext_schema.zip(ext_type) {
                Some((_, name)) if name == "hstore" => (None, Some(Extension::Hstore)),
                Some((_, name)) if name == "vector" => (
                    None,
                    Some(Extension::Dense(crate::pgvector::Precision::Single)),
                ),
                Some((_, name)) if name == "halfvec" => (
                    None,
                    Some(Extension::Dense(crate::pgvector::Precision::Half)),
                ),
                Some((_, name)) if name == "sparsevec" => (None, Some(Extension::Sparse)),
                Some((_, name)) if name == "box2d" => {
                    (None, Some(Extension::BoundingBox(bbox::Kind::Box2d)))
                },
                Some((_, name)) if name == "box3d" => {
                    (None, Some(Extension::BoundingBox(bbox::Kind::Box3d)))
                },
                spatial => (spatial, None),
            };
            let scalar = Scalar {
                oid: storage,
                extension: if element.is_none() { extension } else { None },
            };
            let scalar = scalar.codec().map(|_| scalar);
            let spatial = gis.as_ref().map(|(_, family)| {
                if family == "geography" {
                    crate::array::SpatialFamily::Geography
                } else {
                    crate::array::SpatialFamily::Geometry
                }
            });
            let entry = Entry {
                oid,
                parts: (schema, name),
                own_temp_schema: own_temp_schema == "t",
                kind,
                io: TypeIo {
                    text_input: input == "t",
                    binary_input: binary == "t",
                    text_output: output == "t",
                    binary_output: send == "t",
                },
                spatial_type: gis,
                element: match (
                    element,
                    delimiter,
                    base,
                    domain_schema,
                    domain_name,
                    element_kind,
                ) {
                    (None, None, None, None, None, None) => None,
                    (Some(e), Some(d), Some(base), Some(namespace), Some(name), Some(kind)) => {
                        let wire = ElementType {
                            spatial,
                            extension,
                            declared: e
                                .parse()
                                .map_err(|_| Failure::Protocol("invalid array element OID"))?,
                            base: base.parse().map_err(|_| {
                                Failure::Protocol("invalid array element base type")
                            })?,
                            delimiter: d
                                .parse()
                                .map_err(|_| Failure::Protocol("invalid array delimiter"))?,
                        };
                        Some(ArrayElement {
                            wire,
                            modifier: modifier
                                .parse()
                                .map_err(|_| Failure::Protocol("invalid element type modifier"))?,
                            name: std::sync::Arc::new((namespace, name)),
                            own_temp_schema: element_own_temp_schema == "t",
                            tuple_axes: record.is_none()
                                && !wire.codec().is_some_and(Codec::accepts_tuple),
                            kind,
                            io: TypeIo {
                                text_input: elem_input == "t",
                                binary_input: elem_binary == "t",
                                text_output: elem_output == "t",
                                binary_output: elem_send == "t",
                            },
                        })
                    },
                    _ => return Err(Failure::Protocol("incomplete array element")),
                },
                scalar,
                modifier: domain_modifier
                    .parse()
                    .map_err(|_| Failure::Protocol("invalid domain type modifier"))?,
                record_oid: record
                    .map(|v| {
                        v.parse()
                            .map_err(|_| Failure::Protocol("invalid composite type OID"))
                    })
                    .transpose()?,
                range_child: child
                    .map(|v| {
                        v.parse::<u32>()
                            .map(|child| (child, multirange == "t"))
                            .map_err(|_| Failure::Protocol("invalid range child OID"))
                    })
                    .transpose()?,
            };
            if publish && (affine || in_transaction || !temporary) {
                let cached = CachedType {
                    entry: entry.clone(),
                    attributes: None,
                    temporary,
                    lasting: !state.changed_in_transaction && (affine || !temporary),
                };
                let cache = if in_transaction {
                    &mut self.pending
                } else {
                    &mut self.entries
                };
                retain(cache, oid, cached);
            }
            result.push(entry);
        }
        Ok(result)
    }
}
