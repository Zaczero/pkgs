//! Operation-local PostgreSQL record shapes shared by Arrow output and binary COPY admission.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::{DataType, Field, Fields};
use pyo3::prelude::*;

use super::{Column, arrays, ranges, rendered_field};
use crate::array::ArrayElement;
use crate::catalog::{Entry, RecordLayouts, Scalar};
use crate::composite::text;
use crate::failure::Failure;
use crate::rows::{Codec, Fields as WireFields};

pub(crate) struct Member {
    pub(crate) name: String,
    pub(crate) oid: u32,
    pub(crate) modifier: i32,
    pub(crate) node: Node,
}
/// A PostgreSQL attribute's declared identity is separate from its physical storage.
pub(crate) struct Node {
    pub(crate) domain: Option<(String, String)>,
    pub(crate) kind: Kind,
}
pub(crate) enum Kind {
    Scalar(Scalar),
    Spatial(String),
    Opaque((String, String)),
    Record(Arc<[Member]>),
    Range(i32, Box<Node>),
    Multirange(Box<Node>),
    Array(ArrayElement, Box<Node>),
}
#[pyclass(frozen, module = "gres._lib")]
pub(crate) struct RecordTypes(pub(crate) HashMap<u32, Arc<Node>>);
struct Compiler<'a> {
    entries: HashMap<u32, PyRef<'a, Entry>>,
    layouts: RecordLayouts,
    compiled: HashMap<u32, Arc<[Member]>>,
    active: HashSet<u32>,
}
impl Compiler<'_> {
    fn record(&mut self, oid: u32) -> Result<Arc<[Member]>, Failure> {
        if let Some(fields) = self.compiled.get(&oid) {
            return Ok(Arc::clone(fields));
        }
        if !self.active.insert(oid) {
            return Err(Failure::Shape(
                "recursive type cannot be represented by a finite Arrow schema",
            ));
        }
        let Some(attrs) = self.layouts.remove(&oid) else {
            self.active.remove(&oid);
            return Err(Failure::MissingType);
        };
        let fields: Arc<[Member]> = attrs
            .into_iter()
            .map(|(name, oid, modifier)| {
                Ok(Member {
                    name,
                    oid,
                    modifier,
                    node: self.node(oid)?,
                })
            })
            .collect::<Result<_, Failure>>()
            .inspect_err(|_| {
                self.active.remove(&oid);
            })?;
        self.active.remove(&oid);
        self.compiled.insert(oid, Arc::clone(&fields));
        Ok(fields)
    }
    fn node(&mut self, oid: u32) -> Result<Node, Failure> {
        let e = self.entries.get(&oid).ok_or(Failure::MissingType)?;
        let domain = (e.kind == "d").then(|| e.parts.clone());
        let array = e.element.clone();
        let kind = if let Some(r) = e.record_oid {
            Kind::Record(self.record(r)?)
        } else if let Some((child, multi)) = e.range_child {
            let modifier = self
                .entries
                .get(&child)
                .ok_or(Failure::MissingType)?
                .value_modifier();
            let node = Box::new(self.node(child)?);
            if multi {
                Kind::Multirange(node)
            } else {
                Kind::Range(modifier, node)
            }
        } else if let Some((_, family)) = &e.spatial_type {
            Kind::Spatial(family.clone())
        } else if let Some(element) = &array {
            let scalar = Scalar {
                oid: element.wire.base,
                extension: element.wire.extension,
            };
            if scalar.codec().is_some() {
                Kind::Scalar(scalar)
            } else {
                Kind::Opaque((*element.name).clone())
            }
        } else if let Some(base) = e.scalar {
            Kind::Scalar(base)
        } else {
            Kind::Opaque(e.parts.clone())
        };
        let kind = if let Some(element) = array {
            let child = Node {
                domain: (element.kind == "d").then(|| (*element.name).clone()),
                kind,
            };
            Kind::Array(element, Box::new(child))
        } else {
            kind
        };
        Ok(Node { domain, kind })
    }
}
#[pymethods]
impl RecordTypes {
    #[new]
    fn new(
        roots: Vec<u32>,
        entries: HashMap<u32, PyRef<'_, Entry>>,
        layouts: RecordLayouts,
    ) -> PyResult<Self> {
        let mut c = Compiler {
            entries,
            layouts,
            compiled: HashMap::new(),
            active: HashSet::new(),
        };
        roots
            .into_iter()
            .map(|oid| {
                c.node(oid)
                    .map(|n| (oid, Arc::new(n)))
                    .map_err(|e| e.python(false, false))
            })
            .collect::<PyResult<_>>()
            .map(Self)
    }
}

impl Node {
    pub(super) fn field(&self, name: &str, modifier: i32, temporal_exact: bool) -> Field {
        let mut field = match &self.kind {
            Kind::Scalar(oid) => {
                oid.codec()
                    .expect("catalog scalar")
                    .field(name, modifier, temporal_exact)
            },
            Kind::Opaque(identity) => rendered_field(name, &identity.0, &identity.1),
            Kind::Spatial(family) => Field::new(name, DataType::LargeBinary, true)
                .with_metadata(HashMap::from([("gres.postgis".into(), family.clone())])),
            Kind::Array(e, item) => Field::new(
                name,
                DataType::Struct(arrays::fields(item.field(
                    "item",
                    if e.modifier >= 0 {
                        e.modifier
                    } else {
                        modifier
                    },
                    temporal_exact,
                ))),
                true,
            ),
            Kind::Range(m, child) => Field::new(
                name,
                DataType::Struct(ranges::fields(child, *m, temporal_exact)),
                true,
            ),
            Kind::Multirange(child) => Field::new(
                name,
                DataType::LargeList(Arc::new(
                    child.field("item", -1, temporal_exact).with_nullable(false),
                )),
                true,
            ),
            Kind::Record(attrs) => Field::new(
                name,
                DataType::Struct(
                    attrs
                        .iter()
                        .map(|a| a.node.field(&a.name, a.modifier, temporal_exact))
                        .collect(),
                ),
                true,
            ),
        };
        if let Some((ns, n)) = &self.domain {
            let m = field.metadata_mut();
            m.insert("gres.domain.schema", ns.clone());
            m.insert("gres.domain.name", n.clone());
        }
        field
    }
    pub(super) fn column(&self, dtype: &DataType, binary: bool) -> Column {
        match &self.kind {
            Kind::Scalar(oid) => {
                Column::nested_scalar(oid.oid, oid.codec().expect("catalog scalar"), dtype, binary)
            },
            Kind::Opaque(_) => Column::new(Codec::Text, dtype),
            Kind::Spatial(_) => Column::new(Codec::Bytea, dtype),
            Kind::Array(e, item) => Column::Array(Box::new(arrays::Arrays::with_child(
                e.wire,
                dtype,
                binary,
                |dt| item.column(dt, binary),
            ))),
            Kind::Range(_, child) => {
                Column::Range(Box::new(ranges::RangeColumn::new(dtype, child, binary)))
            },
            Kind::Multirange(child) => {
                Column::Multirange(Box::new(ranges::MultiColumn::new(dtype, child, binary)))
            },
            Kind::Record(attrs) => {
                let DataType::Struct(fields) = dtype else {
                    unreachable!("admitted record layout")
                };
                let children = attrs
                    .iter()
                    .zip(fields)
                    .map(|(a, f)| (a.oid, a.node.column(f.data_type(), binary)))
                    .collect();
                Column::Record(Box::new(RecordColumn {
                    fields: fields.clone(),
                    children,
                    binary,
                    valid: NullBufferBuilder::new(0),
                }))
            },
        }
    }
}
pub(super) struct RecordColumn {
    fields: Fields,
    children: Vec<(u32, Column)>,
    binary: bool,
    valid: NullBufferBuilder,
}
impl RecordColumn {
    pub(super) fn append(&mut self, data: Option<&[u8]>) -> Result<(), Failure> {
        let Some(data) = data else {
            for (_, c) in &mut self.children {
                c.append(None)?;
            }
            self.valid.append_null();
            return Ok(());
        };
        let count = self.children.len();
        if self.binary {
            let mut frame = WireFields(data);
            if frame.oid()? as usize != count {
                return Err(Failure::Decoding("record field count changed"));
            }
            for (oid, c) in &mut self.children {
                if frame.oid()? != *oid {
                    return Err(Failure::Decoding("record attribute type changed"));
                }
                c.append(frame.value()?)?;
            }
            frame.finish()?;
        } else {
            let mut frame = text::Fields::new(data)?;
            for (i, (_, c)) in self.children.iter_mut().enumerate() {
                c.append(frame.next(i.wrapping_add(1) == count)?)?;
            }
            frame.finish()?;
        }
        self.valid.append_non_null();
        Ok(())
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        let len = self.valid.len();
        let children = self.children.iter_mut().map(|(_, c)| c.finish()).collect();
        Arc::new(
            StructArray::try_new_with_length(
                self.fields.clone(),
                children,
                self.valid.finish(),
                len,
            )
            .expect("one child slot per admitted record"),
        )
    }
}
