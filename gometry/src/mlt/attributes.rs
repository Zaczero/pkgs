//! Infer one lossless column type over admitted feature cells, including nested lists and maps.
//! Keep integer signs until every row is known: a negative and a large uint have no common wire type.
use std::collections::{BTreeMap, HashMap};

use mlt_core::{
    FeatureWriter, LayerWriter, NestedKey, NestedKind, NestedValue, PropKind, PropValue,
    PropValueRef, PropertyKey,
};
use pyo3::exceptions::{PyOverflowError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyString, PyTuple};

use super::codec_error;
use crate::py::feature_views::{FeaturePropertyRows, property_snapshot};

#[derive(Default)]
enum Kind {
    #[default]
    Unknown,
    Scalar {
        kind: PropKind,
        negative: bool,
    },
    List(Box<Self>),
    Map(BTreeMap<String, Self>),
}
impl Kind {
    fn wire(&self) -> NestedKind {
        match self {
            // A column consisting exclusively of null list elements has no observable element type.
            Self::Unknown => NestedKind::Leaf(PropKind::Bool),
            Self::Scalar { kind, .. } => NestedKind::Leaf(*kind),
            Self::List(child) => NestedKind::list(child.wire()),
            Self::Map(fields) => NestedKind::map(fields.iter().map(|(k, c)| (k.clone(), c.wire()))),
        }
    }
    fn admit(
        &mut self,
        obj: &Bound<'_, PyAny>,
        row: usize,
        key: &str,
        depth: u8,
    ) -> PyResult<NestedValue> {
        if depth > 8 {
            return Err(PyTypeError::new_err(format!(
                "feature {row} property {key:?}: MLT supports eight nesting levels"
            )));
        }
        if obj.is_none() {
            return Ok(NestedValue::Leaf(PropValue::Bool(None)));
        }
        let conflict = || {
            PyTypeError::new_err(format!(
                "feature {row} property {key:?} has no lossless common MLT type"
            ))
        };
        if let Ok(items) = obj.cast::<PyTuple>() {
            if matches!(self, Self::Unknown) {
                *self = Self::List(Box::default());
            }
            let Self::List(child) = self else {
                return Err(conflict());
            };
            return Ok(NestedValue::List(Some(
                items
                    .iter()
                    .map(|item| child.admit(&item, row, key, depth.wrapping_add(1)))
                    .collect::<PyResult<_>>()?,
            )));
        }
        if let Ok(items) = obj.cast::<PyDict>() {
            if matches!(self, Self::Unknown) {
                *self = Self::Map(BTreeMap::new());
            }
            let Self::Map(fields) = self else {
                return Err(conflict());
            };
            let mut out = BTreeMap::new();
            for (name, item) in items.iter() {
                let name = name.cast::<PyString>()?.to_str()?;
                if item.is_none() {
                    return Err(PyTypeError::new_err(format!(
                        "feature {row} property {key:?}, key {name:?}: MLT maps cannot distinguish null from an absent key"
                    )));
                }
                let value = admit_map_field(fields, name, &item, row, key, depth.wrapping_add(1))?;
                out.insert(name.into(), value);
            }
            return Ok(NestedValue::Map(Some(out)));
        }
        let v = if obj.is_instance_of::<PyBool>() {
            PropValue::Bool(Some(obj.extract()?))
        } else if obj.is_instance_of::<PyInt>() {
            if let Ok(n) = obj.extract::<i64>() {
                PropValue::I64(Some(n))
            } else {
                PropValue::U64(Some(obj.extract::<u64>().map_err(|_| {
                    PyOverflowError::new_err(format!(
                        "feature {row} property {key:?} exceeds the 64-bit integer range"
                    ))
                })?))
            }
        } else if let Ok(f) = obj.cast::<PyFloat>() {
            PropValue::F64(Some(f.value()))
        } else if let Ok(s) = obj.cast::<PyString>() {
            PropValue::Str(Some(s.to_str()?.into()))
        } else {
            return Err(PyTypeError::new_err(format!(
                "feature {row} property {key:?} is not an MLT value"
            )));
        };
        let k = v.kind();
        let neg = matches!(v,PropValue::I64(Some(x)) if x<0);
        match self {
            Self::Unknown => {
                *self = Self::Scalar {
                    kind: k,
                    negative: neg,
                }
            },
            Self::Scalar { kind, negative } => {
                *negative |= neg;
                if *kind != k {
                    if matches!(
                        (*kind, k),
                        (PropKind::I64, PropKind::U64) | (PropKind::U64, PropKind::I64)
                    ) && !*negative
                    {
                        *kind = PropKind::U64;
                    } else {
                        return Err(conflict());
                    }
                }
            },
            Self::List(_) | Self::Map(_) => return Err(conflict()),
        }
        Ok(NestedValue::Leaf(v))
    }
}

/// Existing keys borrow their schema; only a successfully admitted new key needs an owned name.
fn admit_map_field(
    fields: &mut BTreeMap<String, Kind>,
    name: &str,
    item: &Bound<'_, PyAny>,
    row: usize,
    column: &str,
    depth: u8,
) -> PyResult<NestedValue> {
    if let Some(kind) = fields.get_mut(name) {
        return kind.admit(item, row, column, depth);
    }
    let mut kind = Kind::Unknown;
    let value = kind.admit(item, row, column, depth)?;
    fields.insert(name.to_owned(), kind);
    Ok(value)
}

/// Resolve untyped nulls and nonnegative signed integers now that the column's type is final.
fn normalize(value: &mut NestedValue, kind: &NestedKind) {
    if value.is_null() {
        *value = kind.null_value();
        return;
    }
    match (value, kind) {
        (NestedValue::Leaf(cell), NestedKind::Leaf(PropKind::U64)) => {
            let PropValue::I64(Some(x)) = *cell else {
                return;
            };
            *cell = PropValue::U64(Some(
                x.try_into()
                    .expect("column admitted only nonnegative integers"),
            ));
        },
        (NestedValue::List(Some(items)), NestedKind::List(child)) => {
            for item in items {
                normalize(item, child);
            }
        },
        (NestedValue::Map(Some(entries)), NestedKind::Map(fields)) => {
            for (key, entry) in entries {
                normalize(entry, fields.get(key.as_str()).expect("field was admitted"));
            }
        },
        _ => {},
    }
}
pub(super) struct Attributes {
    schema: Vec<(String, NestedKind)>,
    cells: Vec<(usize, NestedValue)>,
    lengths: Vec<usize>,
}
enum Key {
    Scalar(PropertyKey, PropKind),
    Nested(NestedKey),
}
pub(super) struct Bindings<'a> {
    schema: &'a [(String, NestedKind)],
    keys: Vec<Key>,
    cells: std::slice::IterMut<'a, (usize, NestedValue)>,
    lengths: std::vec::IntoIter<usize>,
}
impl Attributes {
    pub(super) fn admit(
        py: Python<'_>,
        rows: &FeaturePropertyRows,
        count: usize,
    ) -> PyResult<Self> {
        let mut cols: Vec<(String, Kind)> = Vec::new();
        let mut names = HashMap::<String, usize>::new();
        let mut cells = Vec::new();
        let mut lengths = Vec::with_capacity(count);
        for row in 0..count {
            crate::check_python_signals(py, row)?;
            let start = cells.len();
            rows.visit_values(py, row, |key, obj| {
                if obj.is_none() {
                    return Ok(());
                }
                let key = key.cast::<PyString>()?.to_str()?;
                let ix = if let Some(&ix) = names.get(key) {
                    ix
                } else {
                    let ix = cols.len();
                    cols.push((key.to_owned(), Kind::Unknown));
                    names.insert(key.to_owned(), ix);
                    ix
                };
                let (_, kind) = cols.get_mut(ix).expect("new or existing column");
                let obj = property_snapshot(obj)?;
                cells.push((ix, kind.admit(&obj, row, key, 1)?));
                Ok(())
            })?;
            lengths.push(cells.len().wrapping_sub(start));
        }
        Ok(Self {
            schema: cols
                .into_iter()
                .map(|(name, kind)| (name, kind.wire()))
                .collect(),
            cells,
            lengths,
        })
    }
    pub(super) fn bind<'a>(&'a mut self, layer: &mut LayerWriter<'a>) -> PyResult<Bindings<'a>> {
        let keys = self
            .schema
            .iter()
            .map(|(name, kind)| match kind {
                NestedKind::Leaf(k) => layer.add_property(name, *k).map(|key| Key::Scalar(key, *k)),
                NestedKind::List(_) | NestedKind::Map(_) => {
                    layer.add_nested(name, kind.clone()).map(Key::Nested)
                },
            })
            .collect::<Result<_, _>>()
            .map_err(|e| codec_error(&e))?;
        Ok(Bindings {
            schema: &self.schema,
            keys,
            cells: self.cells.iter_mut(),
            lengths: std::mem::take(&mut self.lengths).into_iter(),
        })
    }
}
impl<'a> Bindings<'a> {
    pub(super) fn row(&mut self, f: &mut FeatureWriter<'_, 'a>) -> PyResult<()> {
        let count = self.lengths.next().expect("one length per geometry");
        for (ix, v) in self.cells.by_ref().take(count) {
            match self.keys.get(*ix).expect("registered column") {
                Key::Scalar(key, kind) => {
                    let NestedValue::Leaf(v) = v else {
                        unreachable!("registered scalar")
                    };
                    let mut cell = v.value_ref().expect("present value");
                    if let PropValueRef::I64(n) = cell
                        && *kind == PropKind::U64
                    {
                        cell = PropValueRef::U64(n.try_into().expect("nonnegative column"));
                    }
                    f.property(*key, cell).map_err(|e| codec_error(&e))?;
                },
                Key::Nested(key) => {
                    let (_, kind) = self.schema.get(*ix).expect("registered kind");
                    // The writer borrows scalar strings but owns nested cells. Each
                    // binding visits its cell once, so move the entire tree out.
                    normalize(v, kind);
                    f.nested(*key, std::mem::replace(v, kind.null_value()))
                        .map_err(|e| codec_error(&e))?;
                },
            }
        }
        Ok(())
    }
}

pub(super) struct OwnedRows {
    keys: Vec<Key>,
    schema: Vec<(String, NestedKind)>,
    cells: std::vec::IntoIter<(usize, NestedValue)>,
    lengths: std::vec::IntoIter<usize>,
}
impl Attributes {
    /// A rich layer owns each row, so transfer (rather than copy) its strings and nested values.
    pub(super) fn into_rich(self, b: &mut mlt_core::TileLayerBuilder) -> PyResult<OwnedRows> {
        let keys = self
            .schema
            .iter()
            .map(|(name, kind)| match kind {
                NestedKind::Leaf(k) => b.add_property(name, *k).map(|key| Key::Scalar(key, *k)),
                NestedKind::List(_) | NestedKind::Map(_) => {
                    b.add_nested(name, kind.clone()).map(Key::Nested)
                },
            })
            .collect::<Result<_, _>>()
            .map_err(|e| codec_error(&e))?;
        Ok(OwnedRows {
            keys,
            schema: self.schema,
            cells: self.cells.into_iter(),
            lengths: self.lengths.into_iter(),
        })
    }
}
impl OwnedRows {
    pub(super) fn row(&mut self, f: &mut mlt_core::TileFeatureBuilder<'_>) -> PyResult<()> {
        let count = self.lengths.next().expect("one length per geometry");
        for (ix, mut value) in self.cells.by_ref().take(count) {
            let (_, kind) = self.schema.get(ix).expect("registered column");
            normalize(&mut value, kind);
            match self.keys.get(ix).expect("registered column") {
                Key::Scalar(key, _) => {
                    let NestedValue::Leaf(value) = value else {
                        unreachable!("registered scalar")
                    };
                    f.property(*key, value).map_err(|e| codec_error(&e))?;
                },
                Key::Nested(key) => {
                    f.nested(*key, value).map_err(|e| codec_error(&e))?;
                },
            }
        }
        Ok(())
    }
}
