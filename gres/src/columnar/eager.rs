//! Compact, validated columns for eager rows with ordinary Python scalar representations.
use super::*;
/// Size pages by input bytes as well as rows: unrelated large values should not remain
/// resident while Python projects their neighbors. A single row is never split or rejected.
pub(crate) struct Compact {
    columns: Vec<Column>,
    pages: Vec<Page>,
    rows: usize,
    bytes: usize,
}
/// Oversized rows own their scalar allocations individually, rather than retaining an Arrow builder for one value.
pub(crate) enum Page {
    Columns(usize, Vec<Finished>),
    Row(Vec<Option<crate::rows::Value>>),
}
// Keep row-codec eligibility, builder selection and projection tied to one table.
// Logical types such as numeric and date have different Arrow and Python semantics;
// they must remain on the ordinary row decoder.
macro_rules! primitive_columns {
    ($($pat:pat => $variant:ident($builder:ident, $array:ident)),+ $(,)?) => {
        /// Concrete arrays avoid a downcast on each projected cell.
        pub(crate) enum Finished { $($variant(arrow_array::$array)),+ }
        impl Finished {
            pub(crate) fn has_nulls(&self) -> bool {
                match self { $(Self::$variant(array) => array.null_count() != 0,)+ }
            }
            pub(crate) fn is_null(&self, row: usize) -> bool {
                match self { $(Self::$variant(array) => array.is_null(row),)+ }
            }
            pub(crate) fn value<'py>(&self, py: Python<'py>, row: usize) -> PyResult<Option<Bound<'py, PyAny>>> {
                use pyo3::IntoPyObjectExt as _;
                match self {
                    $(Self::$variant(array) => array.is_valid(row)
                        .then(|| array.value(row).into_bound_py_any(py)).transpose(),)+
                }
            }
        }
        fn builder(codec: Codec) -> Option<Column> {
            match codec {
                $($pat => Some(Column::$variant($builder::new())),)+
                _ => None,
            }
        }
        fn freeze(column: &mut Column) -> Finished {
            match column {
                $(Column::$variant(b) => Finished::$variant(b.finish()),)+
                _ => unreachable!("admitted primitive column"),
            }
        }
    }
}
primitive_columns! {
    Codec::Bool => Bool(BooleanBuilder, BooleanArray),
    Codec::Integer(Integer::I16) => Int2(Int16Builder, Int16Array),
    Codec::Integer(Integer::I32) => Int4(Int32Builder, Int32Array),
    Codec::Integer(Integer::I64) => Int8(Int64Builder, Int64Array),
    Codec::Integer(Integer::U32) => U32(UInt32Builder, UInt32Array),
    Codec::Integer(Integer::U64) => U64(UInt64Builder, UInt64Array),
    Codec::Float4 => Float4(Float32Builder, Float32Array),
    Codec::Float8 => Float8(Float64Builder, Float64Array),
    Codec::Text | Codec::Xml | Codec::Search(_) => Text(LargeStringBuilder, LargeStringArray),
    Codec::Bytea | Codec::Array(_) => Bytes(LargeBinaryBuilder, LargeBinaryArray),
}
impl Compact {
    pub(crate) fn new(codecs: &[Codec]) -> Option<Self> {
        if codecs.is_empty() {
            return None;
        }
        let columns = codecs.iter().copied().map(builder).collect::<Option<_>>()?;
        Some(Self {
            columns,
            pages: Vec::new(),
            rows: 0,
            bytes: 0,
        })
    }
    pub(crate) fn push(&mut self, codecs: &[Codec], data: &[u8]) -> Result<(), Failure> {
        const TARGET: usize = 1024 * 1024;
        if self.bytes.saturating_add(data.len()) > TARGET {
            self.flush();
        }
        if data.len() >= TARGET {
            let mut row = Vec::with_capacity(codecs.len());
            crate::rows::Layout::append_row(codecs, data, &mut row)?;
            self.pages.push(Page::Row(row));
            return Ok(());
        }
        append_columns(&mut self.columns, data)?;
        self.bytes = self.bytes.wrapping_add(data.len());
        self.rows = self.rows.wrapping_add(1);
        if self.rows == 4096 || self.bytes >= TARGET {
            self.flush();
        }
        Ok(())
    }
    fn flush(&mut self) {
        if self.rows == 0 {
            return;
        }
        let columns = self.columns.iter_mut().map(freeze).collect();
        self.pages.push(Page::Columns(self.rows, columns));
        self.rows = 0;
        self.bytes = 0;
    }
    pub(crate) fn finish(mut self) -> Vec<Page> {
        self.flush();
        self.pages
    }
}
