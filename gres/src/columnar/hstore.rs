//! PostgreSQL hstore maps preserve nullable values and do not impose a stable key ordering.
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{Array as _, ArrayRef, LargeStringArray, MapArray, StringArray, StringViewArray};
use arrow_schema::{DataType, Field};

use crate::failure::Failure;
use crate::rows::hstore;
pub(super) fn field(name: &str) -> Field {
    Field::new_map(
        name,
        Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
        Field::new(Field::MAP_KEY_FIELD_DEFAULT_NAME, DataType::Utf8, false),
        Field::new(Field::MAP_VALUE_FIELD_DEFAULT_NAME, DataType::Utf8, true),
        false,
        true,
    )
}
pub(super) struct Builder(MapBuilder<StringBuilder, StringBuilder>);
impl Builder {
    pub(super) fn new() -> Self {
        Self(MapBuilder::new(
            None,
            StringBuilder::new(),
            StringBuilder::new(),
        ))
    }
    pub(super) fn append(&mut self, data: Option<&[u8]>, binary: bool) -> Result<(), Failure> {
        if let Some(data) = data {
            let mut put = |k: &str, v: Option<&str>| {
                self.0.keys().append_value(k);
                self.0.values().append_option(v);
                Ok(())
            };
            if binary {
                hstore::visit(data, put)?;
            } else {
                hstore::visit_text(data, &mut put)?;
            }
        }
        self.0
            .append(data.is_some())
            .map_err(|_| Failure::Decoding("hstore exceeds Arrow map offsets"))
    }
    pub(super) fn finish(&mut self) -> ArrayRef {
        Arc::new(self.0.finish())
    }
}
fn utf8(f: &Field) -> bool {
    matches!(
        f.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && f.metadata().is_empty()
}
pub(crate) fn accepts(f: &Field) -> bool {
    let DataType::Map(entries, _) = f.data_type() else {
        return false;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return false;
    };
    matches!(fields.as_ref(),[k,v] if utf8(k)&&utf8(v)) && entries.metadata().is_empty()
}
enum Strings<'a> {
    Small(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
}
impl<'a> Strings<'a> {
    fn new(a: &'a ArrayRef) -> Option<Self> {
        let a = a.as_any();
        a.downcast_ref()
            .map(Self::Small)
            .or_else(|| a.downcast_ref().map(Self::Large))
            .or_else(|| a.downcast_ref().map(Self::View))
    }
    fn get(&self, i: usize) -> Option<&'a str> {
        macro_rules! get {
            ($a:expr) => {
                (!$a.is_null(i)).then(|| $a.value(i))
            };
        }
        match self {
            Self::Small(a) => get!(a),
            Self::Large(a) => get!(a),
            Self::View(a) => get!(a),
        }
    }
}
pub(crate) struct Reader<'a> {
    map: &'a MapArray,
    keys: Strings<'a>,
    values: Strings<'a>,
}
impl<'a> Reader<'a> {
    pub(crate) fn new(arr: &'a ArrayRef) -> Option<Self> {
        let map = arr.as_any().downcast_ref::<MapArray>()?;
        Some(Self {
            map,
            keys: Strings::new(map.keys())?,
            values: Strings::new(map.values())?,
        })
    }
    pub(crate) fn write(&self, i: usize, mut put: impl FnMut(&[u8])) -> Result<(), Failure> {
        let &[lo, hi] = self
            .map
            .value_offsets()
            .get(i..)
            .and_then(|v| v.first_chunk::<2>())
            .expect("admitted map row");
        put(&hi.wrapping_sub(lo).to_be_bytes());
        let mut keys = HashSet::new();
        for j in lo as usize..hi as usize {
            let key = self
                .keys
                .get(j)
                .ok_or(Failure::Encoding("hstore key cannot be NULL"))?;
            if !keys.insert(key) {
                return Err(Failure::Encoding("duplicate hstore key"));
            }
            hstore::pair(key, self.values.get(j), &mut put)?;
        }
        Ok(())
    }
}
