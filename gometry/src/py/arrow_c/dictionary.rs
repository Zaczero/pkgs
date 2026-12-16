//! Share equal physical dictionary labels, never remap local codes.

use std::hash::{Hash, Hasher};

use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType};

use crate::collections::HashMap;

/// The exact array representation, including unused values and null bits.
/// Arrow's logical equality can ignore physical differences. Pickle can key
/// by buffer identity; snapshots of a reusable producer must compare bytes.
#[derive(Eq, Hash, PartialEq)]
pub(super) struct LabelKey<B> {
    len: usize,
    offset: usize,
    nulls: Option<(B, usize, usize)>,
    buffers: Vec<B>,
    children: Vec<Self>,
}

impl<B> LabelKey<B> {
    pub(super) fn new(data: &ArrayData, key: fn(&Buffer) -> B) -> Self {
        Self {
            len: data.len(),
            offset: data.offset(),
            nulls: data.nulls().map(|nulls| {
                let bits = nulls.inner();
                (key(bits.inner()), bits.offset(), bits.len())
            }),
            buffers: data.buffers().iter().map(key).collect(),
            children: data
                .child_data()
                .iter()
                .map(|child| Self::new(child, key))
                .collect(),
        }
    }
}

#[derive(Eq, PartialEq)]
struct Bytes(Buffer);

impl Hash for Bytes {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.as_slice().hash(state);
    }
}

/// A field can have dictionary leaves of different types. Only intern the
/// validated, owned labels, not producer addresses or the parent indices.
#[derive(Default)]
pub(super) struct Dictionaries(HashMap<(DataType, LabelKey<Bytes>), ArrayData>);

impl Dictionaries {
    pub(super) fn share(&mut self, data: ArrayData) -> Result<ArrayData, ArrowError> {
        if !has_dictionary(&data) {
            return Ok(data);
        }
        let (dtype, len, nulls, offset, buffers, children) = data.into_parts();
        let mut builder = ArrayData::builder(dtype.clone())
            .len(len)
            .offset(offset)
            .nulls(nulls)
            .buffers(buffers);
        for child in children {
            let mut child = self.share(child)?;
            if matches!(dtype, DataType::Dictionary(..)) {
                let key = LabelKey::new(&child, |buffer| Bytes(buffer.clone()));
                child = self
                    .0
                    .entry((child.data_type().clone(), key))
                    .or_insert(child)
                    .clone();
            }
            builder = builder.add_child_data(child);
        }
        builder.build()
    }
}

fn has_dictionary(data: &ArrayData) -> bool {
    matches!(data.data_type(), DataType::Dictionary(..))
        || data.child_data().iter().any(has_dictionary)
}
