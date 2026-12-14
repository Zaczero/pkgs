mod decoder;
mod dynamic_table;
mod encoder;
mod field;
pub(crate) mod huffman;
mod static_table;

pub(crate) use crate::hpack::decoder::{Decoder, DecoderError};
pub(crate) use crate::hpack::encoder::Encoder;
pub(crate) use crate::hpack::field::{DecodeBlockError, HpackField};

/// Borrow an exact field name from the static table without retaining an index.
pub(crate) fn static_name(name: &[u8]) -> Option<bytes::Bytes> {
    static_table::field_index_entry(name).map(|field| static_table::name(field.index))
}
