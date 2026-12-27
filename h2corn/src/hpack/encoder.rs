use bytes::{BufMut as _, BytesMut};

use crate::h2::frame::DEFAULT_HEADER_TABLE_SIZE;
use crate::hpack::dynamic_table::DynamicBuffer;
use crate::hpack::static_table::{self, StaticFieldEntry};
use crate::hpack::{HpackField, huffman};
use crate::http::types::{ResponseHeaderKind, ResponseHeaderName};

#[derive(Debug)]
pub(crate) struct Encoder {
    table: DynamicBuffer,
    committed_max_size: usize,
    current_max_size: usize,
    pending_floor: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LiteralMode {
    IncrementalIndexing,
    WithoutIndexing,
    NeverIndexed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LiteralName<'a> {
    Indexed(usize),
    Literal(&'a [u8]),
}

impl Encoder {
    pub(crate) const fn new() -> Self {
        Self::with_max_size(DEFAULT_HEADER_TABLE_SIZE)
    }

    const fn with_max_size(max_size: usize) -> Self {
        Self {
            table: DynamicBuffer::new(max_size),
            committed_max_size: max_size,
            current_max_size: max_size,
            pending_floor: None,
        }
    }

    pub(crate) fn update_max_size(&mut self, size: usize) {
        if size == self.current_max_size {
            return;
        }

        self.current_max_size = size;
        self.table.set_max_size(size);
        // The floor survives a return to the committed size. RFC 7541 §4.2
        // requires the *smallest* maximum seen between two blocks to be
        // signalled before the final one, so `4096 -> 0 -> 4096` still owes
        // the peer a `0` update even though nothing appears to have changed.
        self.pending_floor = Some(self.pending_floor.unwrap_or(size).min(size));
    }

    #[cfg(test)]
    pub(crate) const fn max_size(&self) -> usize {
        self.current_max_size
    }

    #[cfg(test)]
    pub(crate) fn table_size(&self) -> usize {
        self.table.live().map(HpackField::table_size).sum()
    }

    #[cfg(test)]
    pub(crate) fn table_len(&self) -> usize {
        self.table.live().len()
    }

    pub(crate) fn begin_block(&mut self, dst: &mut BytesMut) {
        let floor = self
            .pending_floor
            .filter(|floor| *floor < self.committed_max_size && *floor < self.current_max_size);
        if floor.is_none() && self.current_max_size == self.committed_max_size {
            self.pending_floor = None;
            return;
        }

        if let Some(floor) = floor {
            encode_int(floor, 5, 0x20, dst);
        }

        encode_int(self.current_max_size, 5, 0x20, dst);
        self.committed_max_size = self.current_max_size;
        self.pending_floor = None;
    }

    fn encode_indexed(&self, index: usize, dst: &mut BytesMut) {
        encode_int(index, 7, 0x80, dst);
    }

    pub(crate) fn encode_indexed_name_bytes(&self, index: usize, value: &[u8], dst: &mut BytesMut) {
        encode_literal(
            LiteralName::Indexed(index),
            value,
            LiteralMode::WithoutIndexing,
            dst,
        );
    }

    pub(crate) fn encode_response_field(
        &mut self,
        name: &ResponseHeaderName,
        value: &[u8],
        dst: &mut BytesMut,
    ) {
        let static_name = match name.kind() {
            ResponseHeaderKind::ContentLength => Some(static_table::CONTENT_LENGTH),
            ResponseHeaderKind::Date => Some(static_table::DATE),
            ResponseHeaderKind::Server => Some(static_table::SERVER),
            ResponseHeaderKind::Connection
            | ResponseHeaderKind::Other
            | ResponseHeaderKind::TransferEncoding => {
                static_table::field_index_entry(name.as_bytes())
            },
        };
        self.encode_field_with_static(name.as_bytes(), value, static_name, dst);
    }

    pub(crate) fn encode_field_bytes(&mut self, name: &[u8], value: &[u8], dst: &mut BytesMut) {
        let static_name = static_table::field_index_entry(name);
        self.encode_field_with_static(name, value, static_name, dst);
    }

    fn encode_field_with_static(
        &mut self,
        name: &[u8],
        value: &[u8],
        static_name: Option<StaticFieldEntry>,
        dst: &mut BytesMut,
    ) {
        if let Some(entry) = static_name {
            if entry.exact_value == value {
                self.encode_indexed(entry.index, dst);
                return;
            }
            if entry.skip_value_index || entry.never_index {
                let mode = if entry.never_index {
                    LiteralMode::NeverIndexed
                } else {
                    LiteralMode::WithoutIndexing
                };
                encode_literal(LiteralName::Indexed(entry.index), value, mode, dst);
                return;
            }
        }
        let (exact_index, dynamic_name_index) = find_dynamic(&self.table, name, value);
        if let Some(index) = exact_index {
            self.encode_indexed(index, dst);
            return;
        }

        let literal_name = static_name
            .map(|entry| entry.index)
            .or(dynamic_name_index)
            .map_or(LiteralName::Literal(name), LiteralName::Indexed);

        if should_index_header(static_name, name.len(), value.len(), self.current_max_size) {
            encode_literal(literal_name, value, LiteralMode::IncrementalIndexing, dst);
            let field = HpackField::copy_from_slices(name, value);
            let size = field.table_size();
            self.table.insert(size, || field);
            return;
        }

        let mode = if static_name.is_some_and(|entry| entry.never_index) {
            LiteralMode::NeverIndexed
        } else {
            LiteralMode::WithoutIndexing
        };
        encode_literal(literal_name, value, mode, dst);
    }
}

impl Default for Encoder {
    fn default() -> Self {
        Self::new()
    }
}

fn find_dynamic(
    table: &DynamicBuffer,
    name: &[u8],
    value: &[u8],
) -> (Option<usize>, Option<usize>) {
    let mut name_index = None;
    for (offset, entry) in table.live().rev().enumerate() {
        if entry.name() != name {
            continue;
        }
        let index = static_table::DYNAMIC_INDEX_OFFSET
            .checked_add(offset)
            .expect("retained dynamic entries fit HPACK indices");
        if entry.value() == value {
            return (Some(index), Some(index));
        }
        if name_index.is_none() {
            name_index = Some(index);
        }
    }
    (None, name_index)
}

fn should_index_header(
    static_name: Option<StaticFieldEntry>,
    name_len: usize,
    value_len: usize,
    max_size: usize,
) -> bool {
    if max_size == 0 || static_name.is_some_and(|entry| entry.skip_value_index || entry.never_index)
    {
        return false;
    }

    let Some(size) = name_len
        .checked_add(value_len)
        .and_then(|size| size.checked_add(32))
    else {
        return false;
    };
    size <= max_size
        .checked_sub(max_size.div_ceil(4))
        .expect("one quarter does not exceed the table capacity")
}

fn encode_literal(name: LiteralName<'_>, value: &[u8], mode: LiteralMode, dst: &mut BytesMut) {
    let (prefix_bits, prefix_mask) = match mode {
        LiteralMode::IncrementalIndexing => (6, 0x40),
        LiteralMode::WithoutIndexing => (4, 0x00),
        LiteralMode::NeverIndexed => (4, 0x10),
    };
    match name {
        LiteralName::Indexed(name_index) => encode_int(name_index, prefix_bits, prefix_mask, dst),
        LiteralName::Literal(name) => {
            dst.extend_from_slice(&[prefix_mask]);
            encode_string(name, dst);
        },
    }

    encode_string(value, dst);
}

fn encode_string(value: &[u8], dst: &mut BytesMut) {
    if value.is_empty() {
        dst.extend_from_slice(&[0]);
        return;
    }
    if value.len() < 3 {
        encode_int(value.len(), 7, 0x00, dst);
        dst.extend_from_slice(value);
        return;
    }

    let encoding = huffman::Encoding::new(value);
    if encoding.len() < value.len() {
        encode_int(encoding.len(), 7, 0x80, dst);
        encoding.append_to(dst);
        return;
    }

    encode_int(value.len(), 7, 0x00, dst);
    dst.extend_from_slice(value);
}

fn encode_int(value: usize, prefix: u8, mask: u8, dst: &mut BytesMut) {
    debug_assert!((1..=8).contains(&prefix));
    let max_prefix = (1_usize << usize::from(prefix))
        .checked_sub(1)
        .expect("positive prefix width");
    if value < max_prefix {
        dst.put_u8((value as u8) | mask);
        return;
    }

    dst.put_u8((max_prefix as u8) | mask);
    let mut remaining = value
        .checked_sub(max_prefix)
        .expect("extended integer reaches prefix");
    while remaining >= 128 {
        dst.put_u8(((remaining & 0x7F) as u8) | 0x80);
        remaining >>= 7;
    }
    dst.put_u8(remaining as u8);
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn integers_append_across_the_prefix_boundary() {
        let mut dst = BytesMut::new();
        encode_int(14, 4, 0x10, &mut dst);
        encode_int(15, 4, 0x10, &mut dst);
        encode_int(28, 4, 0, &mut dst); // Content-Length
        encode_int(1337, 5, 0, &mut dst); // RFC 7541 Appendix C.1.2
        assert_eq!(&dst[..], &[0x1E, 0x1F, 0, 0x0F, 0x0D, 0x1F, 0x9A, 0x0A]);
    }

    #[test]
    fn string_uses_huffman_only_when_shorter() {
        for (value, expected) in [
            (&b""[..], &b"\x00"[..]),
            (&b"00"[..], &b"\x0200"[..]),
            (&b"ABC"[..], &b"\x03ABC"[..]),
            (&b"\xff\xff\xff"[..], &b"\x03\xff\xff\xff"[..]),
            (&b"000"[..], &b"\x82\x00\x01"[..]),
        ] {
            let mut dst = BytesMut::new();
            encode_string(value, &mut dst);
            assert_eq!(&dst[..], expected);
        }
    }

    #[test]
    fn repeated_header_uses_dynamic_table_index() {
        let mut encoder = Encoder::new();
        let mut dst = BytesMut::new();

        encoder.begin_block(&mut dst);
        encoder.encode_field_bytes(b"x-h2corn-test", b"value", &mut dst);
        assert!(!dst.is_empty());

        dst.clear();
        encoder.begin_block(&mut dst);
        encoder.encode_field_bytes(b"x-h2corn-test", b"value", &mut dst);
        assert_eq!(&dst[..], &[0xBE]);
    }

    #[test]
    fn skipped_static_header_is_not_dynamic_indexed() {
        let mut encoder = Encoder::new();
        let mut dst = BytesMut::new();

        encoder.begin_block(&mut dst);
        encoder.encode_field_bytes(b"content-length", b"7", &mut dst);
        assert_eq!(&dst[..], &[0x0F, 13, 1, b'7']);

        dst.clear();
        encoder.begin_block(&mut dst);
        encoder.encode_field_bytes(b"content-length", b"7", &mut dst);
        assert_eq!(&dst[..], &[0x0F, 13, 1, b'7']);
    }

    #[test]
    fn size_update_is_emitted_before_next_block() {
        let mut encoder = Encoder::new();
        let mut dst = BytesMut::new();

        encoder.update_max_size(0);
        encoder.begin_block(&mut dst);

        assert_eq!(&dst[..], &[0x20]);
    }

    /// RFC 7541 §4.2: when the limit changes more than once between blocks,
    /// the smallest intervening maximum is signalled first and the final one
    /// second — even when the final value is the one already committed, which
    /// makes the sequence look like a no-op from the encoder's own state.
    #[test]
    fn size_update_signals_the_floor_when_the_limit_returns_to_its_committed_value() {
        let mut encoder = Encoder::new();
        let mut dst = BytesMut::new();

        encoder.update_max_size(128);
        encoder.update_max_size(DEFAULT_HEADER_TABLE_SIZE);
        encoder.begin_block(&mut dst);

        let mut expected = BytesMut::new();
        encode_int(128, 5, 0x20, &mut expected);
        encode_int(DEFAULT_HEADER_TABLE_SIZE, 5, 0x20, &mut expected);
        assert_eq!(&dst[..], &expected[..]);
    }

    /// A limit that never moves owes the peer nothing.
    #[test]
    fn unchanged_limit_emits_no_size_update() {
        let mut encoder = Encoder::new();
        let mut dst = BytesMut::new();

        encoder.update_max_size(DEFAULT_HEADER_TABLE_SIZE);
        encoder.begin_block(&mut dst);

        assert!(dst.is_empty());
    }

    /// Never-indexed static fields must stay never-indexed on the wire.
    #[test]
    fn never_indexed_authorization_is_not_dynamic_indexed() {
        let mut encoder = Encoder::new();
        let mut dst = BytesMut::new();

        encoder.begin_block(&mut dst);
        encoder.encode_field_bytes(b"authorization", b"Bearer x", &mut dst);
        let first = dst.clone();
        assert!(!first.is_empty());
        // NeverIndexed prefix for static index 23: 0x10 | name encoding
        assert_eq!(first[0] & 0xF0, 0x10);

        dst.clear();
        encoder.begin_block(&mut dst);
        encoder.encode_field_bytes(b"authorization", b"Bearer x", &mut dst);
        assert_eq!(dst, first);
    }
}
