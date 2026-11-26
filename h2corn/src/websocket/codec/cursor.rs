use std::cmp::min;

use bytes::{Buf as _, Bytes, BytesMut};

use crate::inline_fifo::InlineFifo;
use crate::websocket::codec::mask::{MaskKey, MaskPhase, apply_websocket_mask_phase};

#[derive(Debug)]
enum BufferSegment {
    Mutable(BytesMut),
    Shared(Bytes),
}

impl BufferSegment {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mutable(buf) => buf.as_ref(),
            Self::Shared(bytes) => bytes.as_ref(),
        }
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    fn advance(&mut self, cnt: usize) {
        match self {
            Self::Mutable(buf) => buf.advance(cnt),
            Self::Shared(bytes) => bytes.advance(cnt),
        }
    }

    #[cfg(test)]
    fn unmasks_in_place(&self) -> bool {
        match self {
            Self::Mutable(_) => true,
            Self::Shared(bytes) => bytes.is_unique(),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct SegmentCursor<const N: usize> {
    segments: InlineFifo<BufferSegment, N>,
    len: usize,
}

impl<const N: usize> SegmentCursor<N> {
    pub(super) const fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(super) fn front_unmasks_in_place(&self) -> Option<bool> {
        self.segments.front().map(BufferSegment::unmasks_in_place)
    }

    pub(super) fn push(&mut self, segment: Bytes) {
        if segment.is_empty() {
            return;
        }

        self.len = self
            .len
            .checked_add(segment.len())
            .expect("buffered transport length fits usize");
        self.segments.push_back(BufferSegment::Shared(segment));
    }

    pub(super) fn push_mutable(&mut self, segment: BytesMut) {
        if segment.is_empty() {
            return;
        }

        self.len = self
            .len
            .checked_add(segment.len())
            .expect("buffered transport length fits usize");
        self.segments.push_back(BufferSegment::Mutable(segment));
    }

    pub(super) fn peek_prefix(&self, len: usize, out: &mut [u8]) {
        debug_assert!(len <= self.len);
        debug_assert!(len <= out.len());

        let mut remaining = out.get_mut(..len).expect("prefix fits destination");
        for segment in self.segments.iter() {
            let slice = segment.as_slice();
            let count = min(slice.len(), remaining.len());
            let (destination, rest) = remaining.split_at_mut(count);
            destination.copy_from_slice(slice.get(..count).expect("prefix fits segment"));
            remaining = rest;
            if remaining.is_empty() {
                return;
            }
        }

        debug_assert!(remaining.is_empty());
    }

    pub(super) fn skip(&mut self, mut len: usize) {
        debug_assert!(len <= self.len);
        self.len = self
            .len
            .checked_sub(len)
            .expect("consumed prefix is buffered");

        while len != 0 {
            let available = {
                let front = self
                    .segments
                    .front_mut()
                    .expect("segmented websocket input remains available while consuming");
                if len < front.len() {
                    front.advance(len);
                    return;
                }
                front.len()
            };

            len = len
                .checked_sub(available)
                .expect("whole segment fits consumed prefix");
            self.segments.pop_front();
        }
    }

    /// Consume one available masked region. Callers retain the returned mask
    /// phase across regions, so compressed input can be inflated and released
    /// one transport segment at a time instead of materializing a whole frame.
    pub(super) fn take_masked_chunk(
        &mut self,
        len: usize,
        key: MaskKey,
        phase: MaskPhase,
    ) -> (BytesMut, MaskPhase) {
        debug_assert!(len <= self.len);

        // A mutable segment (including one carved from a rolling read buffer
        // via `BytesMut::split()`) owns disjoint writable storage even when
        // multiple frames arrived in one read, so every frame unmasks in place
        // without copying.
        if let Some(BufferSegment::Mutable(front)) = self.segments.front_mut()
            && front.len() >= len
        {
            let mut payload = if front.len() == len {
                let Some(BufferSegment::Mutable(segment)) = self.segments.pop_front() else {
                    unreachable!("mutable payload segment is present");
                };
                segment
            } else {
                front.split_to(len)
            };
            self.len = self
                .len
                .checked_sub(len)
                .expect("mutable payload is buffered");
            let phase = apply_websocket_mask_phase(payload.as_mut(), key, phase);
            return (payload, phase);
        }

        // A shared `Bytes` segment can still unmask in place when it holds a
        // complete frame and no other handle shares its allocation.
        if let Some(BufferSegment::Shared(segment)) = self.segments.front()
            && segment.len() == len
            && segment.is_unique()
        {
            let Some(BufferSegment::Shared(segment)) = self.segments.pop_front() else {
                unreachable!("unique payload segment is present");
            };
            let mut payload = segment
                .try_into_mut()
                .expect("uniquely owned Bytes converts without copying");
            self.len = self
                .len
                .checked_sub(len)
                .expect("unique payload is buffered");
            let phase = apply_websocket_mask_phase(payload.as_mut(), key, phase);
            return (payload, phase);
        }

        let mut out = BytesMut::with_capacity(len);
        let mut remaining = len;
        let mut phase = phase;
        self.len = self
            .len
            .checked_sub(len)
            .expect("masked payload is buffered");
        while remaining != 0 {
            let front = self
                .segments
                .front_mut()
                .expect("segmented websocket input remains available while draining");
            let take = min(front.len(), remaining);
            let start = out.len();
            out.extend_from_slice(
                front
                    .as_slice()
                    .get(..take)
                    .expect("chunk fits front segment"),
            );
            front.advance(take);
            let consumed_front = front.is_empty();
            phase = apply_websocket_mask_phase(
                out.get_mut(start..)
                    .expect("appended chunk starts within output"),
                key,
                phase,
            );
            remaining = remaining
                .checked_sub(take)
                .expect("copied chunk fits remaining payload");
            if consumed_front {
                self.segments.pop_front();
            }
        }
        (out, phase)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{MaskKey, MaskPhase, SegmentCursor};

    #[test]
    fn complete_unique_segment_is_unmasked_in_place() {
        let mask = [1_u8, 2, 3, 4];
        let prefix_len = 6;
        let mut wire = vec![0xAA; prefix_len];
        wire.extend(
            b"payload"
                .iter()
                .enumerate()
                .map(|(index, byte)| byte ^ mask[index & 3]),
        );
        let segment = Bytes::from(wire);
        let payload_ptr = segment[prefix_len..].as_ptr();
        let mut cursor = SegmentCursor::<2>::default();
        cursor.push(segment);
        cursor.skip(prefix_len);

        let (payload, _) = cursor.take_masked_chunk(7, MaskKey::new(mask), MaskPhase::First);

        assert_eq!(payload.as_ref(), b"payload");
        assert_eq!(
            payload.as_ptr(),
            payload_ptr,
            "payload allocation was copied"
        );
        assert_eq!(cursor.len(), 0);
    }

    #[test]
    fn shared_segment_falls_back_without_mutating_another_owner() {
        let mask = [1_u8, 2, 3, 4];
        let masked = b"payload"
            .iter()
            .enumerate()
            .map(|(index, byte)| byte ^ mask[index & 3])
            .collect::<Vec<_>>();
        let segment = Bytes::from(masked);
        let other_owner = segment.clone();
        let mut cursor = SegmentCursor::<2>::default();
        cursor.push(segment);

        let (payload, _) = cursor.take_masked_chunk(7, MaskKey::new(mask), MaskPhase::First);

        assert_eq!(payload.as_ref(), b"payload");
        assert_ne!(other_owner.as_ref(), b"payload");
    }

    #[test]
    fn coalesced_mutable_segments_unmask_every_frame_in_place() {
        let mask = [1_u8, 2, 3, 4];
        let mut read_slab = bytes::BytesMut::with_capacity(128);
        read_slab.extend_from_slice(&[0xAA; 6]);
        read_slab.extend(b"first".iter().enumerate().map(|(i, b)| b ^ mask[i & 3]));
        read_slab.extend_from_slice(&[0xBB; 6]);
        read_slab.extend(b"second".iter().enumerate().map(|(i, b)| b ^ mask[i & 3]));
        let first_ptr = read_slab.get(6..11).unwrap().as_ptr();
        let second_ptr = read_slab.get(17..23).unwrap().as_ptr();

        let mut cursor = SegmentCursor::<2>::default();
        cursor.push_mutable(read_slab.split());
        // The rolling read slab still shares the underlying backing allocation.
        assert!(read_slab.capacity() > 0);

        cursor.skip(6);
        let (first, _) = cursor.take_masked_chunk(5, MaskKey::new(mask), MaskPhase::First);
        assert_eq!(first.as_ref(), b"first");
        assert_eq!(first.as_ptr(), first_ptr, "first frame copied");

        cursor.skip(6);
        let (second, _) = cursor.take_masked_chunk(6, MaskKey::new(mask), MaskPhase::First);
        assert_eq!(second.as_ref(), b"second");
        assert_eq!(second.as_ptr(), second_ptr, "second frame copied");
        assert_eq!(cursor.len(), 0);
    }
}
