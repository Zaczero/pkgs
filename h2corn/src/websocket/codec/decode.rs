use std::mem;
use std::num::NonZeroUsize;

use bytes::{Bytes, BytesMut};

use crate::error::WebSocketProtocolError;
use crate::http::types::BytesStr;
use crate::websocket::codec::cursor::SegmentCursor;
use crate::websocket::codec::frame::{decode_control_frame, parse_frame_header};
use crate::websocket::codec::mask::{MaskKey, MaskPhase};
use crate::websocket::codec::{DataOpcode, DecodedFrame, FrameOpcode, wire};
use crate::websocket::deflate::PerMessageDeflateMode;

#[derive(Debug, Default)]
pub(crate) struct WebSocketCodec {
    segmented: SegmentCursor<{ wire::SEGMENT_INLINE_CAPACITY }>,
    fragmented: FragmentState,
    current: Option<CurrentFrame>,
    max_message_size: Option<NonZeroUsize>,
}

#[derive(Debug)]
struct CurrentFrame {
    fin: bool,
    compressed: bool,
    opcode: FrameOpcode,
    mask: MaskKey,
    remaining: usize,
    mask_phase: MaskPhase,
    payload: BytesMut,
}

#[derive(Debug, Default, Eq, PartialEq)]
enum FragmentState {
    #[default]
    Idle,
    Plain {
        opcode: DataOpcode,
        data: BytesMut,
    },
    Compressed {
        opcode: DataOpcode,
    },
}

impl WebSocketCodec {
    pub(crate) fn with_options(max_message_size: Option<NonZeroUsize>) -> Self {
        Self {
            segmented: SegmentCursor::default(),
            fragmented: FragmentState::Idle,
            current: None,
            max_message_size,
        }
    }

    /// Whether the oldest buffered segment can be unmasked in place instead of
    /// copied. Mutable segments carved via `BytesMut::split()` always qualify,
    /// as do uniquely owned `Bytes` segments.
    #[cfg(test)]
    pub(crate) fn front_segment_unmasks_in_place(&self) -> Option<bool> {
        self.segmented.front_unmasks_in_place()
    }

    pub(crate) fn push_segment(&mut self, segment: Bytes) {
        self.segmented.push(segment);
    }

    pub(crate) fn push_mutable_segment(&mut self, segment: BytesMut) {
        self.segmented.push_mutable(segment);
    }

    pub(in crate::websocket) const fn buffered_len(&self) -> usize {
        self.segmented.len()
    }

    /// Once the local Close is on the wire, RFC 6455 §5.5 still requires a
    /// Pong until the peer replies. Preserve framing (even mid-mask or mid-
    /// fragment) but release unfinished messages; no more data reaches ASGI.
    pub(in crate::websocket) fn discard_message(&mut self) {
        if let FragmentState::Plain { data, .. } = &mut self.fragmented {
            *data = BytesMut::new();
        }
        if let Some(frame) = &mut self.current
            && matches!(
                frame.opcode,
                FrameOpcode::Data(_) | FrameOpcode::Continuation
            )
        {
            frame.payload = BytesMut::new();
        }
    }

    /// The caller bounds wire bytes and time. Skip data in place, without
    /// unmasking, inflating or assembling it. Only control payloads (≤125 B)
    /// need decoding, including the prefix of a control already in progress.
    pub(in crate::websocket) fn next_closing_control<M: PerMessageDeflateMode>(
        &mut self,
    ) -> Result<Option<DecodedFrame>, WebSocketProtocolError> {
        loop {
            self.start_current_frame::<M>(None)?;
            let Some(frame) = &mut self.current else {
                return Ok(None);
            };
            match frame.opcode {
                FrameOpcode::Close | FrameOpcode::Ping => {
                    // A control may have been partly consumed by read_frame.
                    // Leave the rest buffered until we have the whole suffix.
                    if self.segmented.len() < frame.remaining {
                        return Ok(None);
                    }
                    let mut frame = self.current.take().expect("control frame is present");
                    if frame.remaining != 0 {
                        let (suffix, _) = self.segmented.take_masked_chunk(
                            frame.remaining,
                            frame.mask,
                            frame.mask_phase,
                        );
                        frame.payload.unsplit(suffix);
                    }
                    return decode_control_frame(frame.opcode, frame.payload.freeze()).map(Some);
                },
                FrameOpcode::Data(_) | FrameOpcode::Continuation | FrameOpcode::Pong => {
                    let take = frame.remaining.min(self.segmented.len());
                    self.segmented.skip(take);
                    frame.remaining = frame
                        .remaining
                        .checked_sub(take)
                        .expect("skip fits payload");
                    if frame.remaining != 0 {
                        return Ok(None);
                    }
                    if frame.fin && frame.opcode == FrameOpcode::Continuation {
                        self.fragmented = FragmentState::Idle;
                    }
                    self.current = None;
                },
            }
        }
    }

    /// Return the next message or control frame. `None` means more input is needed.
    pub(crate) fn decode_next_with_inflater<M: PerMessageDeflateMode>(
        &mut self,
        inflater: &mut M::Inflater,
    ) -> Result<Option<DecodedFrame>, WebSocketProtocolError> {
        let max_message_size = self.max_message_size.map(NonZeroUsize::get);
        // Even an empty fragment consumes a wire header. Keep going through
        // non-final fragments: the peer may already be waiting for our reply.
        while let Some(frame) = self.read_frame::<M>(inflater, max_message_size)? {
            if let Some(decoded) =
                self.finish_current_frame::<M>(inflater, frame, max_message_size)?
            {
                return Ok(Some(decoded));
            }
        }
        Ok(None)
    }

    fn read_frame<M: PerMessageDeflateMode>(
        &mut self,
        inflater: &mut M::Inflater,
        max_message_size: Option<usize>,
    ) -> Result<Option<CurrentFrame>, WebSocketProtocolError> {
        self.start_current_frame::<M>(max_message_size)?;
        let Some(mut current) = self.current.take() else {
            return Ok(None);
        };

        while current.remaining != 0 && self.segmented.len() != 0 {
            let take = current.remaining.min(self.segmented.len());
            let (chunk, phase) =
                self.segmented
                    .take_masked_chunk(take, current.mask, current.mask_phase);
            current.mask_phase = phase;
            current.remaining = current
                .remaining
                .checked_sub(chunk.len())
                .expect("transport chunk fits remaining frame payload");

            if self.current_frame_is_compressed(&current) {
                if let Err(error) = M::push_decompress(inflater, chunk.as_ref(), max_message_size) {
                    // The close handshake still has to find the peer's Close,
                    // so keep the unread rest of this frame accounted for.
                    self.current = Some(current);
                    return Err(error);
                }
            } else {
                current.payload.unsplit(chunk);
            }
        }

        if current.remaining != 0 {
            self.current = Some(current);
            return Ok(None);
        }
        Ok(Some(current))
    }

    fn start_current_frame<M: PerMessageDeflateMode>(
        &mut self,
        max_message_size: Option<usize>,
    ) -> Result<(), WebSocketProtocolError> {
        if self.current.is_some() || self.segmented.len() < 2 {
            return Ok(());
        }

        let prefix_len = self.segmented.len().min(wire::CLIENT_FRAME_PREFIX_MAX_LEN);
        let mut prefix = [0_u8; wire::CLIENT_FRAME_PREFIX_MAX_LEN];
        let prefix = prefix
            .get_mut(..prefix_len)
            .expect("prefix length is bounded by its buffer");
        self.segmented.peek_prefix(prefix_len, prefix);
        let Some(header) = parse_frame_header::<M>(prefix)? else {
            return Ok(());
        };
        self.validate_frame_header_state(&header, max_message_size)?;

        let mask_end = header
            .header_len
            .checked_add(wire::CLIENT_MASK_LEN)
            .expect("fixed frame prefix fits usize");
        if self.segmented.len() < mask_end {
            return Ok(());
        }
        let Some(&mask) = prefix
            .array_windows::<{ wire::CLIENT_MASK_LEN }>()
            .nth(header.header_len)
        else {
            return Ok(());
        };
        self.segmented.skip(mask_end);

        if let FrameOpcode::Data(opcode) = header.opcode
            && !header.fin
        {
            self.fragmented = if header.compressed {
                FragmentState::Compressed { opcode }
            } else {
                FragmentState::Plain {
                    opcode,
                    data: BytesMut::new(),
                }
            };
        }
        self.current = Some(CurrentFrame {
            fin: header.fin,
            compressed: header.compressed,
            opcode: header.opcode,
            mask: MaskKey::new(mask),
            remaining: header.payload_len,
            mask_phase: MaskPhase::First,
            payload: BytesMut::new(),
        });
        Ok(())
    }

    fn validate_frame_header_state(
        &self,
        header: &super::frame::ParsedFrameHeader,
        max_message_size: Option<usize>,
    ) -> Result<(), WebSocketProtocolError> {
        match header.opcode {
            FrameOpcode::Data(_) => {
                if self.fragmented != FragmentState::Idle {
                    return Err(WebSocketProtocolError::DataBeforeFragmentCompletion);
                }
                if !header.compressed {
                    Self::ensure_message_size(header.payload_len, max_message_size)?;
                }
            },
            FrameOpcode::Continuation => {
                if header.compressed {
                    return Err(WebSocketProtocolError::CompressedContinuationFrame);
                }
                match &self.fragmented {
                    FragmentState::Idle => {
                        return Err(WebSocketProtocolError::UnexpectedContinuationFrame);
                    },
                    FragmentState::Plain { data, .. } => {
                        Self::ensure_message_size(
                            data.len()
                                .checked_add(header.payload_len)
                                .ok_or(WebSocketProtocolError::MessageTooLarge)?,
                            max_message_size,
                        )?;
                    },
                    FragmentState::Compressed { .. } => {},
                }
            },
            FrameOpcode::Close | FrameOpcode::Ping | FrameOpcode::Pong => {
                if header.compressed {
                    return Err(WebSocketProtocolError::CompressedControlFrame);
                }
            },
        }
        Ok(())
    }

    const fn current_frame_is_compressed(&self, frame: &CurrentFrame) -> bool {
        frame.compressed
            || matches!(
                (&self.fragmented, frame.opcode),
                (FragmentState::Compressed { .. }, FrameOpcode::Continuation)
            )
    }

    fn finish_current_frame<M: PerMessageDeflateMode>(
        &mut self,
        inflater: &mut M::Inflater,
        frame: CurrentFrame,
        max_message_size: Option<usize>,
    ) -> Result<Option<DecodedFrame>, WebSocketProtocolError> {
        match frame.opcode {
            FrameOpcode::Close | FrameOpcode::Ping | FrameOpcode::Pong => {
                decode_control_frame(frame.opcode, frame.payload.freeze()).map(Some)
            },
            FrameOpcode::Data(data_opcode) => {
                if frame.fin {
                    let payload = if frame.compressed {
                        M::finish_decompress(inflater, max_message_size)?
                    } else {
                        frame.payload.freeze()
                    };
                    return Self::decode_message(data_opcode, payload).map(Some);
                }
                match &mut self.fragmented {
                    FragmentState::Plain { data, .. } => {
                        debug_assert!(!frame.compressed);
                        data.unsplit(frame.payload);
                    },
                    FragmentState::Compressed { .. } => {
                        debug_assert!(frame.compressed);
                    },
                    FragmentState::Idle => {
                        unreachable!("a non-final data frame starts fragment state")
                    },
                }
                Ok(None)
            },
            FrameOpcode::Continuation => {
                if let FragmentState::Plain { data, .. } = &mut self.fragmented {
                    data.unsplit(frame.payload);
                }
                if !frame.fin {
                    return Ok(None);
                }
                match mem::take(&mut self.fragmented) {
                    FragmentState::Plain { opcode, data } => {
                        Self::decode_message(opcode, data.freeze()).map(Some)
                    },
                    FragmentState::Compressed { opcode } => {
                        let payload = M::finish_decompress(inflater, max_message_size)?;
                        Self::decode_message(opcode, payload).map(Some)
                    },
                    FragmentState::Idle => {
                        unreachable!("continuation state was validated before payload consumption")
                    },
                }
            },
        }
    }

    fn decode_message(
        opcode: DataOpcode,
        payload: Bytes,
    ) -> Result<DecodedFrame, WebSocketProtocolError> {
        match opcode {
            DataOpcode::Text => {
                let text = BytesStr::try_from(payload)
                    .map_err(|err| WebSocketProtocolError::invalid_utf8(err.to_string()))?;
                Ok(DecodedFrame::Text(text))
            },
            DataOpcode::Binary => Ok(DecodedFrame::Binary(payload)),
        }
    }

    fn ensure_message_size(
        len: usize,
        max_message_size: Option<usize>,
    ) -> Result<(), WebSocketProtocolError> {
        if max_message_size.is_some_and(|limit| len > limit) {
            return Err(WebSocketProtocolError::MessageTooLarge);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use bytes::Bytes;

    use super::super::super::deflate::{
        PerMessageDeflateDisabled, PerMessageDeflateEnabled, PerMessageDeflateMode as _,
    };
    use super::super::{DataOpcode, FrameOpcode, close_code, wire};
    use super::{DecodedFrame, FragmentState, WebSocketCodec};

    mod opcode {
        use super::{DataOpcode, FrameOpcode};

        pub(super) const CONTINUATION: u8 = FrameOpcode::Continuation.bits();
        pub(super) const TEXT: u8 = FrameOpcode::Data(DataOpcode::Text).bits();
        pub(super) const BINARY: u8 = FrameOpcode::Data(DataOpcode::Binary).bits();
        pub(super) const PING: u8 = FrameOpcode::Ping.bits();
    }

    fn encode_masked_client_frame(opcode: u8, payload: &[u8], fin: bool) -> Vec<u8> {
        encode_masked_client_frame_with_flags(opcode, payload, fin, 0)
    }

    fn encode_masked_client_frame_with_flags(
        opcode: u8,
        payload: &[u8],
        fin: bool,
        flags: u8,
    ) -> Vec<u8> {
        let mask = [1_u8, 2, 3, 4];
        let first = if fin { wire::FIN } else { 0x00 } | opcode | flags;
        let mut out = Vec::with_capacity(
            payload
                .len()
                .checked_add(wire::CLIENT_FRAME_PREFIX_MAX_LEN)
                .unwrap(),
        );
        out.push(first);
        match payload.len() {
            len if len <= wire::INLINE_PAYLOAD_LEN_MAX => out.push(wire::MASK | len as u8),
            len if len < 0x0001_0000 => {
                out.push(wire::MASK | wire::PAYLOAD_LEN_U16_MARKER);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            },
            len => {
                out.push(wire::MASK | wire::PAYLOAD_LEN_U64_MARKER);
                out.extend_from_slice(&(len as u64).to_be_bytes());
            },
        }
        out.extend_from_slice(&mask);
        out.extend(
            payload
                .iter()
                .enumerate()
                .map(|(index, byte)| byte ^ mask[index & 3]),
        );
        out
    }

    fn decode(
        codec: &mut WebSocketCodec,
    ) -> Result<Option<DecodedFrame>, crate::error::WebSocketProtocolError> {
        codec.decode_next_with_inflater::<PerMessageDeflateDisabled>(&mut ())
    }

    fn masked_header_only(opcode: u8, fin: bool, payload_len: u64) -> Vec<u8> {
        let mut header = vec![if fin { wire::FIN } else { 0 } | opcode];
        match payload_len {
            len if len <= wire::INLINE_PAYLOAD_LEN_MAX as u64 => {
                header.push(wire::MASK | len as u8);
            },
            len if len < 0x0001_0000 => {
                header.push(wire::MASK | wire::PAYLOAD_LEN_U16_MARKER);
                header.extend_from_slice(&(len as u16).to_be_bytes());
            },
            len => {
                header.push(wire::MASK | wire::PAYLOAD_LEN_U64_MARKER);
                header.extend_from_slice(&len.to_be_bytes());
            },
        }
        header
    }

    fn stored_permessage_deflate(payload: &[u8]) -> Vec<u8> {
        let len = u16::try_from(payload.len()).expect("test payload fits a stored DEFLATE block");
        let mut out = Vec::with_capacity(payload.len().checked_add(5).unwrap());
        // BFINAL=0, BTYPE=00, then the byte-aligned stored-block length.
        out.push(0);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn websocket_codec_rejects_invalid_utf8_text() {
        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::TEXT,
            b"\xff",
            true,
        )));

        let err = decode(&mut codec).expect_err("invalid utf-8 should fail");

        assert_eq!(err.close_code(), close_code::INVALID_FRAME_PAYLOAD_DATA);
    }

    #[test]
    fn websocket_codec_rejects_non_canonical_16_bit_length() {
        let mut frame = vec![
            wire::FIN | opcode::BINARY,
            wire::MASK | wire::PAYLOAD_LEN_U16_MARKER,
            0x00,
            wire::INLINE_PAYLOAD_LEN_MAX as u8,
        ];
        frame.extend_from_slice(&[1, 2, 3, 4]);

        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(frame));

        let err = decode(&mut codec).expect_err("non-canonical 16-bit length should fail");

        assert_eq!(err.close_code(), close_code::PROTOCOL_ERROR);
    }

    #[test]
    fn websocket_codec_rejects_reserved_high_bit_in_64_bit_length() {
        let mut frame = vec![
            wire::FIN | opcode::BINARY,
            wire::MASK | wire::PAYLOAD_LEN_U64_MARKER,
        ];
        frame.extend_from_slice(&(1_u64 << 63).to_be_bytes());
        frame.extend_from_slice(&[1, 2, 3, 4]);

        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(frame));

        let err = decode(&mut codec).expect_err("reserved high bit should fail");

        assert_eq!(err.close_code(), close_code::PROTOCOL_ERROR);
    }

    #[test]
    fn websocket_codec_decodes_segmented_text_frame_split_across_header_mask_and_payload() {
        let frame = encode_masked_client_frame(opcode::TEXT, b"hello", true);
        let mut codec = WebSocketCodec::with_options(None);

        codec.push_segment(Bytes::copy_from_slice(&frame[..1]));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::copy_from_slice(&frame[1..4]));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::copy_from_slice(&frame[4..7]));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::copy_from_slice(&frame[7..]));
        let Some(DecodedFrame::Text(text)) = decode(&mut codec).unwrap() else {
            panic!("expected a decoded text frame");
        };

        assert_eq!(AsRef::<[u8]>::as_ref(&text), b"hello");
    }

    #[test]
    fn websocket_codec_decodes_segmented_extended_length_text_frame() {
        let payload = vec![b'x'; 126];
        let frame = encode_masked_client_frame(opcode::TEXT, &payload, true);
        let mut codec = WebSocketCodec::with_options(None);

        codec.push_segment(Bytes::copy_from_slice(&frame[..2]));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::copy_from_slice(&frame[2..5]));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::copy_from_slice(&frame[5..11]));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::copy_from_slice(&frame[11..]));
        let Some(DecodedFrame::Text(text)) = decode(&mut codec).unwrap() else {
            panic!("expected a decoded text frame");
        };

        assert_eq!(AsRef::<[u8]>::as_ref(&text).len(), payload.len());
        assert!(
            AsRef::<[u8]>::as_ref(&text)
                .iter()
                .all(|&byte| byte == b'x')
        );
    }

    #[test]
    fn exact_unique_frame_payload_reaches_decoded_binary_without_copying() {
        let frame = encode_masked_client_frame(opcode::BINARY, b"payload", true);
        let segment = Bytes::from(frame);
        let payload_ptr = segment[6..].as_ptr();
        let mut codec = WebSocketCodec::default();
        codec.push_segment(segment);

        let Some(DecodedFrame::Binary(payload)) = decode(&mut codec).unwrap() else {
            panic!("expected a decoded binary frame");
        };

        assert_eq!(payload.as_ref(), b"payload");
        assert_eq!(
            payload.as_ptr(),
            payload_ptr,
            "payload allocation was copied"
        );
    }

    #[test]
    fn coalesced_mutable_frames_from_rolling_slab_decode_without_copying() {
        let mut slab = bytes::BytesMut::with_capacity(4096);
        let first_frame = encode_masked_client_frame(opcode::BINARY, b"first", true);
        let second_frame = encode_masked_client_frame(opcode::BINARY, b"second", true);
        let first_offset = 6;
        let second_offset = first_frame.len() + 6;
        slab.extend_from_slice(&first_frame);
        slab.extend_from_slice(&second_frame);
        let first_ptr = slab[first_offset..].as_ptr();
        let second_ptr = slab[second_offset..].as_ptr();

        let mut codec = WebSocketCodec::default();
        codec.push_mutable_segment(slab.split());

        let Some(DecodedFrame::Binary(first)) = decode(&mut codec).unwrap() else {
            panic!("expected first decoded binary frame");
        };
        let Some(DecodedFrame::Binary(second)) = decode(&mut codec).unwrap() else {
            panic!("expected second decoded binary frame");
        };
        assert_eq!(first.as_ref(), b"first");
        assert_eq!(first.as_ptr(), first_ptr, "first frame was copied");
        assert_eq!(second.as_ref(), b"second");
        assert_eq!(second.as_ptr(), second_ptr, "second frame was copied");
    }

    #[test]
    fn coalesced_fragments_with_empty_final_continuation_need_no_more_input() {
        let mut codec = WebSocketCodec::default();
        let frames = [
            encode_masked_client_frame(opcode::TEXT, b"hel", false),
            encode_masked_client_frame(opcode::CONTINUATION, b"lo", false),
            encode_masked_client_frame(opcode::CONTINUATION, b"", true),
        ];
        codec.push_mutable_segment(bytes::BytesMut::from(frames.concat().as_slice()));

        let Some(DecodedFrame::Text(text)) = decode(&mut codec).unwrap() else {
            panic!("the entire message is already buffered");
        };
        assert_eq!(text.as_bytes(), b"hello");
    }

    #[test]
    fn coalesced_ping_interrupts_fragments_before_a_partial_continuation() {
        let mut codec = WebSocketCodec::default();
        let frames = [
            encode_masked_client_frame(opcode::TEXT, b"hel", false),
            encode_masked_client_frame(opcode::PING, b"ping", true),
            encode_masked_client_frame(opcode::CONTINUATION, b"lo", true),
        ];
        let mut input = Bytes::from(frames.concat());
        codec.push_segment(input.split_to(input.len() - 1));

        let Some(DecodedFrame::Ping(payload)) = decode(&mut codec).unwrap() else {
            panic!("expected a ping before the message completes");
        };
        assert_eq!(payload.as_ref(), b"ping");
        assert!(decode(&mut codec).unwrap().is_none());
        codec.push_segment(input);
        let Some(DecodedFrame::Text(text)) = decode(&mut codec).unwrap() else {
            panic!("expected the completed message");
        };
        assert_eq!(text.as_bytes(), b"hello");
    }

    #[test]
    fn closing_preserves_a_split_control_and_skips_compressed_fragments() {
        let mut codec = WebSocketCodec::default();
        let mut ping = Bytes::from(encode_masked_client_frame(opcode::PING, b"closing", true));
        codec.push_segment(ping.split_to(9)); // header, mask and three payload bytes
        assert!(decode(&mut codec).unwrap().is_none());
        codec.discard_message();
        codec.push_segment(ping.split_to(1));
        assert!(
            codec
                .next_closing_control::<PerMessageDeflateEnabled>()
                .unwrap()
                .is_none()
        );
        codec.push_segment(ping);
        let Some(DecodedFrame::Ping(payload)) = codec
            .next_closing_control::<PerMessageDeflateEnabled>()
            .unwrap()
        else {
            panic!("expected a Ping");
        };
        assert_eq!(payload, b"closing".as_slice());

        // After our Close, preserve frame boundaries but never initialize a
        // decoder or retain application data while looking for the reply.
        let compressed = stored_permessage_deflate(b"message");
        codec.push_segment(Bytes::from(
            [
                encode_masked_client_frame_with_flags(
                    opcode::TEXT,
                    &compressed[..3],
                    false,
                    wire::RSV1,
                ),
                encode_masked_client_frame(opcode::PING, b"probe", true),
                encode_masked_client_frame(opcode::CONTINUATION, &compressed[3..], true),
                encode_masked_client_frame(FrameOpcode::Close.bits(), b"", true),
            ]
            .concat(),
        ));
        assert!(
            matches!(codec.next_closing_control::<PerMessageDeflateEnabled>().unwrap(), Some(DecodedFrame::Ping(bytes)) if bytes == b"probe".as_slice())
        );
        assert!(matches!(
            codec
                .next_closing_control::<PerMessageDeflateEnabled>()
                .unwrap(),
            Some(DecodedFrame::Close(_))
        ));
        assert_eq!(codec.buffered_len(), 0);
        assert_eq!(codec.fragmented, FragmentState::Idle);
    }

    #[test]
    fn websocket_codec_decodes_every_two_segment_split() {
        let frame = encode_masked_client_frame(opcode::BINARY, b"payload", true);

        for split in 1..frame.len() {
            let mut codec = WebSocketCodec::default();
            codec.push_segment(Bytes::copy_from_slice(&frame[..split]));
            assert!(decode(&mut codec).unwrap().is_none(), "split {split}");
            codec.push_segment(Bytes::copy_from_slice(&frame[split..]));
            let Some(DecodedFrame::Binary(payload)) = decode(&mut codec).unwrap() else {
                panic!("split {split} did not decode a binary frame");
            };
            assert_eq!(payload.as_ref(), b"payload");
        }
    }

    #[rstest::rstest]
    #[case::opcode_text(opcode::TEXT)]
    #[case::opcode_binary(opcode::BINARY)]
    fn websocket_codec_reassembles_fragmented_text_and_binary(#[case] opcode: u8) {
        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode, b"hel", false,
        )));
        assert!(decode(&mut codec).unwrap().is_none());
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::CONTINUATION,
            b"lo",
            true,
        )));

        let decoded = decode(&mut codec).unwrap().expect("final fragment decodes");
        match (opcode, decoded) {
            (opcode::TEXT, DecodedFrame::Text(text)) => assert_eq!(text.as_bytes(), b"hello"),
            (opcode::BINARY, DecodedFrame::Binary(payload)) => {
                assert_eq!(payload.as_ref(), b"hello");
            },
            _ => panic!("fragmented data must decode as its original opcode"),
        }
    }

    #[test]
    fn websocket_codec_decodes_control_frame_after_segmented_input() {
        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::PING,
            b"ping",
            true,
        )));

        let Some(DecodedFrame::Ping(payload)) = decode(&mut codec).unwrap() else {
            panic!("expected a decoded ping frame");
        };
        assert_eq!(payload.as_ref(), b"ping");
    }

    #[rstest::rstest]
    #[case::opcode_3(3)]
    #[case::opcode_4(4)]
    #[case::opcode_5(5)]
    #[case::opcode_6(6)]
    #[case::opcode_7(7)]
    #[case::opcode_11(11)]
    #[case::opcode_12(12)]
    #[case::opcode_13(13)]
    #[case::opcode_14(14)]
    #[case::opcode_15(15)]
    fn reserved_opcodes_are_rejected_from_the_header_before_payload_arrives(#[case] opcode: u8) {
        for payload_len in [0, 125, 126, (1_u64 << 63) - 1] {
            let mut codec = WebSocketCodec::default();
            let header = masked_header_only(opcode, true, payload_len);
            for (index, byte) in header.iter().enumerate() {
                codec.push_segment(Bytes::copy_from_slice(std::slice::from_ref(byte)));
                if index.checked_add(1).expect("header test index fits slice") == header.len() {
                    let Err(err) = decode(&mut codec) else {
                        panic!(
                            "reserved opcode {opcode} with payload length {payload_len} must fail once its header is available"
                        )
                    };
                    assert_eq!(err.close_code(), close_code::PROTOCOL_ERROR);
                } else {
                    assert!(decode(&mut codec).unwrap().is_none());
                }
            }
        }
    }

    #[test]
    fn fragment_state_is_rejected_from_the_header_before_payload_arrives() {
        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::TEXT,
            b"",
            false,
        )));
        assert!(decode(&mut codec).unwrap().is_none());
        codec.push_segment(Bytes::from(masked_header_only(opcode::TEXT, true, 0)));
        assert_eq!(
            decode(&mut codec)
                .expect_err("new data during a fragment is a header error")
                .close_code(),
            close_code::PROTOCOL_ERROR
        );

        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(masked_header_only(
            opcode::CONTINUATION,
            true,
            0,
        )));
        assert_eq!(
            decode(&mut codec)
                .expect_err("an idle continuation is a header error")
                .close_code(),
            close_code::PROTOCOL_ERROR
        );

        let mut codec = WebSocketCodec::with_options(None);
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        codec.push_segment(Bytes::from(encode_masked_client_frame_with_flags(
            opcode::TEXT,
            b"",
            false,
            wire::RSV1,
        )));
        assert!(
            codec
                .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
                .unwrap()
                .is_none()
        );
        let mut continuation = masked_header_only(opcode::CONTINUATION, true, 0);
        continuation[0] |= wire::RSV1;
        codec.push_segment(Bytes::from(continuation));
        assert_eq!(
            codec
                .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
                .expect_err("RSV1 continuation is a header error")
                .close_code(),
            close_code::PROTOCOL_ERROR
        );

        let mut codec = WebSocketCodec::default();
        codec.push_segment(Bytes::from(masked_header_only(opcode::PING, false, 0)));
        assert_eq!(
            decode(&mut codec)
                .expect_err("fragmented controls are a header error")
                .close_code(),
            close_code::PROTOCOL_ERROR
        );
    }

    #[test]
    fn decoded_size_not_compressed_wire_size_enforces_the_message_limit() {
        let source = vec![b'a'; 100];
        let compressed = stored_permessage_deflate(&source);
        assert!(compressed.len() > source.len());

        let frame =
            encode_masked_client_frame_with_flags(opcode::TEXT, &compressed, true, wire::RSV1);
        let mut at_limit = WebSocketCodec::with_options(NonZeroUsize::new(source.len()));
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        at_limit.push_segment(Bytes::from(frame.clone()));
        let Some(DecodedFrame::Text(text)) = at_limit
            .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
            .expect("decoded size exactly at the limit is legal")
        else {
            panic!("expected a decoded text message");
        };
        assert_eq!(text.as_bytes(), source);

        let mut over_limit = WebSocketCodec::with_options(NonZeroUsize::new(source.len() - 1));
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        over_limit.push_segment(Bytes::from(frame));
        assert_eq!(
            over_limit
                .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
                .expect_err("decoded size one over the limit closes 1009")
                .close_code(),
            close_code::MESSAGE_TOO_BIG
        );
    }

    #[test]
    fn closing_stays_on_frame_boundaries_after_a_failed_inflate() {
        let mut codec = WebSocketCodec::default();
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        // BTYPE=11 is reserved, so inflation fails on the first byte.
        let mut input = Bytes::from(encode_masked_client_frame_with_flags(
            opcode::TEXT,
            &[0x07; 8],
            true,
            wire::RSV1,
        ));
        codec.push_segment(input.split_to(8));
        codec
            .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
            .expect_err("reserved block type");
        codec.discard_message();
        codec.push_segment(input);
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            FrameOpcode::Close.bits(),
            b"",
            true,
        )));
        assert!(matches!(
            codec
                .next_closing_control::<PerMessageDeflateEnabled>()
                .unwrap(),
            Some(DecodedFrame::Close(_))
        ));
    }

    #[test]
    fn empty_compressed_fragment_waits_for_data_before_acquiring_a_decoder() {
        let mut codec = WebSocketCodec::default();
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        codec.push_segment(Bytes::from(encode_masked_client_frame_with_flags(
            opcode::BINARY,
            b"",
            false,
            wire::RSV1,
        )));
        assert!(
            codec
                .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
                .unwrap()
                .is_none()
        );
        assert!(inflater.is_none());
        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::CONTINUATION,
            b"\x00",
            true,
        )));
        assert!(
            matches!(codec.decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater).unwrap(), Some(DecodedFrame::Binary(data)) if data.is_empty())
        );
        assert!(inflater.is_none());
    }

    #[test]
    fn compressed_input_is_released_one_transport_segment_at_a_time() {
        let source = vec![b'a'; 16 * 1024];
        let compressed = PerMessageDeflateEnabled::compress(&source)
            .expect("compression succeeds")
            .expect("repetitive input compresses");
        let frame =
            encode_masked_client_frame_with_flags(opcode::BINARY, &compressed, true, wire::RSV1);
        let mut codec = WebSocketCodec::with_options(None);
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        let header_len = frame.len() - compressed.len();

        codec.push_segment(Bytes::copy_from_slice(&frame[..header_len]));
        assert!(
            codec
                .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            codec.segmented.len(),
            0,
            "the header is consumed once complete"
        );

        for (index, byte) in frame[header_len..].iter().enumerate() {
            codec.push_segment(Bytes::copy_from_slice(std::slice::from_ref(byte)));
            let decoded = codec
                .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
                .expect("legal compressed input decodes");
            if index + 1 == compressed.len() {
                assert!(matches!(decoded, Some(DecodedFrame::Binary(_))));
            } else {
                assert!(decoded.is_none());
            }
            assert_eq!(codec.segmented.len(), 0, "consumed input is not retained");
        }
    }

    #[test]
    fn websocket_codec_rejects_oversized_frame_before_buffering_payload() {
        let mut frame = vec![
            wire::FIN | opcode::BINARY,
            wire::MASK | wire::PAYLOAD_LEN_U16_MARKER,
        ];
        frame.extend_from_slice(&(126_u16).to_be_bytes());
        frame.extend_from_slice(&[1, 2, 3, 4]);

        let mut codec = WebSocketCodec::with_options(NonZeroUsize::new(64));
        codec.push_segment(Bytes::from(frame));

        let err =
            decode(&mut codec).expect_err("oversized frame should fail before payload buffering");

        assert_eq!(err.close_code(), close_code::MESSAGE_TOO_BIG);
    }

    #[test]
    fn websocket_codec_rejects_fragmented_compressed_message_over_limit() {
        let mut codec = WebSocketCodec::with_options(NonZeroUsize::new(8));
        let mut inflater = PerMessageDeflateEnabled::new_inflater();
        let compressed = PerMessageDeflateEnabled::compress(&[b'a'; 64])
            .expect("compression succeeds")
            .expect("repetitive input compresses");
        let split = compressed.len() / 2;

        codec.push_segment(Bytes::from(encode_masked_client_frame_with_flags(
            opcode::TEXT,
            &compressed[..split],
            false,
            wire::RSV1,
        )));
        match codec.decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater) {
            Ok(None) => {},
            Err(err) => {
                assert_eq!(err.close_code(), close_code::MESSAGE_TOO_BIG);
                return;
            },
            Ok(Some(_)) => panic!("a non-final compressed fragment cannot complete a message"),
        }

        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::CONTINUATION,
            &compressed[split..],
            true,
        )));
        let err = codec
            .decode_next_with_inflater::<PerMessageDeflateEnabled>(&mut inflater)
            .expect_err("compressed fragments beyond the limit should fail");

        assert_eq!(err.close_code(), close_code::MESSAGE_TOO_BIG);
    }

    #[test]
    fn websocket_codec_rejects_fragmented_uncompressed_message_over_limit_before_copying() {
        let mut codec = WebSocketCodec::with_options(NonZeroUsize::new(8));

        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::TEXT,
            b"abcd",
            false,
        )));
        assert!(decode(&mut codec).unwrap().is_none());

        codec.push_segment(Bytes::from(encode_masked_client_frame(
            opcode::CONTINUATION,
            b"efghi",
            true,
        )));
        let err =
            decode(&mut codec).expect_err("uncompressed fragments beyond the limit should fail");

        assert_eq!(err.close_code(), close_code::MESSAGE_TOO_BIG);
        match &codec.fragmented {
            FragmentState::Plain { data, .. } => assert_eq!(data.len(), 4),
            FragmentState::Idle | FragmentState::Compressed { .. } => {
                panic!("expected uncompressed fragmented text state to remain unchanged")
            },
        }
    }
}
