use bytes::{Bytes, BytesMut};

use crate::error::{ErrorExt as _, H2CornError, WebSocketError, WebSocketProtocolError};
use crate::http::types::BytesStr;
use crate::websocket::codec::{
    DecodedFrame, DecodedPeerClose, FrameOpcode, MAX_CLOSE_REASON_LEN, ValidCloseCode,
    WebSocketCloseCode, wire,
};
use crate::websocket::deflate::PerMessageDeflateMode;

pub(super) struct ParsedFrameHeader {
    pub(super) fin: bool,
    pub(super) compressed: bool,
    pub(super) opcode: FrameOpcode,
    pub(super) header_len: usize,
    pub(super) payload_len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EncodedFrameHeader {
    bytes: [u8; wire::FRAME_HEADER_MAX_LEN],
    len: u8,
}

impl EncodedFrameHeader {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.bytes
            .get(..usize::from(self.len))
            .unwrap_or(&self.bytes)
    }
}

pub(super) fn parse_frame_header<M: PerMessageDeflateMode>(
    buffer: &[u8],
) -> Result<Option<ParsedFrameHeader>, WebSocketProtocolError> {
    let Some(&[first, second]) = buffer.first_chunk::<2>() else {
        return Ok(None);
    };
    let fin = first & wire::FIN != 0;
    let compressed = first & wire::RSV1 != 0;
    if first & wire::RSV23 != 0 {
        return Err(WebSocketProtocolError::ExtensionsNotNegotiated);
    }
    if compressed && !M::ENABLED {
        return Err(WebSocketProtocolError::ExtensionsNotNegotiated);
    }
    if second & wire::MASK == 0 {
        return Err(WebSocketProtocolError::ClientFramesMustBeMasked);
    }

    let Some((header_len, payload_len)) = parse_frame_len(buffer, second)? else {
        return Ok(None);
    };

    let raw_opcode = first & wire::OPCODE_MASK;
    // RFC 6455 section 5.5: a control frame carries at most 125 bytes and is
    // never fragmented. Enforced here, on the header alone, because the
    // decoder buffers `payload_len` bytes before it looks at a frame again —
    // a peer declaring a 64 MiB PING would otherwise be handed that much
    // memory before the frame was ever ruled out.
    if raw_opcode >= wire::CONTROL_OPCODE_BIT
        && (!fin || payload_len > wire::CONTROL_FRAME_PAYLOAD_MAX_LEN)
    {
        return Err(WebSocketProtocolError::InvalidControlFrame);
    }
    let Some(opcode) = FrameOpcode::from_wire(raw_opcode) else {
        return Err(WebSocketProtocolError::UnsupportedOpcode);
    };

    Ok(Some(ParsedFrameHeader {
        fin,
        compressed,
        opcode,
        header_len,
        payload_len,
    }))
}

fn parse_frame_len(
    buffer: &[u8],
    second: u8,
) -> Result<Option<(usize, usize)>, WebSocketProtocolError> {
    match second & wire::PAYLOAD_LEN_MASK {
        encoded_len @ 0..=125 => Ok(Some((2, usize::from(encoded_len)))),
        wire::PAYLOAD_LEN_U16_MARKER => {
            let Some([_, _, extended @ ..]) = buffer.first_chunk::<4>().copied() else {
                return Ok(None);
            };
            let payload_len = usize::from(u16::from_be_bytes(extended));
            if payload_len <= wire::INLINE_PAYLOAD_LEN_MAX {
                return Err(WebSocketProtocolError::NonCanonical16BitLengthEncoding);
            }
            Ok(Some((4, payload_len)))
        },
        // `& PAYLOAD_LEN_MASK` caps the marker at 127, so the remaining
        // pattern is exactly `PAYLOAD_LEN_U64_MARKER`.
        _ => {
            let Some([_, _, extended @ ..]) = buffer
                .first_chunk::<{ wire::FRAME_HEADER_MAX_LEN }>()
                .copied()
            else {
                return Ok(None);
            };
            let raw = u64::from_be_bytes(extended);
            if raw >> 63 != 0 {
                return Err(WebSocketProtocolError::ReservedHighBitIn64BitLengthEncoding);
            }
            let payload_len =
                usize::try_from(raw).map_err(|_| WebSocketProtocolError::FrameTooLarge)?;
            if payload_len < 0x0001_0000 {
                return Err(WebSocketProtocolError::NonCanonical64BitLengthEncoding);
            }
            Ok(Some((10, payload_len)))
        },
    }
}

/// Decode a control frame whose header already proved it well-formed.
///
/// `parse_frame_header` rejects a fragmented or oversized control frame
/// before its payload is buffered, so only the per-opcode payload rules are
/// left to check here.
pub(super) fn decode_control_frame(
    opcode: FrameOpcode,
    payload: Bytes,
) -> Result<DecodedFrame, WebSocketProtocolError> {
    debug_assert!(payload.len() <= wire::CONTROL_FRAME_PAYLOAD_MAX_LEN);
    match opcode {
        FrameOpcode::Close => {
            if payload.len() == 1 {
                return Err(WebSocketProtocolError::CloseFramePayloadTruncated);
            }
            let close = if payload.len() >= 2 {
                let code = u16::from_be_bytes(
                    *payload
                        .first_chunk::<2>()
                        .expect("close frame code is buffered"),
                );
                let code = WebSocketCloseCode::new(code)
                    .and_then(|code| ValidCloseCode::try_from(code).ok())
                    .ok_or(WebSocketProtocolError::CloseFrameInvalidCode)?;
                let reason = (payload.len() > 2)
                    .then(|| BytesStr::try_from(payload.slice(2..)))
                    .transpose()
                    .map_err(|err| WebSocketProtocolError::invalid_utf8(err.to_string()))?;
                DecodedPeerClose::Coded { code, reason }
            } else {
                DecodedPeerClose::Empty
            };
            Ok(DecodedFrame::Close(close))
        },
        FrameOpcode::Ping => Ok(DecodedFrame::Ping(payload)),
        FrameOpcode::Pong => Ok(DecodedFrame::Pong),
        FrameOpcode::Continuation | FrameOpcode::Data(_) => {
            Err(WebSocketProtocolError::UnsupportedControlOpcode)
        },
    }
}

pub(crate) fn encode_control_frame_into(opcode: FrameOpcode, payload: &[u8], out: &mut BytesMut) {
    let header = encode_frame_header(opcode, payload.len(), false);
    out.clear();
    out.reserve(
        payload
            .len()
            .checked_add(header.as_slice().len())
            .expect("payload slice and frame prefix fit usize"),
    );
    out.extend_from_slice(header.as_slice());
    out.extend_from_slice(payload);
}

pub(crate) const fn encode_frame_header(
    opcode: FrameOpcode,
    payload_len: usize,
    compressed: bool,
) -> EncodedFrameHeader {
    let mut bytes = [0; wire::FRAME_HEADER_MAX_LEN];
    bytes[0] = wire::FIN | opcode.bits() | if compressed { wire::RSV1 } else { 0x00 };
    let len = match payload_len {
        len if len <= wire::INLINE_PAYLOAD_LEN_MAX => {
            bytes[1] = len as u8;
            2
        },
        len if len < 0x0001_0000 => {
            bytes[1] = wire::PAYLOAD_LEN_U16_MARKER;
            bytes[2..4].copy_from_slice(&(len as u16).to_be_bytes());
            4
        },
        len => {
            bytes[1] = wire::PAYLOAD_LEN_U64_MARKER;
            bytes[2..].copy_from_slice(&(len as u64).to_be_bytes());
            wire::FRAME_HEADER_MAX_LEN
        },
    };
    EncodedFrameHeader {
        bytes,
        len: len as u8,
    }
}

pub(crate) fn encode_close_frame_into(
    code: WebSocketCloseCode,
    reason: &str,
    out: &mut BytesMut,
) -> Result<(), H2CornError> {
    validate_close_code(code)?;
    if reason.len() > MAX_CLOSE_REASON_LEN {
        return WebSocketError::CloseReasonTooLong.err();
    }

    let payload_len = reason
        .len()
        .checked_add(2)
        .expect("validated close reason fits control payload");
    out.clear();
    out.reserve(
        wire::CLOSE_FRAME_HEADER_LEN
            .checked_add(payload_len)
            .expect("close frame extent fits usize"),
    );
    out.extend_from_slice(&[wire::FIN | FrameOpcode::Close.bits(), payload_len as u8]);
    out.extend_from_slice(&code.get().to_be_bytes());
    out.extend_from_slice(reason.as_bytes());
    Ok(())
}

pub(crate) fn validate_close_code(code: WebSocketCloseCode) -> Result<(), H2CornError> {
    match code.get() {
        1000..=1003 | 1007..=1014 | 3000..=4999 => Ok(()),
        _ => WebSocketError::CloseCodeInvalid.err(),
    }
}

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};

    use super::{
        DecodedFrame, DecodedPeerClose, FrameOpcode, MAX_CLOSE_REASON_LEN, decode_control_frame,
        encode_close_frame_into, encode_frame_header, wire,
    };
    use crate::websocket::{DataOpcode, close_code};

    #[test]
    fn segmented_frame_header_covers_all_wire_lengths_compactly() {
        assert_eq!(
            encode_frame_header(FrameOpcode::Data(DataOpcode::Binary), 125, false).as_slice(),
            [0x82, 125]
        );
        assert_eq!(
            encode_frame_header(FrameOpcode::Data(DataOpcode::Binary), 126, false).as_slice(),
            [0x82, 126, 0, 126]
        );
        assert_eq!(
            encode_frame_header(FrameOpcode::Data(DataOpcode::Text), 0x0001_0000, true).as_slice(),
            [0xC1, 127, 0, 0, 0, 0, 0, 1, 0, 0]
        );
    }

    #[test]
    fn close_frame_encodes_max_legal_reason() {
        let reason = "x".repeat(MAX_CLOSE_REASON_LEN);

        let mut frame = BytesMut::new();
        encode_close_frame_into(close_code::NORMAL, &reason, &mut frame).unwrap();

        assert_eq!(frame.len(), 4 + MAX_CLOSE_REASON_LEN);
        let Some(&[first, second, code_high, code_low]) = frame.first_chunk::<4>() else {
            panic!("a close frame carries two header bytes and a two-byte code");
        };
        assert_eq!(first, wire::FIN | FrameOpcode::Close.bits());
        assert_eq!(second, (2 + MAX_CLOSE_REASON_LEN) as u8);
        assert_eq!(
            [code_high, code_low],
            close_code::NORMAL.get().to_be_bytes()
        );
        assert_eq!(&frame[4..], reason.as_bytes());
    }

    #[test]
    fn empty_peer_close_does_not_manufacture_a_wire_code() {
        let close =
            decode_control_frame(FrameOpcode::Close, Bytes::new()).expect("empty close is valid");
        assert!(matches!(
            close,
            DecodedFrame::Close(DecodedPeerClose::Empty)
        ));
    }
}
