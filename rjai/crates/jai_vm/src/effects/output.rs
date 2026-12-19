//! Writes to the host's standard output and error streams.

use std::io::Write;

use jai_comptime_protocol::EffectError;

/// A non-broken-pipe failure can leave a written prefix. Return the original
/// error, leave the sink open, and do not replay bytes already accepted.
pub(super) fn write_output<W: Write>(
    writer: &mut W,
    bytes: &[u8],
    closed: &mut bool,
) -> Result<(), EffectError> {
    if *closed {
        return Ok(());
    }
    match writer.write_all(bytes) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => {
            *closed = true;
            Ok(())
        },
        Err(error) => Err(EffectError::io("output", error)),
    }
}
