use thiserror::Error;

#[derive(Debug, Error)]
pub(crate) enum ZidError {
    #[error("ZID's 47-bit millisecond timestamp is exhausted")]
    TimestampExhausted,
}
