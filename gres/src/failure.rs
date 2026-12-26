//! Distinguish synchronized SQL errors from transport loss and invalid messages.
use std::io;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyType;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Failure {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Protocol(&'static str),
    #[error("{0}")]
    Input(&'static str),
    #[error("credential provider failed")]
    Provider(Py<pyo3::exceptions::PyBaseException>),
    #[error("endpoint declined TLS")]
    TlsDeclined,
    #[error("PostgreSQL host connection timed out")]
    ConnectTimeout,
    #[error("notification queue exceeded its byte budget; notifications were lost")]
    NotificationOverflow,
    #[error("pool waiter limit reached")]
    PoolBusy,
    #[error("{0}")]
    Interface(&'static str),
    /// A commit or release instead rolled back, with a synchronized session.
    #[error("{0}")]
    RolledBack(&'static str),
    #[error("{0}")]
    Shape(&'static str),
    #[error("{0}")]
    Encoding(&'static str),
    #[error("{}", .0.message)]
    ParameterEncoding(Box<ParameterEncodingDetail>),
    #[error("{0}")]
    Decoding(&'static str),
    #[error("{}", detail.message)]
    ColumnDecoding {
        index: usize,
        detail: Box<ColumnDecodingDetail>,
    },
    #[error("no binary codec for PostgreSQL type OID {0}")]
    Unsupported(u32),
    #[error("a described PostgreSQL type no longer exists")]
    MissingType,
    #[error("{0}")]
    CopyStream(&'static str),
    #[error("unread data exceeded the early-close drain budget; session closed")]
    Drain,
    #[error("{}", diagnostics.message)]
    Server {
        code: SqlState,
        diagnostics: Box<ServerDiagnostics>,
    },
}
/// Compact SQLSTATE wrapper keeping `Failure::Server` small while preserving `&str` comparisons.
#[derive(Debug)]
#[expect(
    clippy::box_collection,
    reason = "keep Failure::Server payload at 16 bytes instead of 32"
)]
pub(crate) struct SqlState(Box<String>);
impl SqlState {
    pub(crate) fn as_str(&self) -> &str {
        self.0.as_str()
    }
}
impl PartialEq<str> for SqlState {
    fn eq(&self, other: &str) -> bool {
        self.0.as_str() == other
    }
}
impl PartialEq<&str> for SqlState {
    fn eq(&self, other: &&str) -> bool {
        self.0.as_str() == *other
    }
}
/// Cold payload for column-attributed decoding errors.
#[derive(Debug)]
pub(crate) struct ColumnDecodingDetail {
    message: &'static str,
    name: Option<Box<str>>,
}
/// Cold payload for parameter-attributed encoding errors.
#[derive(Debug)]
pub(crate) struct ParameterEncodingDetail {
    pub(crate) message: &'static str,
    pub(crate) origin: crate::bindings::Origin,
}
/// Optional structured fields from ErrorResponse. Keep the common Result representation small.
#[derive(Debug, Default)]
pub(crate) struct ServerDiagnostics {
    message: String,
    fields: Vec<(&'static str, String)>,
    position: Option<std::num::NonZeroUsize>,
    internal_position: Option<std::num::NonZeroUsize>,
    batch_index: Option<usize>,
    fatal: bool,
    unavailable: bool,
}

/// PostgreSQL condition names take precedence over their two-character SQLSTATE class.
fn server_exception(code: &str) -> &'static str {
    match code {
        "23505" => "UniqueViolation",
        "23503" => "ForeignKeyViolation",
        "23502" => "NotNullViolation",
        "23514" => "CheckViolation",
        "23P01" => "ExclusionViolation",
        "40001" => "SerializationFailure",
        "40P01" => "DeadlockDetected",
        "55P03" => "LockNotAvailable",
        "57014" => "QueryCanceled",
        "25006" => "ReadOnlySqlTransaction",
        _ => match code.get(..2) {
            Some("23") => "IntegrityError",
            Some("21" | "22") => "DataError",
            Some("26" | "3D" | "3F" | "42") => "ProgrammingError",
            Some("08" | "28" | "40" | "53" | "55" | "57" | "58") => "OperationalError",
            Some("0A") => "NotSupportedError",
            Some("25" | "XX") => "InternalError",
            _ => "ServerError",
        },
    }
}
impl Failure {
    /// Recoverable errors are drained through ReadyForQuery; FATAL never sends one.
    pub(crate) fn server(body: &[u8]) -> Result<Self, Self> {
        let error = Self::parse_server(body, true)?;
        if error.retires() {
            Err(error)
        } else {
            Ok(error)
        }
    }
    pub(crate) fn startup_error(body: &[u8]) -> Result<Self, Self> {
        Self::parse_server(body, false)
    }
    fn parse_server(mut body: &[u8], established: bool) -> Result<Self, Self> {
        let mut diagnostics = ServerDiagnostics::default();
        let mut severity = None;
        let mut message = None;
        let mut code = None;
        while let Some((&tag, rest)) = body.split_first() {
            if tag == 0 && rest.is_empty() {
                break;
            }
            let (value, remaining) = rest
                .split_once(|&b| b == 0)
                .ok_or_else(|| Self::Protocol("unterminated server error field"))?;
            let text =
                str::from_utf8(value).map_err(|_| Self::Protocol("invalid UTF-8 server error"))?;
            match tag {
                b'M' => message = Some(text.to_owned()),
                b'C' => code = Some(text.to_owned()),
                b'S' if severity.is_none() => severity = Some(text),
                b'V' => severity = Some(text),
                b'P' | b'p' => {
                    let position = text
                        .parse()
                        .map_err(|_| Self::Protocol("invalid server error position"))?;
                    if tag == b'P' {
                        diagnostics.position = Some(position);
                    } else {
                        diagnostics.internal_position = Some(position);
                    }
                },
                _ => {
                    let name = match tag {
                        b'D' => "_detail",
                        b'H' => "_hint",
                        b'W' => "_context",
                        b'q' => "_internal_query",
                        b's' => "_schema_name",
                        b't' => "_table_name",
                        b'c' => "_column_name",
                        b'd' => "_datatype_name",
                        b'n' => "_constraint_name",
                        _ => {
                            body = remaining;
                            continue;
                        },
                    };
                    diagnostics.fields.push((name, text.to_owned()));
                },
            }
            body = remaining;
        }
        if body != [0] {
            return Err(Self::Protocol("invalid server error terminator"));
        }
        if let Some(severity) = severity {
            diagnostics.fatal = established && matches!(severity, "FATAL" | "PANIC");
            diagnostics.fields.push(("_severity", severity.to_owned()));
        }
        diagnostics.message = message.ok_or_else(|| Self::Protocol("missing server message"))?;
        let code = code.ok_or_else(|| Self::Protocol("missing SQLSTATE"))?;
        // A statement can raise the same SQLSTATE without losing a usable session.
        diagnostics.unavailable = (!established && matches!(code.as_str(), "53300" | "57P03"))
            || (diagnostics.fatal && matches!(code.as_str(), "57P01" | "57P02"));
        Ok(Self::Server {
            diagnostics: Box::new(diagnostics),
            code: SqlState(Box::new(code)),
        })
    }
    /// The number of preceding CommandComplete frames identifies a rejected batch item.
    pub(crate) fn at_batch_index(mut self, index: usize) -> Self {
        if let Self::Server { diagnostics, .. } = &mut self {
            diagnostics.batch_index = Some(index);
        }
        self
    }
    /// Label only recoverable conversion errors. Protocol corruption still retires the session.
    #[cold]
    #[inline(never)]
    pub(crate) fn at_column(self, index: usize) -> Self {
        if let Self::Decoding(message) = self {
            Self::ColumnDecoding {
                index,
                detail: Box::new(ColumnDecodingDetail {
                    message,
                    name: None,
                }),
            }
        } else {
            self
        }
    }
    #[cold]
    pub(crate) fn with_column_names(mut self, names: &[String]) -> Self {
        if let Self::ColumnDecoding { index, detail } = &mut self {
            detail.name = names.get(*index).map(|n| n.as_str().into());
        }
        self
    }
    pub(crate) const fn is_decoding(&self) -> bool {
        matches!(self, Self::Decoding(_) | Self::ColumnDecoding { .. })
    }
    pub(crate) const fn retires(&self) -> bool {
        if let Self::Server { diagnostics, .. } = self {
            return diagnostics.fatal;
        }
        !matches!(
            self,
            Self::PoolBusy
                | Self::RolledBack(_)
                | Self::Shape(_)
                | Self::ParameterEncoding(_)
                | Self::Encoding(_)
                | Self::ColumnDecoding { .. }
                | Self::Decoding(_)
                | Self::MissingType
                | Self::Unsupported(_)
        )
    }
    pub(crate) fn python(&self, sent: bool, retired: bool) -> PyErr {
        let (kind, code) = match self {
            Self::Io(_) | Self::Drain => ("ConnectionError", None),
            Self::ConnectTimeout => ("TimeoutError", None),
            Self::Protocol(_) | Self::TlsDeclined => ("ProtocolError", None),
            Self::Input(_) | Self::Provider(_) => ("ConfigurationError", None),
            Self::NotificationOverflow => ("NotificationOverflowError", None),
            Self::PoolBusy => ("PoolBusyError", None),
            Self::Interface(_) => ("InterfaceError", None),
            Self::RolledBack(_) => ("TransactionLostError", None),
            Self::Encoding(_) | Self::ParameterEncoding(_) => ("EncodingError", None),
            Self::Decoding(_) | Self::ColumnDecoding { .. } => ("DecodingError", None),
            Self::Unsupported(_) | Self::MissingType => ("UnsupportedTypeError", None),
            Self::Shape(_) | Self::CopyStream(_) => ("QueryShapeError", None),
            Self::Server {
                code, diagnostics, ..
            } => (
                if diagnostics.fatal {
                    "SessionTerminatedError"
                } else {
                    server_exception(code.as_str())
                },
                Some(code.as_str()),
            ),
        };
        Python::attach(|py| -> PyResult<PyErr> {
            let class = py.import("gres.errors")?.getattr(kind)?;
            let error = if matches!(self, Self::ConnectTimeout) {
                let kwargs = pyo3::types::PyDict::new(py);
                kwargs.set_item("sent", sent)?;
                class.call((self.to_string(),), Some(&kwargs))?
            } else {
                class.call1((self.to_string(),))?
            };
            // These FATAL responses originate while waiting for the next command,
            // even if the client admitted that command before reading the frame.
            let idle_timeout = matches!(code, Some("25P03" | "57P05")) && self.retires();
            let sent = sent && !idle_timeout;
            error.setattr(
                "_dispatch_state",
                if sent { "possibly_sent" } else { "not_sent" },
            )?;
            error.setattr("_connection_invalidated", retired)?;
            if matches!(
                self,
                Self::Io(_) | Self::ConnectTimeout | Self::TlsDeclined | Self::PoolBusy
            ) || matches!(self, Self::Server { diagnostics, .. } if diagnostics.unavailable)
            {
                error.setattr("_database_unavailable", true)?;
            }
            if matches!(self, Self::RolledBack(_)) {
                error.setattr("_transaction_aborted", true)?;
            }
            if let Self::ParameterEncoding(detail) = self {
                detail.origin.label(&error)?;
                error.setattr("_phase", "encode")?;
            }
            if self.is_decoding() {
                error.setattr("_phase", "decode")?;
                if let Self::ColumnDecoding { index, detail } = self {
                    error.setattr("_column_index", index)?;
                    error.setattr("_column_name", detail.name.as_deref())?;
                }
            }
            if let Self::Provider(cause) = self {
                error.setattr("__cause__", cause.bind(py))?;
            }
            if let Some(code) = code {
                error.setattr("_sqlstate", code)?;
            }
            if let Self::Server { diagnostics, .. } = self {
                error.setattr("_message", &diagnostics.message)?;
                for (name, value) in &diagnostics.fields {
                    error.setattr(*name, value)?;
                }
                if let Some(index) = diagnostics.batch_index {
                    error.setattr("_batch_index", index)?;
                }
                if let Some(position) = diagnostics.position {
                    error.setattr("_position", position.get())?;
                }
                if let Some(position) = diagnostics.internal_position {
                    error.setattr("_internal_position", position.get())?;
                }
            }
            Ok(PyErr::from_value(error))
        })
        .unwrap_or_else(|err| PyRuntimeError::new_err(err.to_string()))
    }
}

/// Annotate a driver error at an input boundary; keep provider exceptions unchanged.
#[cold]
pub(crate) fn label_input(
    err: PyErr,
    py: Python<'_>,
    label: impl FnOnce(&Bound<'_, PyAny>) -> PyResult<String>,
) -> PyErr {
    static DRIVER: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let update = || -> PyResult<()> {
        let error = err.value(py);
        if error.is_instance(DRIVER.import(py, "gres.errors", "Error")?)? {
            let prefix = label(error)?;
            let message = error.str()?;
            error.setattr("args", (format!("{prefix}: {message}"),))?;
        }
        Ok(())
    };
    update().err().unwrap_or(err)
}

const _: () = assert!(size_of::<Failure>() <= 24);

#[cfg(test)]
mod tests {
    use super::Failure;

    #[test]
    fn failure_size_is_bounded() {
        assert_eq!(size_of::<Failure>(), 24);
    }
}
