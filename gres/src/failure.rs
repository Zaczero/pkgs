//! Distinguish synchronized SQL errors from transport loss and invalid messages.
use std::io;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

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
    #[error("{0}")]
    Shape(&'static str),
    #[error("{0}")]
    Encoding(&'static str),
    #[error("{message}")]
    ParameterEncoding {
        message: &'static str,
        origin: Box<crate::bindings::Origin>,
    },
    #[error("{0}")]
    Decoding(&'static str),
    #[error("{message}")]
    ColumnDecoding {
        message: &'static str,
        index: usize,
        name: Option<Box<str>>,
    },
    #[error("no binary codec for PostgreSQL type OID {0}")]
    Unsupported(u32),
    #[error("a described PostgreSQL type no longer exists")]
    MissingType,
    #[error("{0}")]
    CopyStream(&'static str),
    #[error("unread data exceeded the early-close drain budget; session closed")]
    Drain,
    #[error("{message}")]
    Server {
        code: String,
        message: String,
        diagnostics: Box<ServerDiagnostics>,
    },
}
/// Optional structured fields from ErrorResponse. Keep the common Result representation small.
#[derive(Debug, Default)]
pub(crate) struct ServerDiagnostics {
    fields: Vec<(&'static str, String)>,
    position: Option<std::num::NonZeroUsize>,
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
    pub(crate) fn server(mut body: &[u8]) -> Result<Self, Self> {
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
                .ok_or(Self::Protocol("unterminated server error field"))?;
            let text =
                str::from_utf8(value).map_err(|_| Self::Protocol("invalid UTF-8 server error"))?;
            match tag {
                b'M' => message = Some(text.to_owned()),
                b'C' => code = Some(text.to_owned()),
                b'S' if severity.is_none() => severity = Some(text),
                b'V' => severity = Some(text),
                b'P' => {
                    diagnostics.position = Some(
                        text.parse()
                            .map_err(|_| Self::Protocol("invalid server error position"))?,
                    );
                },
                _ => {
                    let name = match tag {
                        b'D' => "_detail",
                        b'H' => "_hint",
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
            diagnostics.fields.push(("_severity", severity.to_owned()));
        }
        Ok(Self::Server {
            diagnostics: Box::new(diagnostics),
            message: message.ok_or(Self::Protocol("missing server message"))?,
            code: code.ok_or(Self::Protocol("missing SQLSTATE"))?,
        })
    }
    /// Label only recoverable conversion errors. Protocol corruption still retires the session.
    pub(crate) fn at_column(self, index: usize) -> Self {
        if let Self::Decoding(message) = self {
            Self::ColumnDecoding {
                message,
                index,
                name: None,
            }
        } else {
            self
        }
    }
    pub(crate) fn with_columns(mut self, layout: &crate::rows::Layout) -> Self {
        if let Self::ColumnDecoding { index, name, .. } = &mut self {
            *name = layout.names.get(*index).map(|n| n.as_str().into());
        }
        self
    }
    pub(crate) const fn is_decoding(&self) -> bool {
        matches!(self, Self::Decoding(_) | Self::ColumnDecoding { .. })
    }
    pub(crate) const fn retires(&self) -> bool {
        !matches!(
            self,
            Self::PoolBusy
                | Self::Shape(_)
                | Self::Server { .. }
                | Self::ParameterEncoding { .. }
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
            Self::Encoding(_) | Self::ParameterEncoding { .. } => ("EncodingError", None),
            Self::Decoding(_) | Self::ColumnDecoding { .. } => ("DecodingError", None),
            Self::Unsupported(_) | Self::MissingType => ("UnsupportedTypeError", None),
            Self::Shape(_) | Self::CopyStream(_) => ("QueryShapeError", None),
            Self::Server { code, .. } => (server_exception(code), Some(code.as_str())),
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
            error.setattr(
                "_dispatch_state",
                if sent { "possibly_sent" } else { "not_sent" },
            )?;
            error.setattr("_connection_invalidated", retired)?;
            if let Self::ParameterEncoding { origin, .. } = self {
                origin.as_key().label(&error)?;
                error.setattr("_phase", "encode")?;
            }
            if self.is_decoding() {
                error.setattr("_phase", "decode")?;
                if let Self::ColumnDecoding { index, name, .. } = self {
                    error.setattr("_column_index", index)?;
                    error.setattr("_column_name", name.as_deref())?;
                }
            }
            if let Self::Provider(cause) = self {
                error.setattr("__cause__", cause.bind(py))?;
            }
            if let Some(code) = code {
                error.setattr("_sqlstate", code)?;
            }
            if let Self::Server {
                message,
                diagnostics,
                ..
            } = self
            {
                error.setattr("_message", message)?;
                for (name, value) in &diagnostics.fields {
                    error.setattr(*name, value)?;
                }
                if let Some(position) = diagnostics.position {
                    error.setattr("_position", position.get())?;
                }
            }
            Ok(PyErr::from_value(error))
        })
        .unwrap_or_else(|err| PyRuntimeError::new_err(err.to_string()))
    }
}
