use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForeignValuePosition {
    Argument(usize),
    Result,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForeignValueClass {
    Integer,
    Floating,
    Pointer,
    Aggregate,
    Mixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForeignValueLayout {
    pub size: u64,
    pub alignment: u64,
    pub class: ForeignValueClass,
}

pub(crate) fn format_loader_error(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

#[derive(Debug, thiserror::Error)]
pub enum FfiError {
    #[error("invalid dynamic library path `{}`", .0.display())]
    InvalidLibraryPath(PathBuf),
    /// The stock Linux loader would reinterpret a compiler-selected filename.
    #[error("literal dynamic library filename `{}` contains loader token `${token}`; choose a deployment path without recognized loader tokens for this load", .path.display())]
    LoaderTokenInLiteralPath { path: PathBuf, token: &'static str },
    #[error("cannot load host library `{identity}`: {message}")]
    Load { identity: String, message: String },
    /// An exact store-local reservation, not authority to use its handle.
    #[error("cannot load host library `{identity}`: library load is already in progress")]
    LoadInProgress {
        identity: String,
        id: crate::LibraryId,
    },
    #[error(
        "cannot close dynamic library `{identity}` while {active_uses} dependent use(s) remain"
    )]
    LibraryInUse {
        identity: String,
        active_uses: usize,
    },
    #[error("cannot issue a library claim to a retired callback")]
    CallbackRetired,
    #[error("cannot resolve symbol `{symbol}` in `{identity}`: {message}")]
    Symbol {
        identity: String,
        symbol: String,
        message: String,
    },
    #[error("cannot call dynamic symbol: {0}")]
    Call(String),
    #[error("{}", jai_semantic_model::render_layout_failure(&.0.cause))]
    Layout(jai_semantic_model::LayoutFailure),
    #[error(
        "foreign call `{call}` {position} has source layout ({source_layout}) but host C ABI requires ({host}): {detail}"
    )]
    ForeignLayoutMismatch {
        call: String,
        position: ForeignValuePosition,
        source_layout: ForeignValueLayout,
        host: ForeignValueLayout,
        detail: String,
    },
}

impl FfiError {
    pub(crate) fn from_abi(error: jai_abi::AbiError) -> Self {
        match error {
            jai_abi::AbiError::Layout(error) => Self::Layout(error.into_failure()),
            other => Self::Call(format!("host C ABI signature failed: {other:?}")),
        }
    }
}

impl std::fmt::Display for ForeignValuePosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Argument(index) => write!(f, "argument {index}"),
            Self::Result => f.write_str("result"),
        }
    }
}

impl std::fmt::Display for ForeignValueLayout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "size {}, alignment {}, class {:?}",
            self.size, self.alignment, self.class
        )
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use super::format_loader_error;

    #[derive(Debug)]
    struct ChainedError {
        message: &'static str,
        source: Option<Box<Self>>,
    }

    impl fmt::Display for ChainedError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.message)
        }
    }

    impl std::error::Error for ChainedError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn std::error::Error + 'static))
        }
    }

    #[test]
    fn formats_loader_errors_without_a_source() {
        let error = std::io::Error::other("cannot open shared object");

        assert_eq!(format_loader_error(&error), "cannot open shared object");
    }

    #[test]
    fn formats_each_loader_error_source_in_order() {
        let error = ChainedError {
            message: "dlsym failed",
            source: Some(Box::new(ChainedError {
                message: "library.so: undefined symbol: jai_missing",
                source: Some(Box::new(ChainedError {
                    message: "loader detail",
                    source: None,
                })),
            })),
        };

        assert_eq!(
            format_loader_error(&error),
            "dlsym failed: library.so: undefined symbol: jai_missing: loader detail"
        );
    }
}
