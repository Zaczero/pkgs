//! Execution-level runtime check policy shared by CTFE and native codegen.

/// Runtime policy used by the CTFE and code-generation engines. The public
/// `Build_Options` members remain distinct Jai enum types; they are converted to
/// this execution policy only after their source type has been resolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeCheckMode {
    OFF,
    ON,
    ALWAYS,
    NONFATAL,
    FATAL,
}
