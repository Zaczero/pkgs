//! Whether the local effect provider may emit output.

use jai_comptime_protocol::EffectError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OutputPolicy {
    #[default]
    Allow,
    Deny,
}

impl OutputPolicy {
    pub(super) fn allows_output(&self) -> Result<(), EffectError> {
        match self {
            Self::Allow => Ok(()),
            Self::Deny => Err(EffectError::Denied {
                operation: "output".into(),
            }),
        }
    }
}
