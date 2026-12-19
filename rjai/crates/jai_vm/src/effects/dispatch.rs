//! Performs each host effect request.

use jai_comptime_protocol::{EffectError, HostEffectRequest, HostEffectResult};

use super::LocalEffectProvider;
use super::output::write_output;

impl LocalEffectProvider {
    /// Perform one output effect; the machine owns foreign calls and waits.
    pub(super) fn perform_inner(
        &mut self,
        request: &HostEffectRequest,
        effect_began: &mut dyn FnMut(),
    ) -> Result<HostEffectResult, EffectError> {
        match request {
            // The machine performs its own foreign calls.
            HostEffectRequest::CallForeignByName { .. } => Err(EffectError::Unsupported {
                operation: "foreign call".into(),
            }),
            HostEffectRequest::Output { bytes, error } => {
                self.policy.allows_output()?;
                effect_began();
                if *error {
                    write_output(&mut std::io::stderr(), bytes, &mut self.output_closed[1])
                } else {
                    write_output(&mut std::io::stdout(), bytes, &mut self.output_closed[0])
                }?;
                Ok(HostEffectResult::Output {
                    bytes_written: bytes.len() as u64,
                })
            },
            HostEffectRequest::CompilerWorkspace { .. } => Err(EffectError::Unsupported {
                operation: "Compiler workspace operation".into(),
            }),
        }
    }
}
