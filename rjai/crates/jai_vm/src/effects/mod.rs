//! The local host effect provider: its state, lifecycle and effect log.

mod dispatch;
mod output;
mod policy;
#[cfg(test)]
mod tests;

use std::path::PathBuf;

use jai_comptime_protocol::{
    EffectError, EffectLog, EffectProvider, EffectRecord, HostEffectRequest, HostEffectResult,
};
pub use policy::OutputPolicy;

#[derive(Debug)]
pub struct LocalEffectProvider {
    policy: OutputPolicy,
    log: EffectLog,
    original_working_directory: Result<PathBuf, EffectError>,
    output_closed: [bool; 2],
}

impl LocalEffectProvider {
    pub fn new(policy: OutputPolicy) -> Self {
        let original_working_directory = std::env::current_dir()
            .map_err(|error| EffectError::io("capture working directory", error));
        Self {
            policy,
            log: EffectLog::default(),
            original_working_directory,
            output_closed: [false; 2],
        }
    }

    pub fn perform(&mut self, request: HostEffectRequest) -> Result<HostEffectResult, EffectError> {
        EffectProvider::perform(self, request, &mut || {})
    }
}

impl Drop for LocalEffectProvider {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "Drop has no caller for a failed fallback diagnostic"
    )]
    fn drop(&mut self) {
        if let Err(error) = self.shutdown_resources() {
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr().lock(),
                "effect provider cleanup failed: {error:?}"
            );
        }
    }
}

impl EffectProvider for LocalEffectProvider {
    fn perform(
        &mut self,
        request: HostEffectRequest,
        effect_began: &mut dyn FnMut(),
    ) -> Result<HostEffectResult, EffectError> {
        let result = self.perform_inner(&request, effect_began);
        self.log.push(EffectRecord {
            request,
            result: result.clone(),
        });
        result
    }

    fn log(&self) -> &EffectLog {
        &self.log
    }

    fn shutdown(&mut self) -> Result<(), EffectError> {
        self.shutdown_resources()
    }
}

impl LocalEffectProvider {
    fn shutdown_resources(&mut self) -> Result<(), EffectError> {
        let original = self
            .original_working_directory
            .as_ref()
            .map_err(Clone::clone)?;
        let current = std::env::current_dir();
        if !current.as_ref().is_ok_and(|current| current == original) {
            std::env::set_current_dir(original).map_err(|error| match current {
                Ok(_) => EffectError::io("restore working directory", error),
                Err(lookup) => EffectError::Failed {
                    operation: "restore working directory".into(),
                    message: format!(
                        "cannot read current directory: {lookup}; restore failed: {error}"
                    ),
                },
            })?;
        }
        Ok(())
    }
}
