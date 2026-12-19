//! Compiler-owned Preload constants and Runtime_Support parameters. All are
//! selected per workspace and freeze only when the program consumes them.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
/// A compiler-owned runtime binding.
pub enum RuntimeDefinition {
    /// The `DEFINE_SYSTEM_ENTRY_POINT` formal.
    SystemEntryPoint,
    /// The `DEFINE_INITIALIZATION` formal.
    Initialization,
    /// The `ENABLE_BACKTRACE_ON_CRASH` formal.
    BacktraceOnCrash,
    /// A Preload constant, independent of the chosen startup provider.
    TemporaryStorageSize,
}

impl RuntimeDefinition {
    /// Match by name: a replacement can omit, add or reorder formals.
    pub fn module_parameter(name: &str) -> Option<Self> {
        [
            Self::SystemEntryPoint,
            Self::Initialization,
            Self::BacktraceOnCrash,
        ]
        .into_iter()
        .find(|formal| formal.source_name() == name)
    }

    /// The Jai name of the parameter or Preload constant.
    pub const fn source_name(self) -> &'static str {
        match self {
            Self::SystemEntryPoint => "DEFINE_SYSTEM_ENTRY_POINT",
            Self::Initialization => "DEFINE_INITIALIZATION",
            Self::BacktraceOnCrash => "ENABLE_BACKTRACE_ON_CRASH",
            Self::TemporaryStorageSize => "TEMPORARY_STORAGE_SIZE",
        }
    }
}

impl std::fmt::Display for RuntimeDefinition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.source_name())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeStartupIntent {
    Hosted,
    Direct,
}

pub fn runtime_startup_intent(
    target: &crate::FrozenTarget,
    requested_name: &str,
    linker_arguments: &[String],
) -> RuntimeStartupIntent {
    let requested_name = requested_name.trim();
    let explicitly_selects_direct_entry = !requested_name.is_empty()
        && linker_arguments
            .iter()
            .enumerate()
            .any(|(i, arg)| match arg.as_str() {
                "-e" | "--entry" => linker_arguments
                    .get(i + 1)
                    .is_some_and(|symbol| symbol == requested_name),
                _ => {
                    arg.strip_prefix("-e")
                        .or_else(|| arg.strip_prefix("--entry="))
                        == Some(requested_name)
                },
            });
    if target.freestanding() || explicitly_selects_direct_entry {
        RuntimeStartupIntent::Direct
    } else {
        RuntimeStartupIntent::Hosted
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeDefinitionValue {
    Flag(bool),
    Bytes(i64),
}

/// The values available to a workspace, independent of which it consumes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeDefinitionInputs {
    system_entry_point: bool,
    initialization: bool,
    backtrace_on_crash: bool,
    temporary_storage_size: i64,
}

impl RuntimeDefinitionInputs {
    /// `startup` is absent for non-program outputs. Those still supply the
    /// initialization API unless definitions are explicitly omitted.
    pub fn new(
        startup: Option<RuntimeStartupIntent>,
        omitted: bool,
        backtrace_on_crash: bool,
        temporary_storage_size: i64,
    ) -> Self {
        Self {
            system_entry_point: !omitted && startup == Some(RuntimeStartupIntent::Hosted),
            initialization: !omitted,
            backtrace_on_crash,
            temporary_storage_size,
        }
    }

    pub fn value(self, binding: RuntimeDefinition) -> RuntimeDefinitionValue {
        use RuntimeDefinitionValue::{Bytes, Flag};
        match binding {
            RuntimeDefinition::SystemEntryPoint => Flag(self.system_entry_point),
            RuntimeDefinition::Initialization => Flag(self.initialization),
            RuntimeDefinition::BacktraceOnCrash => Flag(self.backtrace_on_crash),
            RuntimeDefinition::TemporaryStorageSize => Bytes(self.temporary_storage_size),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FrozenTarget;

    #[test]
    fn runtime_definition_defaults_follow_purpose_and_startup() {
        use RuntimeDefinition::{BacktraceOnCrash, Initialization, SystemEntryPoint};
        use RuntimeStartupIntent::{Direct, Hosted};
        let actuals = |startup, omitted| {
            let inputs = RuntimeDefinitionInputs::new(startup, omitted, false, 5120);
            [SystemEntryPoint, Initialization, BacktraceOnCrash]
                .map(|binding| inputs.value(binding))
        };
        let flags = |values: [bool; 3]| values.map(RuntimeDefinitionValue::Flag);
        assert_eq!(actuals(Some(Hosted), false), flags([true, true, false]));
        assert_eq!(actuals(Some(Direct), false), flags([false, true, false]));
        assert_eq!(actuals(None, false), flags([false, true, false]));
        assert_eq!(actuals(Some(Hosted), true), flags([false, false, false]));
    }

    #[test]
    fn direct_entry_request_matches_the_selected_name_including_main() {
        let hosted_target = FrozenTarget::default();
        assert_eq!(
            runtime_startup_intent(&hosted_target, "main", &[]),
            RuntimeStartupIntent::Hosted
        );
        assert_eq!(
            runtime_startup_intent(&hosted_target, "main", &["-e".into(), "main".into()]),
            RuntimeStartupIntent::Direct
        );
        assert_eq!(
            runtime_startup_intent(&hosted_target, "worker", &[
                "--entry".into(),
                "worker".into()
            ]),
            RuntimeStartupIntent::Direct
        );
        assert_eq!(
            runtime_startup_intent(&hosted_target, "main", &["-e".into(), "worker".into()]),
            RuntimeStartupIntent::Hosted
        );

        for arg in ["-ekernel_entry", "--entry=kernel_entry"] {
            assert_eq!(
                runtime_startup_intent(&hosted_target, "kernel_entry", &[
                    arg.into(),
                    "-Tlink.ld".into()
                ]),
                RuntimeStartupIntent::Direct
            );
        }

        let freestanding_target = FrozenTarget::resolve(
            crate::Target::LinuxX64,
            Some("x86_64-unknown-none"),
            crate::TargetDelivery::CustomObject,
        )
        .unwrap();
        assert_eq!(
            runtime_startup_intent(&freestanding_target, "main", &[]),
            RuntimeStartupIntent::Direct
        );
    }
}
