// Generated from schema/compiler.ron; ABI version 1.

/// Jai's `Compilation_Phase`: the phase a `Message_Phase` reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CompilationPhase {
    AllSourceCodeParsed,
    TypecheckedAllWeCan,
    AllTargetCodeBuilt,
    PreWriteExecutable,
    PostWriteExecutable,
    ReadyForCustomLinkCommand,
}

impl CompilationPhase {
    pub const fn value(self) -> u32 {
        match self {
            Self::AllSourceCodeParsed => 0,
            Self::TypecheckedAllWeCan => 1,
            Self::AllTargetCodeBuilt => 2,
            Self::PreWriteExecutable => 3,
            Self::PostWriteExecutable => 4,
            Self::ReadyForCustomLinkCommand => 5,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::AllSourceCodeParsed => "ALL_SOURCE_CODE_PARSED",
            Self::TypecheckedAllWeCan => "TYPECHECKED_ALL_WE_CAN",
            Self::AllTargetCodeBuilt => "ALL_TARGET_CODE_BUILT",
            Self::PreWriteExecutable => "PRE_WRITE_EXECUTABLE",
            Self::PostWriteExecutable => "POST_WRITE_EXECUTABLE",
            Self::ReadyForCustomLinkCommand => "READY_FOR_CUSTOM_LINK_COMMAND",
        }
    }
}
