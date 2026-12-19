//! Source procedure identity shared by checking and reflection. Executable
//! signatures track the calling convention and hidden context separately.

bitflags::bitflags! {
    /// Jai procedure directives retained in a structural signature key.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct ProcFlags: u8 {
        const C_CALL = 1 << 0;
        const EXPAND = 1 << 1;
        const INTRINSIC = 1 << 2;
        /// Bodyless postfix declaration in a hosted runtime, not an entry selector.
        const ENTRY_POINT = 1 << 3;
        const NO_CONTEXT = 1 << 4;
        const SYMMETRIC = 1 << 5;
        const MUST = 1 << 6;
        const COMPILER = 1 << 7;
    }
}

impl ProcFlags {
    pub fn suffixes(self) -> impl Iterator<Item = &'static str> {
        [
            (ProcFlags::C_CALL, " #c_call"),
            (ProcFlags::EXPAND, " #expand"),
            (ProcFlags::INTRINSIC, " #intrinsic"),
            (ProcFlags::ENTRY_POINT, " #entry_point"),
            (ProcFlags::NO_CONTEXT, " #no_context"),
            (ProcFlags::SYMMETRIC, " #symmetric"),
            (ProcFlags::MUST, " #must"),
            (ProcFlags::COMPILER, " #compiler"),
        ]
        .into_iter()
        .filter_map(move |(flag, label)| self.contains(flag).then_some(label))
    }

    /// Separate ABI choices from source directives, including procedure-wide
    /// `#must` (which is not a per-return annotation).
    pub fn directives(self) -> ProcedureDirectives {
        ProcedureDirectives(self - (Self::C_CALL | Self::NO_CONTEXT))
    }
}

/// The ABI flags cannot be supplied twice, even on synthetic signatures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProcedureDirectives(ProcFlags);

impl ProcedureDirectives {
    pub fn flags(self) -> ProcFlags {
        self.0
    }

    /// Context occupies bit zero in type fingerprints. C_CALL (the only
    /// flag at that bit) is carried separately by the calling convention.
    pub fn identity_flags(self, context: bool) -> u8 {
        self.0.bits() | u8::from(context)
    }
}

/// Policy captured by semantic analysis for one workspace.
///
/// `enable_auto_dereference` controls only supplied-call argument
/// loads; member access and other ordinary conversions keep their own rules.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ArgumentConversionPolicy {
    #[default]
    Enabled,
    Disabled,
}

impl ArgumentConversionPolicy {
    pub const fn from_enabled(enabled: bool) -> Self {
        if enabled {
            Self::Enabled
        } else {
            Self::Disabled
        }
    }

    pub const fn is_enabled(self) -> bool {
        matches!(self, Self::Enabled)
    }
}
