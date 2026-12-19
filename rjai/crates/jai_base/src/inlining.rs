//! Inlining requests apply to individual calls as well as definitions.
//! A procedure that owns its return sequence can never be inlined.

/// Source-requested inlining policy. It does not change a procedure's type.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Inlining {
    #[default]
    Automatic,
    Always,
    Never,
}

/// A property of a procedure definition, not of its callable type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProcedurePolicy {
    Ordinary(Inlining),
    /// `#no_call`: a complete raw body, including any return sequence.
    NoCall,
}

impl Default for ProcedurePolicy {
    fn default() -> Self {
        Self::Ordinary(Inlining::Automatic)
    }
}

impl ProcedurePolicy {
    pub const fn is_no_call(self) -> bool {
        matches!(self, Self::NoCall)
    }

    /// An explicit call-site request overrides an ordinary definition only.
    pub fn inlining_at(self, request: Inlining) -> Inlining {
        match self {
            Self::NoCall => Inlining::Never,
            Self::Ordinary(hint) if request == Inlining::Automatic => hint,
            Self::Ordinary(_) => request,
        }
    }
}
