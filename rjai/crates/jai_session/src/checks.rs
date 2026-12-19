//! Named static checks. A workspace takes its own copy of invocation policy;
//! configuring a child never changes its parent or its siblings.

pub use jai_comptime_protocol::CheckMode;

/// Which module implements the default program observer. A replacement can
/// have interests beyond the stock checks, so never prune its input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AutomaticCheck {
    Stock,
    Replacement,
}

#[derive(Clone, Copy, Debug)]
struct Setting {
    mode: CheckMode,
    imported_modules: bool,
}

macro_rules! checks {
    ($($host:ident { $($id:ident: $name:literal => $description:literal;)* })*) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum Check { $($($id,)*)* }

        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum CheckHost { $($host),* }

        impl CheckHost {
            pub const fn checks(self) -> &'static [Check] {
                match self { $(Self::$host => &[$(Check::$id),*],)* }
            }
        }

        impl Check {
            pub const ALL: &[Self] = &[$($(Self::$id,)*)*];

            pub const fn name(self) -> &'static str {
                match self { $($(Self::$id => $name,)*)* }
            }

            pub const fn description(self) -> &'static str {
                match self { $($(Self::$id => $description,)*)* }
            }

            pub fn named(name: &str) -> Result<Self, String> {
                match name {
                    $($($name => Ok(Self::$id),)*)*
                    _ => Err(format!("unknown check `{name}`; expected one of: {}",
                        Self::ALL.iter().map(|id| id.name()).collect::<Vec<_>>().join(", "))),
                }
            }
        }
    };
}

checks! {
    Observer {
        FormatString: "format_string" => "Literal format and argument count disagree";
        ImmediateDefer: "immediate_defer" => "Unbraced if or else runs a defer immediately";
        EnumFlagsZeroMask: "enum_flags_zero_mask" => "Flag test uses a zero mask in if or while";
    }
    Compiler {
        ForValueMutation: "for_value_mutation" => "Write changes only a loop's copy of an element";
        ReturnLocalAddress: "return_local_address" => "Address or view outlives local storage";
        UninitializedLocalRead: "uninitialized_local_read" => "First use reads a local declared with = ---";
        NoEffectStatement: "no_effect_statement" => "Defer names a procedure without calling it";
        TempStorageMisuse: "temp_storage_misuse" => "Temporary stored globally, freed or used after reset";
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CheckSettings([Setting; Check::ALL.len()]);

impl Default for CheckSettings {
    fn default() -> Self {
        Self(
            [Setting {
                mode: CheckMode::Warning,
                imported_modules: false,
            }; Check::ALL.len()],
        )
    }
}

impl CheckSettings {
    /// A failed observer must not silently bypass a requested error.
    pub fn observer_mode(&self) -> CheckMode {
        self.observer_mode_for(false)
    }

    pub(crate) fn observer_mode_for(&self, imported: bool) -> CheckMode {
        let mut mode = CheckMode::Off;
        for &check in CheckHost::Observer.checks() {
            match self.mode(check, imported) {
                CheckMode::Error => return CheckMode::Error,
                CheckMode::Warning => mode = CheckMode::Warning,
                CheckMode::Off => {},
            }
        }
        mode
    }

    pub fn set(&mut self, check: Check, mode: CheckMode, imported_modules: bool) {
        self.0[check as usize] = Setting {
            mode,
            imported_modules,
        };
    }

    pub fn mode(&self, check: Check, imported: bool) -> CheckMode {
        let setting = self.0[check as usize];
        if imported && !setting.imported_modules {
            CheckMode::Off
        } else {
            setting.mode
        }
    }
}
