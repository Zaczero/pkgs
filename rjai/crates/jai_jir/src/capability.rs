//! Stage and backend capabilities a certified function is admitted under.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum JirCapability {
    Runtime,
    CompileTime,
    Vm,
    Llvm,
    ForeignCalls,
    Suspend,
    InlineAsm,
    RawBytes,
    DataImage,
    NativeOutput,
}

impl JirCapability {
    const fn bit(self) -> u16 {
        1 << (self as u16)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Runtime => "runtime",
            Self::CompileTime => "compile-time",
            Self::Vm => "VM",
            Self::Llvm => "LLVM",
            Self::ForeignCalls => "foreign calls",
            Self::Suspend => "suspension",
            Self::InlineAsm => "inline assembly",
            Self::RawBytes => "raw bytes",
            Self::DataImage => "data image",
            Self::NativeOutput => "native output",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JirCapabilitySet(u16);

impl JirCapabilitySet {
    pub const fn empty() -> Self {
        Self(0)
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn with(self, capability: JirCapability) -> Self {
        Self(self.0 | capability.bit())
    }

    pub const fn runtime_vm() -> Self {
        Self(
            JirCapability::Runtime.bit()
                | JirCapability::Vm.bit()
                | JirCapability::ForeignCalls.bit()
                | JirCapability::DataImage.bit()
                | JirCapability::NativeOutput.bit(),
        )
    }

    pub const fn compile_time_vm() -> Self {
        Self(
            JirCapability::CompileTime.bit()
                | JirCapability::Vm.bit()
                | JirCapability::ForeignCalls.bit()
                | JirCapability::Suspend.bit()
                | JirCapability::InlineAsm.bit()
                | JirCapability::DataImage.bit()
                | JirCapability::NativeOutput.bit(),
        )
    }

    pub const fn llvm_for(target: jai_semantic_model::Target) -> Self {
        use jai_semantic_model::TargetCpu;
        match target.cpu() {
            TargetCpu::X64 | TargetCpu::Arm64 => Self::llvm().with(JirCapability::RawBytes),
            TargetCpu::Wasm64 => Self::llvm(),
        }
    }

    pub const fn llvm() -> Self {
        Self(
            JirCapability::Runtime.bit()
                | JirCapability::Llvm.bit()
                | JirCapability::ForeignCalls.bit()
                | JirCapability::InlineAsm.bit()
                | JirCapability::DataImage.bit()
                | JirCapability::NativeOutput.bit(),
        )
    }

    pub const fn all() -> Self {
        Self(u16::MAX)
    }

    pub const fn contains(self, capability: JirCapability) -> bool {
        self.0 & capability.bit() != 0
    }

    pub const fn has_executor(self) -> bool {
        self.contains(JirCapability::Vm) || self.contains(JirCapability::Llvm)
    }
}
