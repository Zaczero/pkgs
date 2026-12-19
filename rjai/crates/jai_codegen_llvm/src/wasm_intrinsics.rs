#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WasmMemoryIntrinsic {
    Size,
    Grow,
}

impl WasmMemoryIntrinsic {
    pub(crate) fn from_symbol(symbol: &str) -> Option<Self> {
        match symbol {
            "llvm.wasm.memory.size.i64" => Some(Self::Size),
            "llvm.wasm.memory.grow.i64" => Some(Self::Grow),
            _ => None,
        }
    }

    pub(crate) fn is_unsupported_memory32(symbol: &str) -> bool {
        matches!(
            symbol,
            "llvm.wasm.memory.size.i32" | "llvm.wasm.memory.grow.i32"
        )
    }

    pub(crate) fn symbol(self) -> &'static str {
        match self {
            Self::Size => "llvm.wasm.memory.size.i64",
            Self::Grow => "llvm.wasm.memory.grow.i64",
        }
    }

    pub(crate) fn parameters(self) -> &'static [u32] {
        match self {
            Self::Size => &[32],
            Self::Grow => &[32, 64],
        }
    }
}
