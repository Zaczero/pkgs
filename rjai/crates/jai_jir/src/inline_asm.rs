//! Inline-assembly regions carried intact from source to native backends.

use jai_asm_x64::{
    InlineAsmByteRanges, InlineAsmFixedRegister, InlineAsmOperandRole, InlineAsmRegisterClass,
};

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmStatementKind {
    Instruction,
    Binding,
    Pin,
    Empty,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmOperandKind {
    Name,
    Register,
    RegisterClass,
    Immediate,
    Memory,
    Pinned,
    Other,
}

/// Where an inline-assembly binding's value comes from and, when applicable,
/// where the instruction writes its result.
///
/// Keeping the source place and writeback destination together prevents a
/// writeback binding from silently having no destination. `SourcePlace` is a
/// read-only authored binding; `Place` writes a result to backing storage,
/// while `Result` exposes it through the instruction's result vector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmBindingDestination {
    None,
    SourcePlace(PlaceId),
    Place(PlaceId),
    Result,
}

impl InlineAsmBindingDestination {
    pub const fn source_place(self) -> Option<PlaceId> {
        match self {
            Self::SourcePlace(place) | Self::Place(place) => Some(place),
            Self::None | Self::Result => None,
        }
    }

    pub const fn writes_back(self) -> bool {
        matches!(self, Self::Place(_) | Self::Result)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmBinding {
    pub name: String,
    pub class: InlineAsmRegisterClass,
    pub fixed_register: Option<InlineAsmFixedRegister>,
    /// Source storage extent in bytes for a typed binding; scratch has none.
    pub value_extent: Option<u8>,
    /// Backing extent for compiler-created persistent vector scratch storage.
    pub storage_extent: Option<u8>,
    /// Initial value passed to this assembly region, from an authored local
    /// or persistent scratch backing.
    pub source_value: Option<ValueId>,
    pub destination: InlineAsmBindingDestination,
    pub range: TextRange,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InlineAsmBindingBoundary {
    pub incoming: InlineAsmByteRanges,
    pub possible_writes: InlineAsmByteRanges,
}

impl InlineAsmBindingBoundary {
    pub fn role(&self) -> InlineAsmOperandRole {
        match (self.incoming.is_empty(), self.possible_writes.is_empty()) {
            (false, false) => InlineAsmOperandRole::UseDef,
            (false, true) => InlineAsmOperandRole::Use,
            (true, false) => InlineAsmOperandRole::Def,
            (true, true) => InlineAsmOperandRole::Use,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmPin {
    pub name: String,
    pub register: InlineAsmFixedRegister,
    pub range: TextRange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmOperand {
    pub kind: InlineAsmOperandKind,
    pub range: TextRange,
    pub pin: Option<TextRange>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmStatement {
    pub kind: InlineAsmStatementKind,
    pub range: TextRange,
    pub mnemonic: Option<TextRange>,
    pub width: Option<TextRange>,
    pub operands: Vec<InlineAsmOperand>,
    pub plan: Option<jai_asm_x64::InlineAsmInstructionPlan>,
}

impl InlineAsmRegion {
    pub fn statement_text(&self, statement: &InlineAsmStatement) -> Option<&str> {
        self.body_text(statement.range)
    }

    pub fn operand_text(&self, statement: &InlineAsmStatement, index: usize) -> Option<&str> {
        self.body_text(statement.operands.get(index)?.range)
    }

    /// Storage/register transport for the binding, independent of its byte effects.
    pub fn binding_transport_extent(&self, slot: u32) -> Option<u8> {
        let binding = self.bindings.get(slot as usize)?;
        match binding.class {
            InlineAsmRegisterClass::Gpr => Some(8),
            InlineAsmRegisterClass::Vec => {
                let working_extent = self
                    .statements
                    .iter()
                    .filter_map(|statement| statement.plan.as_ref())
                    .flat_map(|plan| &plan.effects().bindings)
                    .filter(|effect| effect.slot == slot)
                    .map(|effect| effect.width_bytes)
                    .max()
                    .unwrap_or(0);
                Some(
                    binding
                        .value_extent
                        .unwrap_or(0)
                        .max(binding.storage_extent.unwrap_or(0))
                        .max(working_extent)
                        .max(jai_asm_x64::InlineAsmVectorWidth::Xmm128.bytes()),
                )
            },
            InlineAsmRegisterClass::Str | InlineAsmRegisterClass::Mask => None,
        }
    }

    /// Derive the input and output effects at this region boundary from its
    /// selected plans and the bytes the region must export.
    pub fn binding_boundary(
        &self,
        slot: u32,
        bank_extent: u8,
        demanded_output: &InlineAsmByteRanges,
    ) -> Option<InlineAsmBindingBoundary> {
        let mut incoming = demanded_output.intersect_prefix(bank_extent);
        let mut possible_writes = InlineAsmByteRanges::empty();
        let mut selected = false;
        for statement in self.statements.iter().rev() {
            let Some(effect) = statement.plan.as_ref().and_then(|plan| {
                plan.effects()
                    .bindings
                    .iter()
                    .find(|effect| effect.slot == slot)
            }) else {
                continue;
            };
            selected |= !effect.access.is_empty();
            let reads = effect.access.reads.intersect_prefix(bank_extent);
            let definite_writes = effect.access.definite_writes.intersect_prefix(bank_extent);
            let writes = effect.access.possible_writes.intersect_prefix(bank_extent);
            incoming = incoming.subtract(&definite_writes).union(&reads);
            possible_writes = possible_writes.union(&writes);
        }
        if !selected && incoming.is_empty() {
            return None;
        }
        Some(InlineAsmBindingBoundary {
            incoming,
            possible_writes,
        })
    }

    pub fn required_features(&self) -> Vec<jai_asm_x64::InlineAsmFeature> {
        let mut features = self.declared_features.clone();
        if self.bindings.iter().any(|binding| {
            binding.class == InlineAsmRegisterClass::Vec
                && (binding.value_extent == Some(32) || binding.storage_extent == Some(32))
        }) && !features.contains(&jai_asm_x64::InlineAsmFeature::Avx)
        {
            // Native YMM loads and stores are part of the binding's transport
            // contract, even when its selected instruction uses an XMM view.
            features.push(jai_asm_x64::InlineAsmFeature::Avx);
        }
        for feature in self
            .statements
            .iter()
            .filter_map(|statement| statement.plan.as_ref())
            .flat_map(|plan| &plan.effects().cpuid_features)
        {
            if !features.contains(feature) {
                features.push(*feature);
            }
        }
        features
    }

    pub fn required_feature_names(&self) -> Vec<String> {
        self.required_features()
            .into_iter()
            .filter_map(|feature| {
                if feature == jai_asm_x64::InlineAsmFeature::Baseline {
                    return None;
                }
                Some(
                    feature
                        .source_name()
                        .map_or_else(|| format!("{feature:?}"), str::to_owned),
                )
            })
            .collect()
    }

    fn body_text(&self, range: TextRange) -> Option<&str> {
        let start = range.start.checked_sub(self.body_range.start)? as usize;
        let end = range.end.checked_sub(self.body_range.start)? as usize;
        self.body.get(start..end)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmRegion {
    pub body_range: TextRange,
    pub feature_range: Option<TextRange>,
    /// Lossless source text for the body, excluding the braces. Ranges remain
    /// the source-of-truth for diagnostics; the payload lets a native backend
    /// lower the region without retaining the entire source file.
    pub body: String,
    pub bindings: Vec<InlineAsmBinding>,
    pub pins: Vec<InlineAsmPin>,
    pub declared_features: Vec<jai_asm_x64::InlineAsmFeature>,
    pub statements: Vec<InlineAsmStatement>,
}
