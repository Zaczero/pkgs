//! Materialize Jai places only for values crossing the selected region boundary.
use jai_asm_x64::InlineAsmByteRanges as Bytes;
use jai_jir::{
    InlineAsmBinding, InlineAsmBindingDestination as Destination, InlineAsmRegion,
    InlineAsmStatement, InlineAsmStatementKind,
};

use super::*;

impl Body<'_, '_, '_> {
    pub(super) fn assembly(&mut self, id: LocalStmtId) -> Result<()> {
        let fact = self
            .frame
            .checked
            .assemblies
            .last_for(id)
            .ok_or(LowerError::InvalidInput("missing checked assembly"))?;
        let fact = match fact {
            jai_check::CheckedAssembly::Instructions(region) => region,
            jai_check::CheckedAssembly::RawBytes(bytes) => {
                if self.work.stage() == ExecutableStage::CompileTime {
                    return Err(LowerError::Unsupported {
                        operation: "#bytes execution at compile time",
                        span: Some(self.frame.ir.stmt_span(id)),
                    }
                    .into());
                }
                // An optional fixup can be a typed empty array. There is
                // no machine instruction to append in that case.
                if !bytes.is_empty() {
                    self.builder
                        .append_raw_bytes(self.here()?, bytes.to_vec(), None)?;
                }
                return Ok(());
            },
        };
        let mut region = InlineAsmRegion {
            body_range: fact.body,
            body: String::from_utf8_lossy(self.frame.ir.text(fact.body)).into_owned(),
            feature_range: None,
            declared_features: fact.features.clone(),
            pins: Vec::new(),
            statements: fact
                .instructions
                .iter()
                .map(|(range, plan)| InlineAsmStatement {
                    kind: InlineAsmStatementKind::Instruction,
                    range: *range,
                    mnemonic: None,
                    width: None,
                    operands: Vec::new(),
                    plan: Some(plan.clone()),
                })
                .collect(),
            bindings: fact
                .bindings
                .iter()
                .map(|b| InlineAsmBinding {
                    name: b.spec.name.clone(),
                    class: b.spec.class,
                    fixed_register: b.spec.fixed_register,
                    value_extent: b.spec.value_extent,
                    storage_extent: None,
                    source_value: None,
                    destination: Destination::None,
                    range: b.range,
                })
                .collect(),
        };
        let block = self.here()?;
        let mut inputs = Vec::new();
        let mut outputs = Vec::new();
        let mut places = Vec::new();
        for (index, b) in fact.bindings.iter().enumerate() {
            let (local, scratch) = match b.source {
                AsmBindingSource::Unused => continue,
                // Selected constants cannot be written, so their only effect
                // is a read. No place or scratch retention is involved.
                AsmBindingSource::Constant { ty, value } => {
                    let value = self.constant(value, ty)?;
                    region.bindings[index].source_value = Some(value);
                    inputs.push(value);
                    continue;
                },
                AsmBindingSource::Local(slot) => (slot, false),
                AsmBindingSource::Scratch(slot) => (slot, true),
            };
            let slot = index as u32;
            let retained = scratch && self.frame.facts.retained_asm.contains(local.index());
            let ty = self.frame.checked.locals[local].ty;
            // An explicit XMM operation in an AVX region may define a
            // persistent scratch backed by a full YMM-sized Jai local.
            if retained && b.spec.class == jai_asm_x64::InlineAsmRegisterClass::Vec {
                let size = self.work.bridge.layout(ty)?.size;
                region.bindings[index].storage_extent = Some(
                    u8::try_from(size)
                        .map_err(|_| LowerError::InvalidInput("invalid vector scratch size"))?,
                );
            }
            let bank = region
                .binding_transport_extent(slot)
                .ok_or(LowerError::InvalidInput("missing register transport"))?;
            if retained {
                let place = self.local(local)?;
                let zero = self.default_value(ty)?;
                self.builder.append_store(block, place, zero, None)?;
            }
            let Some(boundary) = region.binding_boundary(slot, bank, &Bytes::empty()) else {
                continue;
            };
            if scratch && !retained {
                if !boundary.incoming.is_empty() {
                    // A fresh scratch starts with zero in all incoming lanes.
                    // The transport zero-extends the scalar to the register bank.
                    let zero = self.default_value(TypeId::U64)?;
                    inputs.push(zero);
                    region.bindings[index].source_value = Some(zero);
                }
                continue;
            };
            let place = self.local(local)?;
            let writes = !boundary.possible_writes.is_empty();
            let needs_input = if writes {
                region
                    .binding_boundary(
                        slot,
                        bank,
                        &Bytes::prefix(b.spec.value_extent.unwrap_or(bank)),
                    )
                    .is_some_and(|b| !b.incoming.is_empty())
            } else {
                !boundary.incoming.is_empty()
            };
            if needs_input {
                let value = self.builder.append_load(block, place, None)?;
                inputs.push(value);
                region.bindings[index].source_value = Some(value);
            }
            region.bindings[index].destination = if writes {
                outputs.push(self.work.bridge.ty(self.frame.checked.locals[local].ty)?);
                places.push(place);
                Destination::Place(place)
            } else {
                Destination::SourcePlace(place)
            };
        }
        if fact.instructions.is_empty() {
            return Ok(());
        }
        let results =
            self.builder
                .append_inline_asm(block, region, inputs, outputs, Vec::new(), None)?;
        for (place, value) in places.into_iter().zip(results) {
            self.builder.append_store(block, place, value, None)?;
        }
        Ok(())
    }
}
