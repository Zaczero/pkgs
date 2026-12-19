//! JIR function → [`Code`]: slots, type-specialized operations and place
//! address recipes, computed once per executable body.

mod compiler_api;
mod execution_resource;
mod instruction;
mod ops;
mod places;
mod representation;
mod terminator;

use std::collections::BTreeMap;

use jai_jir::{ExecutableBodyKey, Function, InstructionKind, PlaceId, ValueId};
use jai_semantic_model::{Type, TypeId};
use ops::SwitchTable;
pub(super) use ops::{
    ArrayDataCount, ArraySource, CallTarget, Code, DescriptorLayout, EffectSite, ForeignSite,
    ForeignTarget, IndexBound, NativeCall, Op,
};
pub(super) use places::{Recipe, Root, Step};
pub(super) use representation::{Kind, Slot, Width, resolved};

use super::asm::AsmSite;
use super::{ExecutableInputProduct, Fault, Image, Machine, asm, exec};

/// A stack root retains its own extent even when packed into a private frame.
#[derive(Clone, Copy, Debug)]
pub(super) struct PrivateAllocation {
    pub offset: u64,
    pub size: u64,
}

impl PrivateAllocation {
    /// Validate the complete projection relative to the allocation before
    /// translating it to a range in the activation's backing storage.
    pub(super) fn range(
        self,
        displacement: i128,
        bytes: usize,
        frame_size: usize,
    ) -> Result<std::ops::Range<usize>, Fault> {
        let remaining = (frame_size as u64)
            .checked_sub(self.offset)
            .ok_or_else(|| Fault::new("private allocation starts outside its frame"))?;
        let relative = super::memory::checked_allocation_offset(
            displacement,
            bytes as u64,
            self.size.min(remaining),
        )?;
        let start = (self.offset + relative) as usize;
        Ok(start..start + bytes)
    }
}

struct FrameRegion {
    size: u64,
    align: u64,
    private_candidate: bool,
}

struct Decoder<'m, 'i, 'f> {
    machine: &'m mut Machine,
    registers: &'m mut super::Registers,
    image: &'i Image<'i>,
    product: std::sync::Arc<ExecutableInputProduct>,
    key: &'f ExecutableBodyKey,
    function: &'f Function,
    slots: Vec<(Slot, Kind)>,
    slot_bytes: u32,
    recipes: Vec<Recipe>,
    place_recipes: BTreeMap<PlaceId, u32>,
    // Original allocation order and alignment; decode assigns backing after all uses are known.
    regions: Vec<FrameRegion>,
    frame_bytes: u64,
    frame_align: u64,
    region_layouts: Vec<places::RegionLayout>,
    moves: Vec<Vec<(Slot, Slot, u32)>>,
    switches: Vec<SwitchTable>,
    foreign: Vec<ForeignSite>,
    native_signatures:
        BTreeMap<jai_ffi::NativeSignatureKey, std::sync::Arc<jai_ffi::NativeSignature>>,
    asm: Vec<AsmSite>,
    effects: Vec<EffectSite>,
}

pub(super) fn decode<'f>(
    machine: &mut Machine,
    registers: &mut super::Registers,
    image: &Image<'_>,
    key: &'f ExecutableBodyKey,
    function: &'f Function,
    product: std::sync::Arc<ExecutableInputProduct>,
) -> Result<Code, Fault> {
    let mut decoder = Decoder {
        machine,
        registers,
        image,
        product: std::sync::Arc::clone(&product),
        key,
        function,
        slots: Vec::with_capacity(function.values.len()),
        slot_bytes: 0,
        recipes: Vec::new(),
        place_recipes: BTreeMap::new(),
        regions: Vec::new(),
        frame_bytes: 0,
        frame_align: 16,
        region_layouts: Vec::new(),
        moves: Vec::new(),
        switches: Vec::new(),
        foreign: Vec::new(),
        native_signatures: BTreeMap::new(),
        asm: Vec::new(),
        effects: Vec::new(),
    };
    for value in &function.values {
        let kind = decoder.kind(value.ty)?;
        let slot = decoder.slot_bytes;
        decoder.slot_bytes += kind.slot_size();
        decoder.slots.push((slot, kind));
    }
    let mut ops = Vec::new();
    let mut sources = Vec::new();
    let mut type_results = Vec::new();
    let entry = function
        .blocks
        .first()
        .ok_or_else(|| Fault::new("function has no entry block"))?;
    // Recipes are defined by projections, not by the first use of a place.
    // Block IDs are branch destinations, not positions in the decoded stream.
    let order = function.emission_order();
    let mut block_starts = vec![0; function.blocks.len()];
    for &id in order.reachable() {
        let block = &function.blocks[id.0 as usize];
        block_starts[id.0 as usize] = ops.len() as u32;
        for instruction in &block.instructions {
            let instruction = &function.instructions[instruction.0 as usize];
            let before = ops.len();
            decoder
                .instruction(instruction, &mut ops)
                .map_err(|fault| {
                    let metadata = function.instruction_metadata(instruction.id);
                    fault.at_jir_source(
                        metadata.runtime_source.as_ref(),
                        function.instruction_diagnostic_source(instruction.id),
                        metadata.source,
                        function.inline_sites(jai_jir::OperationSite::Instruction(instruction.id)),
                    )
                })?;
            let emits_type = matches!(instruction.results.as_slice(), [value] if matches!(decoder.image.types.get(function.values[value.0 as usize].ty), Some(Type::Primitive(jai_semantic_model::PrimitiveType::Type))));
            type_results.extend(std::iter::repeat_n(emits_type, ops.len() - before));
            sources.extend(std::iter::repeat_n(
                jai_jir::OperationSite::Instruction(instruction.id),
                ops.len() - before,
            ));
        }
        let terminator = block
            .terminator
            .as_ref()
            .ok_or_else(|| Fault::new(format!("block {} has no terminator", block.id.0)))?;
        ops.push(decoder.terminator(terminator).map_err(|fault| {
            fault.at_jir_source(
                block.terminator_metadata().runtime_source.as_ref(),
                function.terminator_diagnostic_source(block.id),
                block.terminator_metadata().source,
                function.inline_sites(jai_jir::OperationSite::Terminator(block.id)),
            )
        })?);
        sources.push(jai_jir::OperationSite::Terminator(block.id));
        type_results.push(false);
    }
    if order.reachable().len() != function.blocks.len() {
        for block in &function.blocks {
            if !order.is_reachable(block.id) {
                block_starts[block.id.0 as usize] = ops.len() as u32;
                ops.push(Op::Unreachable);
                sources.push(jai_jir::OperationSite::Terminator(block.id));
                type_results.push(false);
            }
        }
    }
    drop(order);
    let parameters = entry
        .parameters
        .iter()
        .map(|parameter| decoder.slot(parameter.value))
        .collect::<Result<Vec<_>, _>>()?;
    let private_frame = ops::private_frame(&ops, &decoder.recipes, decoder.frame_bytes == 0);
    let mut shared_bytes = 0;
    let mut private_bytes = 0;
    let mut relocated = Vec::with_capacity(decoder.regions.len());
    let mut allocations = Vec::new();
    for FrameRegion {
        size,
        align,
        private_candidate,
    } in decoder.regions
    {
        let private = private_frame || private_candidate;
        let end = if private {
            &mut private_bytes
        } else {
            &mut shared_bytes
        };
        let offset = u64::next_multiple_of(*end, align);
        // A zero-size root has an identity and distinct address, but the
        // padding byte charged to the stack does not belong to its extent.
        *end = offset + size.max(1);
        relocated.push(if private {
            Root::Private(PrivateAllocation { offset, size })
        } else {
            let index = allocations.len();
            allocations.push(super::memory::StackAllocation {
                offset,
                size,
                align,
            });
            Root::Frame(index)
        });
    }
    for recipe in &mut decoder.recipes {
        if let Root::Frame(base) = recipe.root {
            recipe.root = relocated[base].clone();
        }
    }
    for site in &mut decoder.asm {
        let Root::Frame(base) = relocated[site.buffer as usize] else {
            unreachable!("assembly buffers are addressable")
        };
        site.buffer = allocations[base].offset;
    }
    Ok(Code {
        product,
        key: key.clone(),
        ops,
        bytecode: std::sync::OnceLock::new(),
        sources,
        type_results,
        block_starts,
        recipes: decoder.recipes,
        moves: decoder.moves,
        switches: decoder.switches,
        foreign: decoder.foreign,
        asm: decoder.asm,
        effects: decoder.effects,
        slot_bytes: decoder.slot_bytes,
        frame_bytes: decoder.frame_bytes,
        frame_align: decoder.frame_align,
        private_frame,
        private_bytes,
        shared_bytes,
        allocations: allocations.into_boxed_slice(),
        region_layouts: decoder.region_layouts,
        parameters,
    })
}

impl Decoder<'_, '_, '_> {
    fn local_inputs(&self) -> Result<Option<std::rc::Rc<dyn super::ExecutionInputs>>, Fault> {
        // A retained callback outlives the coordinator services of its creator;
        // its VM-only work needs none, and service-backed operations demand
        // them when they execute.
        let Some(services) = self.machine.creator_services.as_ref() else {
            return Ok(None);
        };
        Ok(services
            .executables
            .borrow()
            .get(&super::ExecutionInputKey::of(self.product.as_ref()))
            .cloned())
    }

    fn native_call(
        &mut self,
        call_name: &str,
        arguments: &[ValueId],
        argument_types: &[TypeId],
        result: Option<ValueId>,
        result_type: Option<TypeId>,
        fixed_arguments: Option<usize>,
        calling_convention: jai_semantic_model::ExecutableCallingConvention,
        has_context: bool,
        forced_sret: bool,
    ) -> Result<NativeCall, Fault> {
        if arguments.len() != argument_types.len() {
            return Err(Fault::new(
                "native call arguments do not match its source signature",
            ));
        }
        let key = jai_ffi::NativeSignatureKey {
            calling_convention,
            has_context,
            arguments: argument_types.to_vec(),
            result: result_type,
            fixed_arguments,
            forced_sret,
        };
        let signature = match self.native_signatures.get(&key) {
            Some(signature) => std::sync::Arc::clone(signature),
            None => {
                let signature = std::sync::Arc::new(
                    jai_ffi::NativeSignature::prepare(
                        self.image.types,
                        self.image.aggregates,
                        self.image.target,
                        call_name,
                        &key,
                    )
                    .map_err(Fault::foreign)?,
                );
                self.native_signatures
                    .insert(key, std::sync::Arc::clone(&signature));
                signature
            },
        };
        let arguments = arguments
            .iter()
            .zip(argument_types)
            .map(|(value, ty)| {
                let slot = self.slot(*value)?;
                let expected = self.kind(*ty)?;
                if slot.1 != expected {
                    return Err(Fault::new(format!(
                        "native argument storage {:?} does not match its source type {:?}",
                        slot.1, expected,
                    )));
                }
                Ok(slot)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let result = result.map(|value| self.slot(value)).transpose()?;
        if let (Some((_, actual)), Some(ty)) = (result, result_type) {
            let expected = self.kind(ty)?;
            if actual != expected {
                return Err(Fault::new(format!(
                    "native result storage {actual:?} does not match its source type {expected:?}",
                )));
            }
        }
        Ok(NativeCall {
            arguments,
            result,
            signature,
        })
    }

    fn slot(&self, value: ValueId) -> Result<(Slot, Kind), Fault> {
        self.slots
            .get(value.0 as usize)
            .copied()
            .ok_or_else(|| Fault::new(format!("value {} is undefined", value.0)))
    }

    fn size_of(&mut self, ty: TypeId) -> Result<u64, Fault> {
        self.machine.size_of(self.image, ty)
    }

    fn resolved(&self, ty: TypeId) -> Option<&Type> {
        resolved(self.image, ty)
    }

    fn kind(&mut self, ty: TypeId) -> Result<Kind, Fault> {
        self.machine.kind(self.image, ty)
    }

    fn width(&self, kind: Kind, what: &str) -> Result<Width, Fault> {
        match kind {
            Kind::Int(width) => Ok(width),
            Kind::Bool => Ok(Width {
                bits: 8,
                signed: false,
            }),
            Kind::Pointer => Ok(Width {
                bits: 64,
                signed: false,
            }),
            other => Err(Fault::new(format!(
                "{what} needs an integer, not {other:?}"
            ))),
        }
    }

    fn descriptor(&mut self, ty: TypeId) -> Result<DescriptorLayout, Fault> {
        let (data, count) = self.machine.descriptor_fields(self.image, ty)?;
        Ok(DescriptorLayout {
            data: data as u32,
            count: count as u32,
        })
    }

    /// The bytes one element of an array-like type occupies.
    fn element_stride(&mut self, ty: TypeId) -> Result<u64, Fault> {
        let element = match self.resolved(ty) {
            Some(
                Type::FixedArray { element, .. }
                | Type::ArrayView { element }
                | Type::ResizableArray { element },
            ) => *element,
            other => return Err(Fault::new(format!("{other:?} has no elements"))),
        };
        self.size_of(element)
    }

    /// Index of one stack root. Relocation assigns physical backing after decode.
    fn frame_bytes(&mut self, size: u64, align: u64) -> u64 {
        let offset = self.frame_bytes.next_multiple_of(align);
        let index = self.regions.len();
        self.regions.push(FrameRegion {
            size,
            align,
            private_candidate: false,
        });
        self.frame_bytes = offset + size.max(1);
        self.frame_align = self.frame_align.max(align);
        index as u64
    }

    /// A slot for an intermediate value no JIR value names.
    fn scratch(&mut self, size: u32) -> Slot {
        let slot = self.slot_bytes;
        self.slot_bytes += size.next_multiple_of(8);
        slot
    }
}

fn instruction_name(kind: &InstructionKind) -> String {
    let variant = |debug: String| {
        let end = debug.find([' ', '{', '(']).unwrap_or(debug.len());
        debug[..end].to_owned()
    };
    match kind {
        InstructionKind::CompileTime(operation) => format!(
            "the compiler operation {}",
            variant(format!("{operation:?}"))
        ),
        InstructionKind::InlineAsm { .. } => "inline assembly".into(),
        other => format!("the instruction {}", variant(format!("{other:?}"))),
    }
}
