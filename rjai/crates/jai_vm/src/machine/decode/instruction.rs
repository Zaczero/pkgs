//! JIR instructions → ops, with the constants and call targets they name.

use jai_jir::{
    CastKind, CheckKind, CompareOp, CompileTimeOp, InstructionKind, PlaceInitialization, Projection,
};
use jai_semantic_model::{ConstantValue, FloatBits, FloatWidth, PrimitiveType, Type, TypeId};

use super::ops::{ArrayDataCount, ArraySource, CallTarget, IndexBound, Op};
use super::places::{Recipe, Root, Step};
use super::representation::{Kind, Slot, Width};
use super::{Decoder, instruction_name};
use crate::machine::Fault;
use crate::machine::code::{CodeOp, CodeQuery};
use crate::machine::constants::ConstantInputs;
use crate::machine::reference::ForeignSignature;

impl Decoder<'_, '_, '_> {
    fn native_storage_layout(
        &self,
        ty: TypeId,
    ) -> Result<Option<jai_ffi::NativePointeeLayout>, Fault> {
        let host = jai_semantic_model::TargetSpec::of(jai_semantic_model::Target::HOST);
        if self.image.target.layout() == host.layout() {
            return Ok(None);
        }
        jai_ffi::host_storage_layout(
            self.image.types,
            self.image.aggregates,
            self.image.target,
            ty,
        )
        .map(Some)
        .map_err(Fault::foreign)
    }

    fn temporary_layout(&self, result: Option<jai_jir::ValueId>) -> Result<(u64, u64), Fault> {
        let result = result.ok_or_else(|| Fault::new("temporary has no result"))?;
        let ty = self.function.values[result.0 as usize].ty;
        let Some(Type::Pointer { pointee, .. }) = self.resolved(ty) else {
            return Err(Fault::new("temporary result must be a pointer"));
        };
        self.machine.layout_extent(self.image, *pointee)
    }

    pub(super) fn instruction(
        &mut self,
        instruction: &jai_jir::Instruction,
        ops: &mut Vec<Op>,
    ) -> Result<(), Fault> {
        let result = instruction.results.first().copied();
        let dst = |this: &Self| -> Result<(Slot, Kind), Fault> {
            this.slot(result.ok_or_else(|| Fault::new("instruction has no result"))?)
        };
        match &instruction.kind {
            InstructionKind::Constant { constant } => {
                let (dst, kind) = dst(self)?;
                let inputs = self.local_inputs()?;
                let program = match inputs.as_ref() {
                    Some(inputs) => ConstantInputs::Local(inputs),
                    None => ConstantInputs::Captured(self.product.as_ref()),
                };
                if let Some(original) =
                    result.and_then(|value| program.facts().original_constant(self.key, value))
                {
                    let ty = result
                        .map(|value| self.function.values[value.0 as usize].ty)
                        .expect("constant result type");
                    let address = self.machine.materialize_original_constant(
                        self.registers,
                        self.image,
                        program,
                        *constant,
                        ty,
                        &original,
                    )?;
                    ops.push(Op::Constant {
                        dst,
                        address,
                        size: kind.size(),
                    });
                    return Ok(());
                }
                ops.push(self.constant(
                    dst,
                    kind,
                    *constant,
                    result.map(|value| self.function.values[value.0 as usize].ty),
                )?);
            },
            InstructionKind::Binary {
                op,
                lhs,
                rhs,
                overflow,
            } => {
                let (dst, kind) = dst(self)?;
                let (lhs, operand) = self.slot(*lhs)?;
                let (rhs, rhs_kind) = self.slot(*rhs)?;
                ops.push(match (kind, operand) {
                    (Kind::F32, _) => Op::Float {
                        op: *op,
                        double: false,
                        dst,
                        lhs,
                        rhs,
                    },
                    (Kind::F64, _) => Op::Float {
                        op: *op,
                        double: true,
                        dst,
                        lhs,
                        rhs,
                    },
                    (Kind::Bool, _) => Op::Logic {
                        op: *op,
                        dst,
                        lhs,
                        rhs,
                    },
                    (kind, _) => Op::Int {
                        op: *op,
                        width: self.width(kind, "arithmetic")?,
                        rhs_width: self.width(rhs_kind, "binary rhs")?,
                        overflow: *overflow,
                        dst,
                        lhs,
                        rhs,
                    },
                });
            },
            InstructionKind::Select {
                condition,
                then_value,
                else_value,
            } => {
                let (dst, kind) = dst(self)?;
                ops.push(Op::Select {
                    dst,
                    condition: self.slot(*condition)?.0,
                    then_value: self.slot(*then_value)?.0,
                    else_value: self.slot(*else_value)?.0,
                    size: kind.size(),
                });
            },
            InstructionKind::Compare { op, lhs, rhs } => {
                let (dst, _) = dst(self)?;
                let lhs_type = self.function.values[lhs.0 as usize].ty;
                let (lhs, kind) = self.slot(*lhs)?;
                let (rhs, _) = self.slot(*rhs)?;
                let equal = matches!(op, CompareOp::Equal);
                ops.push(match kind {
                    Kind::F32 => Op::FloatCompare {
                        op: *op,
                        double: false,
                        dst,
                        lhs,
                        rhs,
                    },
                    Kind::F64 => Op::FloatCompare {
                        op: *op,
                        double: true,
                        dst,
                        lhs,
                        rhs,
                    },
                    Kind::Bytes(_)
                        if matches!(
                            self.resolved(lhs_type),
                            Some(Type::Primitive(PrimitiveType::String))
                        ) =>
                    {
                        Op::StringEqual {
                            equal,
                            dst,
                            lhs,
                            rhs,
                            layout: self.descriptor(lhs_type)?,
                        }
                    },
                    Kind::Bytes(size) if matches!(op, CompareOp::Equal | CompareOp::NotEqual) => {
                        Op::BytesEqual {
                            equal,
                            dst,
                            lhs,
                            rhs,
                            size,
                        }
                    },
                    kind => Op::IntCompare {
                        op: *op,
                        width: self.width(kind, "comparison")?,
                        dst,
                        lhs,
                        rhs,
                    },
                });
            },
            InstructionKind::Cast {
                value,
                to,
                kind: cast,
            } => {
                let (dst, target) = dst(self)?;
                let (src, source) = self.slot(*value)?;
                let checked = matches!(
                    cast,
                    CastKind::LiteralFit | CastKind::AutoCoerce | CastKind::Explicit
                );
                ops.push(match (source, target) {
                    (source, Kind::Bool)
                        if *cast == CastKind::Reinterpret && source.size() == 1 =>
                    {
                        Op::ReinterpretBool { dst, src }
                    },
                    (source, target)
                        if *cast == CastKind::Reinterpret && source.size() == target.size() =>
                    {
                        Op::Move {
                            dst,
                            src,
                            size: target.size(),
                        }
                    },
                    (source, target) if *cast == CastKind::Reinterpret => Op::Unsupported {
                        what: format!(
                            "reinterpret cast changes size from {} to {} bytes",
                            source.size(),
                            target.size()
                        ),
                    },
                    _ if *cast == CastKind::Distinct => Op::Move {
                        dst,
                        src,
                        size: target.size(),
                    },
                    // A distinct variant of Any has the same representation,
                    // but boxing it must retain the nominal descriptor.
                    (source, Kind::Bytes(_)) if let Some(descriptor) = cast.any_descriptor() => {
                        let source_type = self.function.values[value.0 as usize].ty;
                        let inputs = self.local_inputs()?;
                        let program = match inputs.as_ref() {
                            Some(inputs) => ConstantInputs::Local(inputs),
                            None => ConstantInputs::Captured(self.product.as_ref()),
                        };
                        let payload = self
                            .image
                            .types
                            .get(source_type)
                            .and_then(|ty| cast.any_payload_type(source_type, ty))
                            .ok_or_else(|| Fault::new("invalid Any operand"))?;
                        let Some(ConstantValue::TypeInfo { owner, id }) =
                            self.image.constants.get(descriptor)
                        else {
                            return Err(Fault::new("boxing has no selected Type_Info constant"));
                        };
                        if self
                            .image
                            .semantic
                            .and_then(|f| f.get_type_info(*owner, *id))
                            .is_none_or(|info| {
                                info.source.ty.type_id() != payload
                                    || info.source.target != *self.image.target
                            })
                        {
                            return Err(Fault::new("box descriptor differs from the payload"));
                        }
                        let type_info = match self.machine.query_type_info_record_placement(
                            &self.product,
                            *owner,
                            *id,
                        )? {
                            Some(p) => p,
                            None => self.machine.selected_record_placement(
                                self.image,
                                program.facts(),
                                *owner,
                                *id,
                            )?,
                        };
                        Op::MakeAny {
                            dst,
                            src,
                            copy_size: matches!(cast, CastKind::BoxAny(_)).then_some(source.size()),
                            type_info: Box::new(type_info),
                        }
                    },
                    (Kind::F32, Kind::F32) | (Kind::F64, Kind::F64) => Op::Move {
                        dst,
                        src,
                        size: target.size(),
                    },
                    (Kind::F32 | Kind::F64, Kind::F32 | Kind::F64) => Op::FloatCast {
                        dst,
                        src,
                        to_double: target == Kind::F64,
                    },
                    (Kind::F32 | Kind::F64, Kind::Bool) => Op::FloatToBool {
                        dst,
                        src,
                        double: source == Kind::F64,
                    },
                    (Kind::F32 | Kind::F64, target) => Op::FloatToInt {
                        dst,
                        src,
                        double: source == Kind::F64,
                        to: self.width(target, "float conversion")?,
                        checked,
                    },
                    (source, Kind::F32 | Kind::F64) => Op::IntToFloat {
                        dst,
                        src,
                        from: self.width(source, "float conversion")?,
                        double: target == Kind::F64,
                    },
                    (source @ (Kind::Int(_) | Kind::Pointer), Kind::Bool) => Op::IntToBool {
                        dst,
                        src,
                        from: self.width(source, "boolean conversion")?,
                    },
                    (Kind::Bytes(from), Kind::Bytes(to)) if from == to => {
                        Op::Move { dst, src, size: to }
                    },
                    (Kind::Bytes(_), _) | (_, Kind::Bytes(_)) => Op::Unsupported {
                        what: format!("cast from {source:?} to {target:?}"),
                    },
                    (Kind::Pointer, Kind::Pointer)
                        if matches!(
                            self.resolved(*to),
                            Some(Type::Primitive(PrimitiveType::Type))
                        ) =>
                    {
                        Op::TypeFromDescriptor { dst, src }
                    },
                    (Kind::Pointer, Kind::Pointer) => Op::Move { dst, src, size: 8 },
                    (source, target) => Op::IntCast {
                        dst,
                        src,
                        from: self.width(source, "cast")?,
                        to: self.width(target, "cast")?,
                        checked: checked
                            && !matches!(target, Kind::Pointer)
                            && !matches!(source, Kind::Pointer),
                    },
                });
            },
            InstructionKind::PointerMask { pointer, mask } => {
                let (dst, _) = dst(self)?;
                let (pointer, _) = self.slot(*pointer)?;
                let (mask, _) = self.slot(*mask)?;
                ops.push(Op::PointerMask { dst, pointer, mask });
            },
            InstructionKind::PointerOffset {
                pointer,
                offset,
                subtract,
            } => {
                let (dst, _) = dst(self)?;
                let pointer_type = self.function.values[pointer.0 as usize].ty;
                let stride = match self.resolved(pointer_type) {
                    Some(Type::Pointer { pointee, .. }) => {
                        let pointee = *pointee;
                        // A `*void` steps by bytes.
                        self.size_of(pointee)?.max(1)
                    },
                    _ => 1,
                };
                let (pointer, _) = self.slot(*pointer)?;
                let (index, kind) = self.slot(*offset)?;
                ops.push(Op::PointerOffset {
                    dst,
                    pointer,
                    index,
                    width: self.width(kind, "pointer offset")?,
                    stride,
                    subtract: *subtract,
                });
            },
            InstructionKind::AcquireTemporary { count } => {
                let (dst, _) = dst(self)?;
                let (count, _) = self.slot(*count)?;
                let (stride, alignment) = self.temporary_layout(result)?;
                ops.push(Op::AcquireTemporary {
                    dst,
                    count,
                    stride,
                    alignment,
                });
            },
            InstructionKind::AcquireScoped { scope } => {
                let (dst, _) = dst(self)?;
                let (size, alignment) = self.temporary_layout(result)?;
                ops.push(Op::AcquireScoped {
                    dst,
                    scope: *scope,
                    size,
                    alignment,
                });
            },
            InstructionKind::PromoteScope { from, to } => {
                ops.push(Op::PromoteScope {
                    from: *from,
                    to: *to,
                });
            },
            InstructionKind::ReleaseScope { scope } => {
                ops.push(Op::ReleaseScope { scope: *scope });
            },
            InstructionKind::ReleaseTemporary { pointer } => {
                let (pointer, _) = self.slot(*pointer)?;
                ops.push(Op::ReleaseTemporary { pointer });
            },
            InstructionKind::RetainTemporary { pointer, scope } => {
                let (pointer, _) = self.slot(*pointer)?;
                ops.push(Op::RetainTemporary {
                    pointer,
                    scope: *scope,
                });
            },
            InstructionKind::AllocStack { place } => {
                let recipe = self.root_recipe(*place)?;
                let size = self.size_of(self.place_type(*place)?)? as u32;
                match &self.recipes[recipe as usize].root {
                    Root::Region(input) if self.region_layouts[*input].binder.is_some() => {
                        ops.push(Op::InitializeInput { input: *input })
                    },
                    Root::Frame(_)
                        if self.function.places[place.0 as usize].initialization
                            == PlaceInitialization::ExplicitlyUninitialized =>
                    {
                        // Frame allocation clears physical bytes; `---` must
                        // leave their logical initializedness unknown.
                    },
                    _ => ops.push(Op::Clear { recipe, size }),
                }
            },
            InstructionKind::AddressOf { place, .. } => {
                let (dst, _) = dst(self)?;
                let recipe = self.place_recipe(*place)?;
                ops.push(Op::Address { dst, recipe });
            },
            InstructionKind::Load { place } => {
                let (dst, kind) = dst(self)?;
                let recipe = self.root_recipe(*place)?;
                let ty = self.function.values[result.expect("load has a result").0 as usize].ty;
                ops.push(Op::Load {
                    dst,
                    recipe,
                    ty,
                    kind,
                });
            },
            InstructionKind::ObserveBinder { place } => {
                let (dst, kind) = dst(self)?;
                let recipe = self.place_recipe(*place)?;
                ops.push(Op::ObserveBinder { dst, recipe, kind });
            },
            InstructionKind::ContextLocalDefaults { writes } => {
                let mut selected = Vec::with_capacity(writes.len());
                for (member, place) in writes {
                    let recipe = self.place_recipe(*place)?;
                    let ty = self.function.places[place.0 as usize].ty;
                    let selected_recipe = &self.recipes[recipe as usize];
                    if !matches!(selected_recipe.root, Root::Frame(_)) {
                        return Err(Fault::new(
                            "Context defaults must write inline frame storage",
                        ));
                    }
                    selected.push((*member, recipe, ty, self.size_of(ty)?));
                }
                ops.push(Op::ContextLocalDefaults {
                    writes: selected.into_boxed_slice(),
                });
            },
            InstructionKind::AtomicLoadAcquire { place } => {
                let (dst, kind) = dst(self)?;
                ops.push(Op::Atomic {
                    dst: Some(dst),
                    kind,
                    recipe: self.place_recipe(*place)?,
                    access: crate::machine::memory::AtomicAccess::Load,
                });
            },
            InstructionKind::AtomicStoreRelease { place, value } => {
                let (src, kind) = self.slot(*value)?;
                ops.push(Op::Atomic {
                    dst: None,
                    kind,
                    recipe: self.place_recipe(*place)?,
                    access: crate::machine::memory::AtomicAccess::Store(src),
                });
            },
            InstructionKind::AtomicCmpXchg {
                place,
                expected,
                desired,
            } => {
                let (dst, kind) = dst(self)?;
                ops.push(Op::Atomic {
                    dst: Some(dst),
                    kind,
                    recipe: self.place_recipe(*place)?,
                    access: crate::machine::memory::AtomicAccess::CompareExchange {
                        expected: self.slot(*expected)?.0,
                        desired: self.slot(*desired)?.0,
                    },
                });
            },
            InstructionKind::Store { place, value } => {
                let recipe = self.root_recipe(*place)?;
                let (src, kind) = self.slot(*value)?;
                ops.push(Op::Store {
                    recipe,
                    src,
                    size: kind.size(),
                    ty: self.function.values[value.0 as usize].ty,
                });
            },
            InstructionKind::ProjectMember { result, base } => {
                let base_recipe = self.place_recipe(*base)?;
                match self.function.places[result.0 as usize].projections.last() {
                    Some(
                        Projection::Member { byte_offset, .. }
                        | Projection::Tag { byte_offset, .. },
                    ) => {
                        let mut recipe = self.recipes[base_recipe as usize].clone();
                        recipe.steps.push(Step::Offset(*byte_offset));
                        self.define(*result, recipe);
                    },
                    other => {
                        return Err(Fault::new(format!("member projection ends in {other:?}")));
                    },
                }
            },
            InstructionKind::ProjectIndex {
                result,
                base,
                index,
                bounds_check,
            } => {
                let base_type = self.place_type(*base)?;
                let (index, kind) = self.slot(*index)?;
                let width = self.width(kind, "index")?;
                let element = self.place_type(*result)?;
                let stride = self.size_of(element)?;
                let mut recipe = match self.resolved(base_type).cloned() {
                    Some(Type::FixedArray { length, .. }) => {
                        if *bounds_check {
                            ops.push(Op::CheckIndex {
                                index,
                                width,
                                bound: IndexBound::Fixed(length),
                            });
                        }
                        let base_recipe = self.root_recipe(*base)?;
                        self.recipes[base_recipe as usize].clone()
                    },
                    Some(
                        Type::ArrayView { .. }
                        | Type::ResizableArray { .. }
                        | Type::Primitive(PrimitiveType::String),
                    ) => {
                        let layout = self.descriptor(base_type)?;
                        if *bounds_check {
                            let count = self.offset_recipe(*base, u64::from(layout.count))?;
                            ops.push(Op::CheckIndex {
                                index,
                                width,
                                bound: IndexBound::CountAt(count),
                            });
                        }
                        // A later instruction may rebind the descriptor. Capture its
                        // data pointer now, retaining provenance in this frame's slot.
                        let pointer = self.scratch(8);
                        let data = self.offset_recipe(*base, u64::from(layout.data))?;
                        ops.push(Op::LoadDataPointer {
                            dst: pointer,
                            recipe: data,
                        });
                        Recipe {
                            root: Root::Slot(pointer),
                            steps: Vec::new(),
                            native_layout: self.native_storage_layout(element)?,
                        }
                    },
                    other => {
                        return Err(Fault::new(format!(
                            "cannot index a place of type {other:?}"
                        )));
                    },
                };
                recipe.steps.push(Step::Index {
                    index,
                    width,
                    stride,
                });
                self.define(*result, recipe);
            },
            InstructionKind::ProjectDereference { result, pointer } => {
                let (pointer, _) = self.slot(*pointer)?;
                let ty = self.place_type(*result)?;
                let native_layout = self.native_storage_layout(ty)?;
                self.define(*result, Recipe {
                    root: Root::Slot(pointer),
                    steps: Vec::new(),
                    native_layout,
                });
            },
            InstructionKind::Check { kind, value } => {
                let (value_slot, _) = self.slot(*value)?;
                match kind {
                    CheckKind::Overflow => {},
                    CheckKind::Null(site) => ops.push(Op::NullCheck {
                        value: value_slot,
                        site: *site,
                    }),
                    CheckKind::Assert => ops.push(Op::Assert { value: value_slot }),
                }
            },
            InstructionKind::ByteCompare { lhs, rhs, count } => {
                ops.push(Op::ByteCompare {
                    dst: dst(self)?.0,
                    lhs: self.slot(*lhs)?.0,
                    rhs: self.slot(*rhs)?.0,
                    count: self.slot(*count)?.0,
                });
            },
            InstructionKind::ByteTransfer {
                dest,
                source,
                count,
            } => {
                use jai_jir::ByteSource;
                ops.push(Op::ByteTransfer {
                    recipe: self.byte_recipe(*dest)?,
                    source: match *source {
                        ByteSource::Copy(pointer) => ByteSource::Copy(self.byte_recipe(pointer)?),
                        ByteSource::Move(pointer) => ByteSource::Move(self.byte_recipe(pointer)?),
                        ByteSource::Fill(byte) => ByteSource::Fill(self.slot(byte)?.0),
                    },
                    count: self.slot(*count)?.0,
                });
            },
            InstructionKind::ScalarIntrinsic { op, value, funnel } => {
                let (dst, kind) = dst(self)?;
                let value = self.slot(*value)?.0;
                let funnel = match funnel {
                    Some([b, n]) => Some([self.slot(*b)?.0, self.slot(*n)?.0]),
                    None => None,
                };
                ops.push(Op::ScalarIntrinsic {
                    op: *op,
                    kind,
                    dst,
                    value,
                    funnel,
                });
            },
            InstructionKind::DebugBreak => ops.push(Op::DebugBreak),
            InstructionKind::ContextCreate { ty } => {
                let (dst, _) = dst(self)?;
                ops.push(Op::ContextCreate { dst, ty: *ty });
            },
            InstructionKind::ContextPush { value } => {
                let (dst, _) = dst(self)?;
                ops.push(Op::ContextPush {
                    dst,
                    value: self.slot(*value)?.0,
                });
            },
            InstructionKind::ContextRestore { value } => ops.push(Op::ContextRestore {
                value: self.slot(*value)?.0,
            }),
            InstructionKind::DebugValue { .. } => {},
            InstructionKind::ArrayCount { place } => {
                let (dst, kind) = dst(self)?;
                let place_type = self.place_type(*place)?;
                match self.resolved(place_type).cloned() {
                    Some(Type::FixedArray { length, .. }) => {
                        ops.push(Op::Word { dst, value: length })
                    },
                    _ => {
                        let layout = self.descriptor(place_type)?;
                        let recipe = self.offset_recipe(*place, u64::from(layout.count))?;
                        let ty =
                            self.function.values[result.expect("array count result").0 as usize].ty;
                        ops.push(Op::Load {
                            dst,
                            recipe,
                            ty,
                            kind,
                        });
                    },
                }
            },
            InstructionKind::ArrayData { place } => {
                let (dst, _) = dst(self)?;
                let place_type = self.place_type(*place)?;
                let base = self.place_recipe(*place)?;
                let data = self.scratch(8);
                let count = match self.resolved(place_type).cloned() {
                    Some(Type::FixedArray { length, .. }) => {
                        let count = self.scratch(8);
                        if length == 0 {
                            ops.push(Op::Word {
                                dst: data,
                                value: 0,
                            });
                        } else {
                            ops.push(Op::Address {
                                dst: data,
                                recipe: base,
                            });
                        }
                        ops.push(Op::Word {
                            dst: count,
                            value: length,
                        });
                        ArrayDataCount::Inline(count)
                    },
                    _ => {
                        let layout = self.descriptor(place_type)?;
                        let recipe = self.offset_recipe(*place, u64::from(layout.data))?;
                        let ty =
                            self.function.values[result.expect("array data result").0 as usize].ty;
                        ops.push(Op::Load {
                            dst: data,
                            recipe,
                            ty,
                            kind: Kind::Pointer,
                        });
                        ArrayDataCount::Descriptor(
                            self.offset_recipe(*place, u64::from(layout.count))?,
                        )
                    },
                };
                ops.push(Op::ArrayData {
                    dst,
                    data,
                    count,
                    stride: self.element_stride(place_type)?,
                });
            },
            InstructionKind::ArrayViewFromPlace { place, to } => {
                let (dst, kind) = dst(self)?;
                let layout = self.descriptor(*to)?;
                let length = match self.resolved(self.place_type(*place)?) {
                    Some(Type::FixedArray { length, .. }) => *length,
                    other => return Err(Fault::new(format!("array view of {other:?}"))),
                };
                let data = self.scratch(8);
                let count = self.scratch(8);
                if length == 0 {
                    ops.push(Op::Word {
                        dst: data,
                        value: 0,
                    });
                } else {
                    let recipe = self.place_recipe(*place)?;
                    ops.push(Op::Address { dst: data, recipe });
                }
                ops.push(Op::Word {
                    dst: count,
                    value: length,
                });
                ops.push(Op::ArrayData {
                    dst: data,
                    data,
                    count: ArrayDataCount::Inline(count),
                    stride: self.element_stride(self.place_type(*place)?)?,
                });
                ops.push(Op::MakeDescriptor {
                    dst,
                    layout,
                    size: kind.size(),
                    data,
                    count,
                    count_width: Width {
                        bits: 64,
                        signed: true,
                    },
                });
            },
            InstructionKind::ArrayViewFromArray {
                place,
                offset,
                count,
                to,
            } => {
                let (dst, kind) = dst(self)?;
                let place_type = self.place_type(*place)?;
                let source = match self.resolved(place_type).cloned() {
                    Some(Type::FixedArray { length, .. }) => ArraySource::Inline(length),
                    _ => ArraySource::Descriptor(self.descriptor(place_type)?),
                };
                let array = self.place_recipe(*place)?;
                let (offset, offset_kind) = self.slot(*offset)?;
                let (count, _) = self.slot(*count)?;
                ops.push(Op::ArrayView {
                    dst,
                    size: kind.size(),
                    array,
                    source,
                    offset,
                    count,
                    width: self.width(offset_kind, "view offset")?,
                    stride: self.element_stride(place_type)?,
                    layout: self.descriptor(*to)?,
                });
            },
            InstructionKind::ArrayViewFromData { data, count, to } => {
                let (dst, kind) = dst(self)?;
                let layout = self.descriptor(*to)?;
                let (data, _) = self.slot(*data)?;
                let (count, count_kind) = self.slot(*count)?;
                ops.push(Op::MakeDescriptor {
                    dst,
                    layout,
                    size: kind.size(),
                    data,
                    count,
                    count_width: self.width(count_kind, "view count")?,
                });
            },
            InstructionKind::StringFromData { data, count } => {
                let (dst, kind) = dst(self)?;
                let string_type = self.function.values[result.expect("result").0 as usize].ty;
                let layout = self.descriptor(string_type)?;
                let (data, _) = self.slot(*data)?;
                let (count, count_kind) = self.slot(*count)?;
                ops.push(Op::MakeDescriptor {
                    dst,
                    layout,
                    size: kind.size(),
                    data,
                    count,
                    count_width: self.width(count_kind, "string count")?,
                });
            },
            InstructionKind::StringData { place } => {
                let (dst, _) = dst(self)?;
                let layout = self.descriptor(self.place_type(*place)?)?;
                let recipe = self.offset_recipe(*place, u64::from(layout.data))?;
                let ty = self.function.values[result.expect("string data result").0 as usize].ty;
                ops.push(Op::Load {
                    dst,
                    recipe,
                    ty,
                    kind: Kind::Pointer,
                });
            },
            InstructionKind::InlineAsm { region, inputs, .. } => {
                let layout = super::asm::buffer_layout(region)?;
                let buffer = self.frame_bytes(layout.bytes.max(16), 16);
                let (mut site, places) = super::asm::assemble(region, buffer, layout)?;
                let mut inputs = inputs.iter();
                for (binding, place) in region.bindings.iter().zip(&places) {
                    if binding.source_value.is_none() {
                        continue;
                    }
                    let value = inputs
                        .next()
                        .ok_or_else(|| Fault::new("an inline-assembly input is missing"))?;
                    let (slot, kind) = self.slot(*value)?;
                    site.inputs
                        .push((slot, place.offset, kind.size().min(place.size)));
                }
                let mut results = instruction.results.iter();
                for (binding, place) in region.bindings.iter().zip(&places) {
                    if !binding.destination.writes_back() {
                        continue;
                    }
                    let Some(value) = results.next() else {
                        continue;
                    };
                    let (slot, kind) = self.slot(*value)?;
                    site.results
                        .push((slot, place.offset, kind.size().min(place.size), kind));
                }
                self.asm.push(site);
                ops.push(Op::Asm {
                    site: (self.asm.len() - 1) as u32,
                });
            },
            InstructionKind::FunctionRef {
                symbol,
                foreign_library,
                ..
            } => {
                let (dst, _) = dst(self)?;
                match self.machine_target(instruction.id, true)? {
                    Some(function) => {
                        self.machine.name_procedure(function, symbol);
                        ops.push(Op::FunctionAddress { dst, function })
                    },
                    None if let Some(library) = foreign_library => {
                        ops.push(Op::ForeignAddress {
                            signature: std::sync::Arc::new(ForeignSignature::new(
                                self.image,
                                library.binding.provider().signature(),
                            )?),
                            dst,
                            library: library.clone(),
                        });
                    },
                    None => ops.push(Op::Unsupported {
                        what: format!("a reference to the external procedure `{symbol}`"),
                    }),
                }
            },
            InstructionKind::Call {
                callee,
                context,
                arguments,
                ..
            } => {
                let function = match callee {
                    jai_jir::Callee::Direct { symbol, .. } => {
                        match self.machine_target(instruction.id, false)? {
                            Some(function) => CallTarget::Function(function),
                            None => {
                                ops.push(Op::Unsupported {
                                    what: format!("calling the external procedure `{symbol}`"),
                                });
                                return Ok(());
                            },
                        }
                    },
                    jai_jir::Callee::Indirect {
                        value,
                        signature: id,
                    } => {
                        let signature =
                            self.function.signatures.get(id).ok_or_else(|| {
                                Fault::new("indirect call has no source signature")
                            })?;
                        let slot = self.slot(*value)?.0;
                        if !signature.has_context()
                            && signature.calling_convention
                                == jai_semantic_model::ExecutableCallingConvention::Jai
                        {
                            CallTarget::ContextlessJai {
                                slot,
                                signature: *id,
                            }
                        } else if !signature.has_context() && instruction.results.len() <= 1 {
                            let source = ForeignSignature::new(self.image, signature)?;
                            let mut argument_types = signature.parameters.clone();
                            let fixed = signature.variadic.then_some(argument_types.len());
                            if fixed.is_some() {
                                argument_types.extend(
                                    arguments[argument_types.len()..]
                                        .iter()
                                        .map(|value| self.function.values[value.0 as usize].ty),
                                );
                            }
                            let native = self.native_call(
                                "indirect native call",
                                arguments,
                                &argument_types,
                                instruction.results.first().copied(),
                                signature.returns.first().copied(),
                                fixed,
                                signature.calling_convention,
                                signature.has_context(),
                                false,
                            )?;
                            CallTarget::Indirect {
                                slot,
                                signature: *id,
                                native: Some(Box::new(super::ops::IndirectNativeCall {
                                    call: native,
                                    source,
                                })),
                            }
                        } else {
                            CallTarget::Indirect {
                                slot,
                                signature: *id,
                                native: None,
                            }
                        }
                    },
                };
                let arguments = context
                    .iter()
                    .chain(arguments)
                    .map(|value| self.slot(*value).map(|(slot, kind)| (slot, kind.size())))
                    .collect::<Result<Vec<_>, _>>()?;
                let results = instruction
                    .results
                    .iter()
                    .map(|value| self.slot(*value))
                    .collect::<Result<Vec<_>, _>>()?;
                ops.push(Op::Call {
                    function,
                    arguments,
                    results,
                    origin: self.function.call_origins.get(&instruction.id).cloned(),
                });
            },
            InstructionKind::CompileTime(operation) => {
                let (op, operand) = match operation {
                    CompileTimeOp::RuntimeService { witness, arguments } => {
                        let arguments = arguments
                            .iter()
                            .zip(witness.argument_layouts())
                            .map(|(value, layout)| {
                                self.slot(*value)
                                    .map(|(slot, _)| (slot, layout.size as u32))
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        let results = instruction
                            .results
                            .iter()
                            .map(|value| self.slot(*value))
                            .collect::<Result<Vec<_>, _>>()?;
                        ops.push(Op::RuntimeService {
                            service: witness.service(),
                            arguments,
                            results,
                        });
                        return Ok(());
                    },
                    CompileTimeOp::CompilerGetCode { root, scope } => (
                        CodeOp::GetCode {
                            scope: self.slot(*scope)?.0,
                        },
                        *root,
                    ),
                    CompileTimeOp::CompilerGetNodes { code } => {
                        (CodeOp::Query(CodeQuery::GetNodes), *code)
                    },
                    CompileTimeOp::CompilerCodeToString { code } => {
                        let query = if matches!(
                            super::resolved(self.image, self.function.values[code.0 as usize].ty),
                            Some(Type::Pointer { .. } | Type::Primitive(PrimitiveType::CodeNode)),
                        ) {
                            CodeQuery::NodeToString
                        } else {
                            CodeQuery::ToString
                        };
                        (CodeOp::Query(query), *code)
                    },
                    CompileTimeOp::CompilerCodeNodeLocation { node } => {
                        (CodeOp::Query(CodeQuery::Location), *node)
                    },
                    CompileTimeOp::CompilerCodeNodeCast { node, expected } => {
                        (CodeOp::Query(CodeQuery::Cast(expected.clone())), *node)
                    },
                    CompileTimeOp::CompilerCodeDeclarationNotes { node } => {
                        (CodeOp::Query(CodeQuery::DeclarationNotes), *node)
                    },
                    // A `Code_Argument` or `Code_Note` is an ordinary record here.
                    CompileTimeOp::CompilerCodeArgumentExpression { argument: record }
                    | CompileTimeOp::CompilerCodeArgumentName { argument: record }
                    | CompileTimeOp::CompilerCodeNoteText { note: record } => {
                        let field = match operation {
                            CompileTimeOp::CompilerCodeArgumentExpression { .. } => "expression",
                            CompileTimeOp::CompilerCodeArgumentName { .. } => "name",
                            _ => "text",
                        };
                        let (src, _) = self.slot(*record)?;
                        let record_type = self.function.values[record.0 as usize].ty;
                        let offset = self
                            .machine
                            .named_fields(self.image, record_type)?
                            .into_iter()
                            .find(|(name, ..)| name == field)
                            .map(|(_, offset, _)| offset as u32)
                            .ok_or_else(|| Fault::new(format!("record has no `{field}` field")))?;
                        let (dst, kind) = dst(self)?;
                        ops.push(Op::Field {
                            dst,
                            src,
                            offset,
                            kind,
                        });
                        return Ok(());
                    },
                    _ => {
                        ops.push(self.workspace(instruction, operation)?);
                        return Ok(());
                    },
                };
                let (operand, _) = self.slot(operand)?;
                let results = instruction
                    .results
                    .iter()
                    .map(|value| {
                        let (slot, kind) = self.slot(*value)?;
                        Ok((slot, self.function.values[value.0 as usize].ty, kind.size()))
                    })
                    .collect::<Result<Vec<_>, Fault>>()?;
                ops.push(Op::Code {
                    op,
                    operand,
                    results,
                });
            },
            InstructionKind::ExecutionResource(operation) => {
                ops.push(self.execution_resource(instruction, operation)?);
            },
            other => ops.push(Op::Unsupported {
                what: instruction_name(other),
            }),
        }
        Ok(())
    }

    /// The function a call or procedure reference at `instruction` targets, or
    /// `None` for an external procedure.
    fn machine_target(
        &mut self,
        instruction: jai_jir::InstId,
        reference: bool,
    ) -> Result<Option<u32>, Fault> {
        let target = if reference {
            self.product.function_ref_target(self.key, instruction)
        } else {
            self.product.call_target(self.key, instruction)
        }
        .cloned()
        .ok_or_else(|| {
            Fault::new(format!(
                "call site {} has no resolved target",
                instruction.0
            ))
        })?;
        match target {
            jai_jir::DirectCallTarget::Body(key) => {
                let product = self.product.for_body(&key);
                self.machine
                    .function_id_for_product(&product, &key)
                    .map(Some)
            },
            jai_jir::DirectCallTarget::Foreign(_) | jai_jir::DirectCallTarget::External => Ok(None),
        }
    }

    fn constant(
        &mut self,
        dst: Slot,
        kind: Kind,
        constant: jai_semantic_model::ConstId,
        ty: Option<TypeId>,
    ) -> Result<Op, Fault> {
        let value = self
            .image
            .constants
            .get(constant)
            .ok_or_else(|| Fault::new(format!("constant {constant} is undefined")))?;
        if let (ConstantValue::Integer(value), Kind::Int(width)) = (value, kind)
            && width.bits > 64
        {
            let value = super::exec::integer_constant_bits(value)?;
            return Ok(Op::WideWord {
                dst,
                value: super::exec::wrap(value, width),
            });
        }
        let word = match (value, kind) {
            (ConstantValue::Integer(value), Kind::Int(width)) => {
                Some(super::exec::wrap(super::exec::integer_constant_bits(value)?, width) as u64)
            },
            (ConstantValue::Integer(value), Kind::Pointer) => Some(
                u64::try_from(value).map_err(|_| Fault::new("pointer constant out of range"))?,
            ),
            (
                ConstantValue::AbsolutePointer {
                    ty: pointer_type,
                    address,
                },
                Kind::Pointer,
            ) if ty == Some(*pointer_type) => {
                if !jai_semantic_model::absolute_pointer_address_is_canonical(
                    address,
                    self.image.target,
                ) {
                    return Err(Fault::new(
                        "absolute pointer constant is outside the target pointer width",
                    ));
                }
                Some(u64::try_from(address).map_err(|_| {
                    Fault::new("absolute pointer constant is outside the VM address width")
                })?)
            },
            (ConstantValue::Bool(value), _) => Some(u64::from(*value)),
            (ConstantValue::Character(value), _) => Some(u64::from(*value)),
            (ConstantValue::Null, Kind::Pointer | Kind::Int(_)) => Some(0),
            (ConstantValue::Float(literal), Kind::F32 | Kind::F64) => {
                // The VM kind has a width even when the source type has no layout.
                let width = if kind == Kind::F32 {
                    FloatWidth::F32
                } else {
                    FloatWidth::F64
                };
                let bits = literal.bits_at_width(width).map_err(|error| {
                    Fault::new(format!(
                        "float literal `{}`: {error}",
                        literal.lexeme.replace('_', ""),
                    ))
                })?;
                Some(match bits {
                    FloatBits::F32(bits) => u64::from(bits),
                    FloatBits::F64(bits) => bits,
                })
            },
            _ => None,
        };
        if let Some(value) = word {
            return Ok(Op::Word { dst, value });
        }
        let ty = ty.ok_or_else(|| Fault::new("constant has no type"))?;
        let inputs = self.local_inputs()?;
        let program = match inputs.as_ref() {
            Some(inputs) => ConstantInputs::Local(inputs),
            None => ConstantInputs::Captured(self.product.as_ref()),
        };
        let address =
            self.machine
                .materialize(self.registers, self.image, program, constant, ty)?;
        Ok(Op::Constant {
            dst,
            address,
            size: kind.size(),
        })
    }
}
