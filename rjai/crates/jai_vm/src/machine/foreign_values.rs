//! Native value interpretation and shared pointer-field layout for reads,
//! capture, and pre-entry storage admission.

use std::ops::Range;

use jai_memory::{ReferenceObservation, Representation};
use jai_semantic_model::{LayoutId, LayoutIdentity, LayoutStore, PrimitiveType, Type, TypeId};

use super::{Fault, Image, ReferenceInterpretation};
use crate::machine::memory::representation_fault as failure;

/// Build the initialized byte buffer required by the native call bridge. Only
/// ABI padding may be replaced with zero; every payload byte must be readable.
pub(super) fn marshal_aggregate<'a>(
    size: usize,
    padding: jai_ffi::PaddingRanges<'_>,
    mut initialized_bytes: impl FnMut(Range<usize>) -> Result<&'a [u8], jai_memory::RepresentationError>,
) -> Result<Vec<u8>, Fault> {
    let mut bytes = vec![0; size];
    let mut start = 0;
    for stop in padding.chain(std::iter::once(size..size)) {
        let payload = start..stop.start;
        bytes[payload.clone()].copy_from_slice(initialized_bytes(payload).map_err(failure)?);
        start = stop.end;
    }
    Ok(bytes)
}

/// Import one ABI-decoded value through its actual source layout.
///
/// Nested pointer fields keep native-origin provenance. Addresses into live
/// machine storage recover that original allocation, without inventing array
/// view or semantic-Type authority from numeric bits.
pub(super) fn import_value(
    machine: &super::Machine,
    image: &Image<'_>,
    ty: TypeId,
    bytes: &[u8],
) -> Result<super::ExecutionArgument, Fault> {
    let mut value = Representation::foreign_bytes(bytes).map_err(failure)?;
    // Finish layout selection (and release its loan) before address recovery
    // enters the memory owner. Only this ABI import may recover storage.
    if !is_plain_primitive(&image.into(), ty) {
        let fields = {
            let mut layouts = machine.layouts(image);
            let shapes = ForeignLayout::new(image, &mut layouts, ty)?.pointer_shapes()?;
            select_fields(shapes, Some(&value))?
        };
        interpret_fields(&mut value, fields, Some(machine))?;
    }
    Ok(super::ExecutionArgument::encoded(value, machine))
}

#[derive(Clone, Copy)]
pub(crate) struct ValueLayout<'a> {
    pub(crate) types: &'a jai_semantic_model::TypeInterner,
    pub(crate) aggregates: &'a jai_semantic_model::AggregateStore,
    pub(crate) constants: &'a jai_semantic_model::ConstantInterner,
    pub(crate) target: &'a jai_semantic_model::TargetSpec,
}

impl<'a> ValueLayout<'a> {
    /// Scalar data or fixed arrays composed solely of such data: no padding,
    /// active-member selection, or implicit pointer fields at any depth.
    pub(super) fn is_plain_storage(&self, mut ty: TypeId) -> bool {
        while let Some(Type::FixedArray { element, .. }) = self.resolved(ty) {
            ty = *element;
        }
        is_plain_primitive(self, ty)
    }

    fn resolved(&self, mut ty: TypeId) -> Option<&'a Type> {
        loop {
            match self.types.get(ty) {
                Some(Type::Distinct { underlying, .. }) => ty = *underlying,
                other => return other,
            }
        }
    }
}

impl<'a> From<Image<'a>> for ValueLayout<'a> {
    fn from(image: Image<'a>) -> Self {
        Self {
            types: image.types,
            aggregates: image.aggregates,
            constants: image.constants,
            target: image.target,
        }
    }
}

impl<'a> From<&Image<'a>> for ValueLayout<'a> {
    fn from(image: &Image<'a>) -> Self {
        (*image).into()
    }
}

impl<'a> From<&ValueLayout<'a>> for ValueLayout<'a> {
    fn from(image: &ValueLayout<'a>) -> Self {
        *image
    }
}

pub(super) struct PointerField {
    pub(super) range: Range<usize>,
    pub(super) target: PointerTarget,
    pub(super) count_offset: Option<usize>,
}

/// The semantic owner of the bytes named by a pointer-shaped field.
#[derive(Clone, Copy)]
pub(super) enum PointerTarget {
    Opaque,
    Typed(TypeId),
    /// Counted byte storage, even when the selected type image omits `u8`.
    Bytes(Option<TypeId>),
    Dynamic,
    Handle,
    Procedure,
}

impl PointerTarget {
    pub(super) fn is_handle(self) -> bool {
        matches!(self, Self::Handle | Self::Procedure)
    }

    pub(super) fn pointee(self) -> Option<TypeId> {
        match self {
            Self::Typed(ty) => Some(ty),
            Self::Bytes(ty) => ty,
            Self::Opaque | Self::Dynamic | Self::Handle | Self::Procedure => None,
        }
    }
}

/// Read an optional descriptor count in the source target's integer width.
pub(super) fn pointer_count(
    image: &Image<'_>,
    value: &Representation<ReferenceInterpretation>,
    field: &PointerField,
) -> Result<Option<u64>, Fault> {
    let Some(offset) = field.count_offset else {
        return Ok(None);
    };
    let width = usize::try_from(image.target.int_size())
        .map_err(|_| Fault::new("native descriptor count width is not addressable"))?;
    let end = offset
        .checked_add(width)
        .ok_or_else(|| Fault::new("native descriptor count extent overflows"))?;
    let bytes = value.initialized_bytes(offset..end).map_err(failure)?;
    decode_pointer_count(bytes).map(Some)
}

pub(super) fn decode_pointer_count(bytes: &[u8]) -> Result<u64, Fault> {
    if bytes.is_empty() || bytes.last().is_some_and(|byte| byte & 0x80 != 0) {
        return Err(Fault::new(
            "native descriptor has a negative or empty count",
        ));
    }
    if bytes
        .get(8..)
        .is_some_and(|high| high.iter().any(|byte| *byte != 0))
    {
        return Err(Fault::new("native descriptor count is not addressable"));
    }
    let mut value = [0_u8; 8];
    let low = &bytes[..bytes.len().min(8)];
    value[..low.len()].copy_from_slice(low);
    Ok(u64::from_le_bytes(value))
}

#[derive(Clone)]
pub(super) struct PointerGuard {
    pub(super) range: Range<usize>,
    pub(super) expected: Vec<u8>,
    depth: usize,
}

/// Compact pointer fields with fixed-array repetition and tagged-union guards.
pub(super) struct PointerShape {
    range: Range<usize>,
    target: PointerTarget,
    count_offset: Option<(usize, usize)>,
    repeats: Vec<(usize, u64)>,
    guards: Vec<PointerGuard>,
}

/// Interpret address-shaped bytes written by native code using their declared
/// layout, without treating their numeric values as VM allocation identities.
pub(super) fn interpret_pointers<'a>(
    image: impl Into<ValueLayout<'a>>,
    ty: TypeId,
    value: &mut Representation<ReferenceInterpretation>,
) -> Result<(), Fault> {
    let image = image.into();
    if !value.has_foreign_origin(0..value.len()).map_err(failure)? {
        return Ok(());
    }
    let fields = pointer_fields(image, ty, Some(value))?;
    interpret_fields(value, fields, None)
}

fn interpret_fields(
    value: &mut Representation<ReferenceInterpretation>,
    fields: Vec<PointerField>,
    import: Option<&super::Machine>,
) -> Result<(), Fault> {
    for field in fields {
        let range = field.range;
        if !value.has_foreign_origin(range.clone()).map_err(failure)?
            || !matches!(
                value.reference(range.clone()).map_err(failure)?,
                ReferenceObservation::Absent
            )
        {
            continue;
        }
        let bytes = value.initialized_bytes(range.clone()).map_err(failure)?;
        if bytes.iter().all(|byte| *byte == 0) {
            continue;
        }
        let interpretation = if !value.is_foreign_origin(range.clone()).map_err(failure)? {
            ReferenceInterpretation::OpaqueAddress
        } else if let Some(machine) = import {
            let address = u64::from_ne_bytes(
                bytes
                    .try_into()
                    .map_err(|_| Fault::new("native pointer field has the wrong width"))?,
            );
            // Only a declared procedure slot crossing the native boundary
            // can recover a unique prior issuance. Neither opaque pointers
            // nor integer carriers may select a body or foreign provider.
            if matches!(field.target, PointerTarget::Procedure)
                && let Some(
                    reference @ (ReferenceInterpretation::Procedure(_)
                    | ReferenceInterpretation::ForeignProcedure(_)),
                ) = machine.memory.issued_reference(address)
            {
                reference
            } else {
                machine
                    .memory
                    .native_pointer_reference(address, &[])
                    .map(ReferenceInterpretation::Storage)
                    .unwrap_or(ReferenceInterpretation::NativePointer)
            }
        } else {
            ReferenceInterpretation::NativePointer
        };
        let bytes = bytes.to_vec();
        drop(
            value
                .write_reference(range, &bytes, interpretation)
                .map_err(|refused| failure(refused.error))?,
        );
    }
    Ok(())
}

/// Treat declared data fields freshly read from foreign-writable storage as
/// initialized while leaving aggregate padding indeterminate.
///
/// # Safety
/// The foreign-origin lanes must have been copied from a live, synchronized
/// native value of `ty`, with initialized physical data fields (and the active
/// tagged-union member). Overlay aliases supply no additional initialization
/// proof. Layout and foreign-origin flags alone are not proof.
pub(super) unsafe fn mark_foreign_data_fields<'a>(
    image: impl Into<ValueLayout<'a>>,
    ty: TypeId,
    value: &mut Representation<ReferenceInterpretation>,
) -> Result<(), Fault> {
    let image = image.into();
    if !value.has_foreign_origin(0..value.len()).map_err(failure)? {
        return Ok(());
    }
    // SAFETY: traversal promotes only declared fields of the caller-proved value.
    unsafe { ForeignLayout::new(image, &mut LayoutStore::new(), ty)?.mark_data(value) }
}

/// One declared layout for both data initialization and pointer discovery.
/// The store loan ties the layout ID to its issuer. No value facts or
/// addresses are shared across reads, even within a retained array.
pub(super) struct ForeignLayout<'image, 'store> {
    image: ValueLayout<'image>,
    layouts: &'store mut LayoutStore,
    id: LayoutId,
}

impl<'image, 'store> ForeignLayout<'image, 'store> {
    pub(super) fn new(
        image: impl Into<ValueLayout<'image>>,
        layouts: &'store mut LayoutStore,
        ty: TypeId,
    ) -> Result<Self, Fault> {
        let image = image.into();
        let id = layouts
            .layout_of(image.types, image.aggregates, ty, image.target)
            .map_err(Fault::layout)?;
        Ok(Self { image, layouts, id })
    }

    pub(super) fn size(&self) -> usize {
        self.layouts
            .get(self.id)
            .expect("computed native layout")
            .size as usize
    }

    pub(super) fn alignment(&self) -> u64 {
        self.layouts
            .get(self.id)
            .expect("computed native layout")
            .align
    }

    /// # Safety
    /// The caller must meet `mark_foreign_data_fields`' contract for this layout.
    unsafe fn mark_data(
        &mut self,
        value: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        // SAFETY: the layout identifies the caller-proved native value.
        unsafe { mark_layout_data_fields(&self.image, self.layouts, self.id, 0, value) }
    }

    /// Decode a typed value containing foreign lanes. Establish initializedness
    /// first: pointer guards read tags, and untagged unions may have pointer
    /// interpretations despite supplying no active-member initialization proof.
    ///
    /// # Safety
    /// The caller must meet `mark_foreign_data_fields`' contract for this layout.
    pub(super) unsafe fn decode(
        &mut self,
        value: &mut Representation<ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        // SAFETY: the caller proved the fields of this exact native value.
        unsafe { self.mark_data(value)? };
        let fields = self.pointer_fields(value)?;
        interpret_fields(value, fields, None)
    }

    pub(super) fn pointer_fields(
        &mut self,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<Vec<PointerField>, Fault> {
        select_fields(self.pointer_shapes()?, Some(value))
    }

    fn pointer_shapes(&mut self) -> Result<Vec<PointerShape>, Fault> {
        let mut fields = Vec::new();
        visit(
            &self.image,
            self.layouts,
            self.id,
            0,
            None,
            None,
            &mut Vec::new(),
            &mut Vec::new(),
            &mut fields,
        )?;
        Ok(fields)
    }
}

/// # Safety
/// The layout and offset must identify a subvalue of the caller-proved live,
/// synchronized native value, whose physical fields are initialized.
unsafe fn mark_layout_data_fields(
    image: &ValueLayout<'_>,
    layouts: &mut LayoutStore,
    id: LayoutId,
    offset: usize,
    value: &mut Representation<ReferenceInterpretation>,
) -> Result<(), Fault> {
    let layout = layouts
        .get(id)
        .ok_or_else(|| Fault::new("native value layout is missing"))?
        .clone();
    let end = offset
        .checked_add(layout.size as usize)
        .filter(|end| *end <= value.len())
        .ok_or_else(|| Fault::new("native value field exceeds its representation"))?;
    // SAFETY: recursion keeps the same typed-value proof and excludes padding
    // by following physical field layouts and the selected union tag.
    unsafe {
        match &layout.identity {
            LayoutIdentity::Pointer | LayoutIdentity::TargetInteger => {
                mark_foreign_range(value, offset..end)
            },
            LayoutIdentity::PhysicalAggregate(_) => {
                mark_physical_fields(image, layouts, &layout, offset, value)
            },
            LayoutIdentity::Semantic(ty) => match image.resolved(*ty) {
                Some(Type::Primitive(PrimitiveType::Void)) => Ok(()),
                Some(Type::Primitive(PrimitiveType::String | PrimitiveType::Any)) => {
                    mark_physical_fields(image, layouts, &layout, offset, value)
                },
                Some(
                    Type::Primitive(_)
                    | Type::Pointer { .. }
                    | Type::Procedure { .. }
                    | Type::Null
                    | Type::UntypedInteger
                    | Type::UntypedFloat,
                ) => mark_foreign_range(value, offset..end),
                Some(Type::FixedArray { element, length }) => {
                    if image.is_plain_storage(*element) {
                        // Primitive scalar arrays have no padding or inactive
                        // fields. Load all native lanes, not private holes.
                        return value.initialize_foreign_lanes(offset..end).map_err(failure);
                    }
                    let child = layouts
                        .layout_of(image.types, image.aggregates, *element, image.target)
                        .map_err(Fault::layout)?;
                    let stride = layouts
                        .get(child)
                        .ok_or_else(|| Fault::new("native array element layout is missing"))?
                        .size as usize;
                    if stride == 0 {
                        return Ok(());
                    }
                    for index in 0..usize::try_from(*length)
                        .map_err(|_| Fault::new("native array extent is not addressable"))?
                    {
                        let at = index
                            .checked_mul(stride)
                            .and_then(|step| offset.checked_add(step))
                            .ok_or_else(|| Fault::new("native array field offset overflows"))?;
                        mark_layout_data_fields(image, layouts, child, at, value)?;
                    }
                    Ok(())
                },
                Some(Type::Aggregate { definition, .. }) => {
                    let aggregate = image
                        .aggregates
                        .get(*definition)
                        .ok_or_else(|| Fault::new("native aggregate definition is missing"))?;
                    match aggregate.key.kind {
                        jai_semantic_model::AggregateKind::Enum
                        | jai_semantic_model::AggregateKind::EnumFlags => {
                            mark_foreign_range(value, offset..end)
                        },
                        jai_semantic_model::AggregateKind::Union => mark_tagged_union_field(
                            image, layouts, &layout, aggregate, offset, value,
                        ),
                        jai_semantic_model::AggregateKind::Struct
                        | jai_semantic_model::AggregateKind::Interface => {
                            mark_physical_fields(image, layouts, &layout, offset, value)
                        },
                    }
                },
                Some(Type::ArrayView { .. } | Type::ResizableArray { .. }) => {
                    mark_physical_fields(image, layouts, &layout, offset, value)
                },
                _ if !layout.physical_fields().next().is_none() => {
                    mark_physical_fields(image, layouts, &layout, offset, value)
                },
                _ => mark_foreign_range(value, offset..end),
            },
        }
    }
}

/// # Safety
/// `layout` at `offset` must describe a subvalue of the caller-proved native
/// value, with every physical data field initialized and synchronized.
unsafe fn mark_physical_fields(
    image: &ValueLayout<'_>,
    layouts: &mut LayoutStore,
    layout: &jai_semantic_model::Layout,
    offset: usize,
    value: &mut Representation<ReferenceInterpretation>,
) -> Result<(), Fault> {
    for field in layout.physical_fields() {
        let at = offset
            .checked_add(field.offset as usize)
            .ok_or_else(|| Fault::new("native field offset overflows"))?;
        // SAFETY: this is a declared field of the caller-proved native value.
        unsafe { mark_layout_data_fields(image, layouts, field.layout, at, value)? };
    }
    Ok(())
}

/// # Safety
/// The layout and aggregate at `offset` must describe the caller-proved
/// native union, with its tag and selected member initialized and synchronized.
unsafe fn mark_tagged_union_field(
    image: &ValueLayout<'_>,
    layouts: &mut LayoutStore,
    layout: &jai_semantic_model::Layout,
    aggregate: &jai_semantic_model::AggregateDef,
    offset: usize,
    value: &mut Representation<ReferenceInterpretation>,
) -> Result<(), Fault> {
    let Some(tag) = &aggregate.union_tag else {
        // An untagged union has no active-member proof; leave its payload lanes
        // under their existing initializedness facts.
        return Ok(());
    };
    let tag_field = layout
        .fields
        .iter()
        .find(|field| field.name == tag.name)
        .ok_or_else(|| Fault::new("native union tag has no layout field"))?;
    let tag_layout = layouts
        .get(tag_field.layout)
        .ok_or_else(|| Fault::new("native union tag layout is missing"))?
        .clone();
    let tag_start = offset
        .checked_add(tag_field.offset as usize)
        .ok_or_else(|| Fault::new("native union tag offset overflows"))?;
    let tag_end = tag_start
        .checked_add(tag_layout.size as usize)
        .ok_or_else(|| Fault::new("native union tag extent overflows"))?;
    // SAFETY: the tag is a declared initialized field of the native value.
    unsafe { mark_layout_data_fields(image, layouts, tag_field.layout, tag_start, value)? };
    let actual = value
        .initialized_bytes(tag_start..tag_end)
        .map_err(failure)?
        .to_vec();
    let members = aggregate
        .field_records()
        .map_err(|error| Fault::new(error.to_string()))?;
    for field in layout.physical_fields() {
        if field.name == tag.name {
            continue;
        }
        let Some(member) = members.get_by_name(&field.name) else {
            continue;
        };
        let Some(jai_semantic_model::ConstantValue::Integer(expected)) =
            member.union_tag().and_then(|id| image.constants.get(id))
        else {
            continue;
        };
        if integer_matches_layout(&actual, expected) {
            let at = offset
                .checked_add(field.offset as usize)
                .ok_or_else(|| Fault::new("native union member offset overflows"))?;
            // SAFETY: the initialized tag selects this active native member.
            unsafe { mark_layout_data_fields(image, layouts, field.layout, at, value)? };
        }
    }
    Ok(())
}

fn integer_matches_layout(actual: &[u8], expected: &num_bigint::BigInt) -> bool {
    let (sign, bytes) = expected.to_bytes_le();
    let expected_bytes = if sign == num_bigint::Sign::Minus {
        expected.to_signed_bytes_le()
    } else {
        bytes
    };
    let fill = if sign == num_bigint::Sign::Minus {
        0xFF
    } else {
        0
    };
    actual
        .iter()
        .enumerate()
        .all(|(index, byte)| *byte == expected_bytes.get(index).copied().unwrap_or(fill))
}

/// # Safety
/// Every foreign-origin byte in `range` must be initialized data from the
/// caller-proved native value, not padding or an inactive union member.
unsafe fn mark_foreign_range(
    value: &mut Representation<ReferenceInterpretation>,
    range: Range<usize>,
) -> Result<(), Fault> {
    if value.has_foreign_origin(range.clone()).map_err(failure)? {
        // SAFETY: the caller proved the native lanes of this active data field.
        unsafe { value.initialize_typed_bytes(range) }.map_err(failure)?;
    }
    Ok(())
}

pub(super) fn pointer_fields<'a>(
    image: impl Into<ValueLayout<'a>>,
    ty: TypeId,
    value: Option<&Representation<ReferenceInterpretation>>,
) -> Result<Vec<PointerField>, Fault> {
    let mut layouts = LayoutStore::new();
    pointer_fields_with_layouts(image, &mut layouts, ty, value)
}

pub(super) fn pointer_fields_with_layouts<'a>(
    image: impl Into<ValueLayout<'a>>,
    layouts: &mut LayoutStore,
    ty: TypeId,
    value: Option<&Representation<ReferenceInterpretation>>,
) -> Result<Vec<PointerField>, Fault> {
    select_fields(pointer_shapes_with_layouts(image, layouts, ty)?, value)
}

fn select_fields(
    shapes: Vec<PointerShape>,
    value: Option<&Representation<ReferenceInterpretation>>,
) -> Result<Vec<PointerField>, Fault> {
    let mut fields = Vec::new();
    for shape in shapes {
        shape.for_each(&mut |field, guards| {
            if let Some(value) = value {
                for guard in guards {
                    let actual = value
                        .initialized_bytes(guard.range.clone())
                        .map_err(failure)?;
                    if actual != guard.expected.as_slice() {
                        return Ok(true);
                    }
                }
            }
            fields.push(field);
            Ok(true)
        })?;
    }
    Ok(fields)
}

impl PointerShape {
    pub(super) fn for_each(
        &self,
        visit: &mut impl FnMut(PointerField, &[PointerGuard]) -> Result<bool, Fault>,
    ) -> Result<(), Fault> {
        fn expand(
            shape: &PointerShape,
            depth: usize,
            offsets: &mut Vec<usize>,
            visit: &mut impl FnMut(PointerField, &[PointerGuard]) -> Result<bool, Fault>,
        ) -> Result<bool, Fault> {
            if let Some(&(stride, count)) = shape.repeats.get(depth) {
                for index in 0..count {
                    let delta = usize::try_from(index)
                        .ok()
                        .and_then(|index| index.checked_mul(stride))
                        .ok_or_else(|| Fault::new("native array offset overflows"))?;
                    offsets.push(delta);
                    let keep_going = expand(shape, depth + 1, offsets, visit)?;
                    offsets.pop();
                    if !keep_going {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }
            let displacement = |depth: usize| -> Result<usize, Fault> {
                offsets[..depth].iter().try_fold(0_usize, |sum, offset| {
                    sum.checked_add(*offset)
                        .ok_or_else(|| Fault::new("native field offset overflows"))
                })
            };
            let delta = displacement(offsets.len())?;
            let start = shape
                .range
                .start
                .checked_add(delta)
                .ok_or_else(|| Fault::new("native pointer offset overflows"))?;
            let end = shape
                .range
                .end
                .checked_add(delta)
                .ok_or_else(|| Fault::new("native pointer extent overflows"))?;
            let count_offset = shape
                .count_offset
                .map(|(offset, depth)| {
                    offset
                        .checked_add(displacement(depth)?)
                        .ok_or_else(|| Fault::new("native count offset overflows"))
                })
                .transpose()?;
            let guards =
                shape
                    .guards
                    .iter()
                    .map(|guard| {
                        let delta = displacement(guard.depth)?;
                        Ok(PointerGuard {
                            range: guard
                                .range
                                .start
                                .checked_add(delta)
                                .ok_or_else(|| Fault::new("native union tag offset overflows"))?
                                ..guard.range.end.checked_add(delta).ok_or_else(|| {
                                    Fault::new("native union tag extent overflows")
                                })?,
                            expected: guard.expected.clone(),
                            depth: 0,
                        })
                    })
                    .collect::<Result<Vec<_>, Fault>>()?;
            visit(
                PointerField {
                    range: start..end,
                    target: shape.target,
                    count_offset,
                },
                &guards,
            )
        }
        expand(self, 0, &mut Vec::new(), visit).map(|_| ())
    }
}

#[cfg(test)]
pub(super) fn pointer_shapes<'a>(
    image: impl Into<ValueLayout<'a>>,
    ty: TypeId,
) -> Result<Vec<PointerShape>, Fault> {
    let mut layouts = LayoutStore::new();
    pointer_shapes_with_layouts(image, &mut layouts, ty)
}

fn is_plain_primitive(image: &ValueLayout<'_>, ty: TypeId) -> bool {
    matches!(
        image.resolved(ty),
        Some(Type::Primitive(
            PrimitiveType::Void
                | PrimitiveType::Bool
                | PrimitiveType::U8
                | PrimitiveType::U16
                | PrimitiveType::U32
                | PrimitiveType::U64
                | PrimitiveType::U128
                | PrimitiveType::S8
                | PrimitiveType::S16
                | PrimitiveType::S32
                | PrimitiveType::S64
                | PrimitiveType::S128
                | PrimitiveType::F32
                | PrimitiveType::F64
        ))
    )
}

pub(super) fn pointer_shapes_with_layouts<'a>(
    image: impl Into<ValueLayout<'a>>,
    layouts: &mut LayoutStore,
    ty: TypeId,
) -> Result<Vec<PointerShape>, Fault> {
    let image = image.into();
    if is_plain_primitive(&image, ty) {
        return Ok(Vec::new());
    }
    ForeignLayout::new(image, layouts, ty)?.pointer_shapes()
}

fn visit(
    image: &ValueLayout<'_>,
    layouts: &mut LayoutStore,
    id: LayoutId,
    offset: usize,
    inherited_target: Option<PointerTarget>,
    count_offset: Option<(usize, usize)>,
    repeats: &mut Vec<(usize, u64)>,
    guards: &mut Vec<PointerGuard>,
    fields: &mut Vec<PointerShape>,
) -> Result<(), Fault> {
    let layout = layouts
        .get(id)
        .ok_or_else(|| Fault::new("native value layout is missing"))?
        .clone();
    let semantic = match &layout.identity {
        LayoutIdentity::Semantic(ty) => image.resolved(*ty),
        _ => None,
    };
    let pointer = matches!(layout.identity, LayoutIdentity::Pointer)
        || matches!(
            semantic,
            Some(
                Type::Pointer { .. }
                    | Type::Procedure { .. }
                    | Type::Primitive(
                        PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode
                    )
            )
        );
    if pointer {
        let end = offset
            .checked_add(layout.size as usize)
            .ok_or_else(|| Fault::new("native pointer extent overflows"))?;
        let target = match semantic {
            Some(Type::Pointer {
                pointee,
                typed: true,
            }) => {
                if matches!(
                    image.resolved(*pointee),
                    Some(Type::Primitive(PrimitiveType::Void) | Type::Procedure { .. })
                ) {
                    PointerTarget::Opaque
                } else {
                    PointerTarget::Typed(*pointee)
                }
            },
            Some(Type::Pointer { .. }) => PointerTarget::Opaque,
            Some(Type::Procedure { .. }) => PointerTarget::Procedure,
            Some(Type::Primitive(
                PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode,
            )) => PointerTarget::Handle,
            _ => inherited_target.unwrap_or(PointerTarget::Opaque),
        };
        fields.push(PointerShape {
            range: offset..end,
            target,
            count_offset,
            repeats: repeats.clone(),
            guards: guards.clone(),
        });
        return Ok(());
    }
    if let Some(Type::FixedArray { element, length }) = semantic {
        let child = layouts
            .layout_of(image.types, image.aggregates, *element, image.target)
            .map_err(Fault::layout)?;
        let stride = layouts
            .get(child)
            .ok_or_else(|| Fault::new("native array layout is missing"))?
            .size as usize;
        if stride != 0 && *length != 0 {
            repeats.push((stride, *length));
            visit(
                image, layouts, child, offset, None, None, repeats, guards, fields,
            )?;
            repeats.pop();
        }
    } else {
        // An untagged native union has no active-member provenance,
        // so pointer interpretations cannot be discarded through an overlay.
        for field in layout.physical_fields() {
            let guard = if let Some(Type::Aggregate { definition, .. }) = semantic
                && let Some(aggregate) = image.aggregates.get(*definition)
                && let Some(tag) = &aggregate.union_tag
                && let Some(member) = aggregate
                    .field_records()
                    .ok()
                    .and_then(|members| members.get_by_name(&field.name))
                && let Some(jai_semantic_model::ConstantValue::Integer(expected)) =
                    member.union_tag().and_then(|id| image.constants.get(id))
            {
                let tag_field = layout
                    .fields
                    .iter()
                    .find(|field| field.name == tag.name)
                    .ok_or_else(|| Fault::new("native union tag has no layout field"))?;
                let tag_layout = layouts
                    .get(tag_field.layout)
                    .ok_or_else(|| Fault::new("native union tag layout is missing"))?;
                let start = offset
                    .checked_add(tag_field.offset as usize)
                    .ok_or_else(|| Fault::new("native union tag offset overflows"))?;
                let end = start
                    .checked_add(tag_layout.size as usize)
                    .ok_or_else(|| Fault::new("native union tag extent overflows"))?;
                let (sign, bytes) = expected.to_bytes_le();
                let expected_bytes = if sign == num_bigint::Sign::Minus {
                    expected.to_signed_bytes_le()
                } else {
                    bytes
                };
                let fill = if sign == num_bigint::Sign::Minus {
                    0xFF
                } else {
                    0
                };
                Some(PointerGuard {
                    range: start..end,
                    expected: (0..end - start)
                        .map(|index| expected_bytes.get(index).copied().unwrap_or(fill))
                        .collect(),
                    depth: repeats.len(),
                })
            } else {
                None
            };
            let at = offset
                .checked_add(field.offset as usize)
                .ok_or_else(|| Fault::new("native field offset overflows"))?;
            let target = if matches!(semantic, Some(Type::Primitive(PrimitiveType::Any))) {
                Some(PointerTarget::Dynamic)
            } else if field.name == "data" {
                match semantic {
                    Some(Type::ArrayView { element } | Type::ResizableArray { element }) => {
                        Some(PointerTarget::Typed(*element))
                    },
                    Some(Type::Primitive(PrimitiveType::String)) => Some(PointerTarget::Bytes(
                        image.types.find(&Type::Primitive(PrimitiveType::U8)),
                    )),
                    _ => None,
                }
            } else {
                None
            };
            let count_offset = if target.is_some()
                && field.name == "data"
                && matches!(
                    semantic,
                    Some(
                        Type::ArrayView { .. }
                            | Type::ResizableArray { .. }
                            | Type::Primitive(PrimitiveType::String)
                    )
                ) {
                layout
                    .fields
                    .iter()
                    .find(|field| field.name == "count")
                    .and_then(|field| offset.checked_add(field.offset as usize))
                    .map(|offset| (offset, repeats.len()))
            } else {
                None
            };
            let guarded = guard.is_some();
            if let Some(guard) = guard {
                guards.push(guard);
            }
            visit(
                image,
                layouts,
                field.layout,
                at,
                target,
                count_offset,
                repeats,
                guards,
                fields,
            )?;
            if guarded {
                guards.pop();
            }
        }
    }
    Ok(())
}
