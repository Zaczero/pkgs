//! Returned storage, typed projections, and their retained source custody.

use super::*;

mod array_view;
mod publication;
mod selected_place;
pub use array_view::OwnedArrayView;
pub use publication::{PublishedConstant, PublishedResults};

/// Retained result storage from one completed activation.
///
/// Its public operations observe values and create read projections. Retaining
/// a return preserves its storage dependencies but does not provide an
/// activation or authority to execute further work.
pub struct RawReturn {
    pub(in crate::machine) image: Arc<ReturnedImage>,
    world: Arc<crate::machine::MachineWorld>,
    memory: memory::Memory,
    publication: Option<Box<PublishedResults>>,
}

pub(in crate::machine) struct ReturnedImage {
    code_types: Option<Box<crate::machine::code::CastSources>>,
    type_origin: Arc<()>,
    pub(in crate::machine) values: Arc<Vec<Representation<ReferenceInterpretation>>>,
    stack: memory::ReturnedStackIdentity,
    frame: Option<ReturnedFrame>,
    instructions: u64,
    machine: u64,
    memory: memory::MemoryAccess,
}

pub(in crate::machine) struct RetainedReturn {
    image: Arc<ReturnedImage>,
    exported: std::sync::Weak<RawReturn>,
}

struct ReturnedFrame {
    product: std::sync::Arc<crate::machine::ExecutableInputProduct>,
    base: usize,
    results: Option<Vec<(Slot, u32)>>,
}

impl ReturnedFrame {
    fn capture(run: &Run) -> Option<Self> {
        let frame = run.core().frames.first()?;
        Some(Self {
            product: std::sync::Arc::clone(&frame.code.product),
            base: frame.base,
            results: frame.return_slots().map(<[_]>::to_vec),
        })
    }
}

impl RawReturn {
    /// Authenticate the real returned frame against the receiving memory owner
    /// and the descriptor source, without exposing the world or frame.
    pub(in crate::machine) fn reflection_product(
        &self,
        machine: &Machine,
        source: jai_semantic_model::TypeInfoSource,
    ) -> Result<&Arc<crate::machine::ExecutableInputProduct>, Fault> {
        if !Arc::ptr_eq(&machine.world, &self.world) {
            return Err(Fault::new(
                "returned reflection belongs to another execution world",
            ));
        }
        let product = &self
            .image
            .frame
            .as_ref()
            .ok_or_else(|| Fault::new("returned reflection has no original frame"))?
            .product;
        let image = product.image();
        if source.ty.owner() != image.owner || !source.target.same_semantics(image.target) {
            return Err(Fault::new(
                "returned reflection belongs to another semantic input",
            ));
        }
        Ok(product)
    }

    /// Which inspected procedure authorized this activation to recover the
    /// Type from its descriptor? No executable or Code view is retained here.
    pub fn observed_type_source(
        &self,
        value: &crate::RetainedTypeValue,
    ) -> Option<jai_codetree::CodeRevisionIdentity> {
        self.image
            .code_types
            .as_ref()?
            .get(&value.reference())
            .copied()
    }

    /// Whether this execution emitted the provenance. A forwarded Type can
    /// instead belong to an earlier return, even from the same Program.
    pub fn emitted_type_origin(&self, origin: &crate::ExecutedTypeValueOrigin) -> bool {
        Arc::ptr_eq(&self.image.type_origin, &origin.run)
    }

    pub fn machine_identity(&self) -> u64 {
        self.image.machine
    }
    pub(in crate::machine) fn instruction_count(&self) -> u64 {
        self.image.instructions
    }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = Result<&[u8], Fault>> {
        self.image.values.iter().map(|value| {
            value
                .initialized_bytes(0..value.len())
                .map_err(memory::representation_fault)
        })
    }
    pub fn len(&self) -> usize {
        self.image.values.len()
    }
    pub fn is_empty(&self) -> bool {
        self.image.values.is_empty()
    }
    /// Reports whether the returned slot has no, partial, or complete
    /// initialized-byte facts without reading its payload.
    pub fn value_initialization(
        &self,
        index: usize,
    ) -> Result<jai_memory::InitializationState, Fault> {
        let value = self
            .image
            .values
            .get(index)
            .ok_or_else(|| Fault::new("a returned value index is out of bounds"))?;
        value
            .initialization_state(0..value.len())
            .map_err(memory::representation_fault)
    }
    pub fn bytes(&self, index: usize) -> Result<&[u8], Fault> {
        let value = self
            .image
            .values
            .get(index)
            .ok_or_else(|| Fault::new("a returned value index is out of bounds"))?;
        value
            .initialized_bytes(0..value.len())
            .map_err(memory::representation_fault)
    }

    pub(in crate::machine) fn native_references(
        &self,
        memory: &crate::machine::Memory,
        kind: jai_ffi::NativeValueKind,
        frames: &[memory::StorageReference],
    ) -> Result<Vec<memory::StorageReference>, Fault> {
        let value = self
            .image
            .values
            .first()
            .ok_or_else(|| Fault::new("a native callback result is missing"))?;
        let mut references = Vec::new();
        for (interpretation, range) in value
            .interpretations(0..value.len())
            .map_err(memory::representation_fault)?
        {
            if let Some(reference) = interpretation.storage() {
                references.push(reference.clone());
            } else if matches!(interpretation, ReferenceInterpretation::NativePointer)
                && range.len() == 8
            {
                let bytes = value
                    .initialized_bytes(range)
                    .map_err(memory::representation_fault)?;
                let address = u64::from_ne_bytes(bytes.try_into().expect("native pointer width"));
                if let Some(reference) = memory.native_argument_reference(address, frames)? {
                    references.push(reference);
                }
            }
        }
        if kind == jai_ffi::NativeValueKind::Scalar(jai_ffi::Scalar::Pointer) {
            let address = u64::from_ne_bytes(
                self.bytes(0)?
                    .try_into()
                    .map_err(|_| Fault::new("a native callback pointer has the wrong width"))?,
            );
            let interpretation = match crate::machine::memory::interpreted_reference(value, 0..8)
                .map_err(memory::representation_fault)?
            {
                jai_memory::ReferenceObservation::Complete(interpretation) => Some(interpretation),
                _ => None,
            };
            let candidate = if interpretation
                .and_then(ReferenceInterpretation::storage)
                .is_some()
            {
                None
            } else {
                memory.native_argument_reference(address, frames)?
            };
            if let Some(reference) =
                crate::machine::foreign::admit_native_address(interpretation, candidate)?
            {
                references.push(reference);
            }
        }
        Ok(references)
    }

    pub(in crate::machine) fn native_stack_references(
        &self,
    ) -> Result<Vec<memory::StorageReference>, Fault> {
        self.memory.returned_stack_references(self.image.stack)
    }

    pub fn projection(self: &Arc<Self>, index: usize) -> Result<OwnedReadProjection, Fault> {
        let frame = self
            .image
            .frame
            .as_ref()
            .ok_or_else(|| Fault::new("a return has no root frame"))?;
        project_returned(
            self,
            &frame.product,
            frame.base,
            frame.results.as_deref(),
            index,
        )
    }

    pub(in crate::machine) fn from_run(
        values: Vec<Representation<ReferenceInterpretation>>,
        run: &mut Run,
        machine: &Machine,
    ) -> Self {
        Self {
            image: RetainedReturn::from_run(values, run, machine).image,
            world: Arc::clone(&machine.world),
            memory: machine.memory.clone(),
            publication: None,
        }
    }
}

impl RetainedReturn {
    pub(in crate::machine) fn from_run(
        values: Vec<Representation<ReferenceInterpretation>>,
        run: &mut Run,
        machine: &Machine,
    ) -> Self {
        debug_assert_eq!(run.stop, RunStop::Returned);
        let stack = run
            .core_mut()
            .stack
            .take()
            .expect("a returned run transfers its stack once");
        let dependencies = run.core_mut().take_stack_dependencies();
        Self {
            image: Arc::new(ReturnedImage {
                code_types: run
                    .core_mut()
                    .registers
                    .code_types
                    .take()
                    .and_then(|types| types.casts),
                type_origin: Arc::clone(&run.core().type_origin),
                values: Arc::new(values),
                stack: machine.memory.retain_returned_stack(stack, dependencies),
                frame: ReturnedFrame::capture(run),
                instructions: run.core().registers.instructions,
                machine: run.machine,
                memory: memory::MemoryAccess::new(machine),
            }),
            exported: std::sync::Weak::new(),
        }
    }

    pub(in crate::machine) fn export(&mut self, machine: &Machine) -> Arc<RawReturn> {
        if let Some(exported) = self.exported.upgrade() {
            return exported;
        }
        machine
            .memory
            .retain_returned_stack_root(self.image.stack)
            .into_dependency();
        let exported = Arc::new(RawReturn {
            image: Arc::clone(&self.image),
            world: Arc::clone(&machine.world),
            memory: machine.memory.clone(),
            publication: None,
        });
        self.exported = Arc::downgrade(&exported);
        exported
    }

    pub(in crate::machine) fn release(self, memory: &memory::Memory) {
        memory.release_returned_stack(self.image.stack);
    }

    pub(in crate::machine) fn into_stack_dependency(self) -> memory::ReturnedStackIdentity {
        self.image.stack
    }
}

fn project_returned(
    returned: &Arc<RawReturn>,
    product: &std::sync::Arc<crate::machine::ExecutableInputProduct>,
    base: usize,
    values: Option<&[(Slot, u32)]>,
    index: usize,
) -> Result<OwnedReadProjection, Fault> {
    let function = product
        .function()
        .ok_or_else(|| Fault::new("a return has no selected root body"))?;
    let signature = function
        .signatures
        .get(&function.signature)
        .ok_or_else(|| Fault::new("a return has no selected root header"))?;
    if signature.returns.len() != returned.image.values.len() {
        return Err(Fault::new("a procedure returned the wrong result count"));
    }
    let ty = *signature
        .returns
        .get(index)
        .ok_or_else(|| Fault::new("a returned value index is out of bounds"))?;
    let values = values.ok_or_else(|| Fault::new("a return has no original return site"))?;
    let (slot, size) = *values
        .get(index)
        .ok_or_else(|| Fault::new("a return site has no result member"))?;
    let value = &returned.image.values[index];
    if value.len() != size as usize {
        return Err(Fault::new("a returned representation has the wrong extent"));
    }
    let mut value = value
        .project(0..value.len())
        .map_err(memory::representation_fault)?;
    crate::machine::foreign_values::interpret_pointers(product.image(), ty, &mut value)?;
    Ok(OwnedReadProjection {
        value: Arc::new(value),
        memory: returned.image.memory.clone(),
        image: product.shared_image(),
        ty,
        machine: returned.machine_identity(),
        source: Arc::new(ProjectionSource::Returned {
            returned: Arc::clone(returned),
            range: base + slot as usize..base + slot as usize + size as usize,
        }),
    })
}

#[derive(Clone)]
pub struct ProgramValueRead(ProgramValueReadSource);

#[derive(Clone)]
enum ProgramValueReadSource {
    Projection(OwnedReadProjection),
    ReferenceFree {
        value: crate::machine::ExecutionArgument,
        ty: TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    },
}

impl ProgramValueRead {
    pub fn from_projection(value: OwnedReadProjection) -> Self {
        Self(ProgramValueReadSource::Projection(value))
    }

    pub fn reference_free(
        value: crate::machine::ExecutionArgument,
        ty: TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Self, Fault> {
        let snapshot = value
            .representation()
            .snapshot()
            .map_err(memory::representation_fault)?;
        if !snapshot.references().is_empty() {
            return Err(Fault::new(
                "reference-bearing program input requires its original memory projection",
            ));
        }
        Ok(Self(ProgramValueReadSource::ReferenceFree {
            value,
            ty,
            image,
        }))
    }

    pub(in crate::machine) fn belongs_to(&self, machine: &Machine) -> bool {
        match &self.0 {
            ProgramValueReadSource::Projection(value) => value.belongs_to(machine),
            ProgramValueReadSource::ReferenceFree { .. } => true,
        }
    }

    pub(in crate::machine) fn ty(&self) -> TypeId {
        match &self.0 {
            ProgramValueReadSource::Projection(value) => value.ty(),
            ProgramValueReadSource::ReferenceFree { ty, .. } => *ty,
        }
    }

    pub(in crate::machine) fn image(&self) -> Image<'_> {
        match &self.0 {
            ProgramValueReadSource::Projection(value) => value.image(),
            ProgramValueReadSource::ReferenceFree { image, .. } => Image::from_frozen(image),
        }
    }

    pub(in crate::machine) fn representation(&self) -> &Representation<ReferenceInterpretation> {
        match &self.0 {
            ProgramValueReadSource::Projection(value) => value.representation(),
            ProgramValueReadSource::ReferenceFree { value, .. } => value.representation(),
        }
    }
}

#[derive(Clone)]
pub struct OwnedReadProjection {
    value: Arc<Representation<ReferenceInterpretation>>,
    memory: memory::MemoryAccess,
    image: std::sync::Arc<dyn crate::machine::ExecutableImage>,
    ty: TypeId,
    machine: u64,
    source: Arc<ProjectionSource>,
}

#[derive(Clone)]
enum ProjectionSource {
    Produced {
        owner: Arc<crate::machine::produced::ProducedValueOwner>,
        range: std::ops::Range<u64>,
    },
    Returned {
        returned: Arc<RawReturn>,
        range: std::ops::Range<usize>,
    },
    Global {
        key: Option<jai_jir::GlobalKey>,
        range: std::ops::Range<u64>,
        storage: StorageReference,
        world: Arc<crate::machine::MachineWorld>,
    },
    Normalized {
        original: Arc<OwnedReadProjection>,
    },
    StoredElement {
        original: Arc<OwnedReadProjection>,
        storage: StorageReference,
    },
    Derived {
        original: Arc<OwnedReadProjection>,
        owner: Arc<crate::machine::ExecutionArgument>,
    },
}

impl OwnedReadProjection {
    pub(in crate::machine) fn produced(
        value: Arc<Representation<ReferenceInterpretation>>,
        machine: &Machine,
        image: Arc<jai_jir::FrozenSemanticImage>,
        ty: TypeId,
        owner: Arc<crate::machine::produced::ProducedValueOwner>,
    ) -> Self {
        let address = owner.allocation.address();
        let end = address + value.len() as u64;
        Self {
            value,
            memory: memory::MemoryAccess::new(machine),
            image,
            ty,
            machine: machine.identity(),
            source: Arc::new(ProjectionSource::Produced {
                owner,
                range: address..end,
            }),
        }
    }

    /// Retain the executed Type's original nominal input without reflection.
    ///
    /// This reads only the complete issued interpretation of a Type slot.
    /// Nested storage is projected normally before requesting its Type meaning.
    pub fn type_value(&self) -> Result<Option<crate::RetainedTypeValue>, Fault> {
        if !matches!(
            crate::machine::decode::resolved(&self.image(), self.ty),
            Some(jai_semantic_model::Type::Primitive(
                jai_semantic_model::PrimitiveType::Type
            ))
        ) {
            return Ok(None);
        }
        if let Some(value) = crate::machine::reference::retained_type_value(&self.value)? {
            return Ok(Some(value));
        }
        if let Some(value) = self.memory.with_owner(|owner| {
            crate::machine::reference::retained_type_storage(&self.value, owner)
        })? {
            return Ok(Some(value));
        }
        if let Some(ReferenceInterpretation::Reflection(reference)) =
            match crate::machine::memory::interpreted_reference(&self.value, 0..8)
                .map_err(memory::representation_fault)?
            {
                ReferenceObservation::Complete(reference) => Some(reference),
                _ => None,
            }
            && let Some(semantic) = self.image().semantic
            && reference.source().ty.owner() == semantic.semantic_store_owner()
            && semantic.get_type(reference.source().ty.type_id()).is_some()
        {
            return crate::RetainedTypeValue::select(
                semantic.source_stores(),
                reference.source().ty.type_id(),
                semantic.target(),
            )
            .map(Some)
            .map_err(|error| Fault::new(format!("cannot retain Type: {error:?}")));
        }
        Ok(None)
    }

    /// Retain the exact immutable Code graph carried by this typed result slot.
    /// `None` is a null Code value, not a missing or invalid interpretation.
    /// Numeric bits cannot supply a Code owner or select a newer tree revision.
    /// No descriptor traversal or source execution is performed.
    pub fn code_value(&self) -> Result<Option<crate::PinnedCodeValue>, Fault> {
        if !matches!(
            crate::machine::decode::resolved(&self.image(), self.ty),
            Some(jai_semantic_model::Type::Primitive(
                jai_semantic_model::PrimitiveType::Code
            ))
        ) {
            return Err(Fault::new("returned result is not Code"));
        }
        match crate::machine::memory::interpreted_reference(&self.value, 0..self.value.len())
            .map_err(memory::representation_fault)?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Code(reference))
                if matches!(reference.value(), crate::CodeValue::Code(_)) =>
            {
                Ok(Some(reference.captured().clone()))
            },
            ReferenceObservation::Absent if self.bytes()? == [0; 8] => Ok(None),
            ReferenceObservation::Complete(_)
            | ReferenceObservation::Absent
            | ReferenceObservation::Incomplete
            | ReferenceObservation::Mixed => Err(Fault::new(
                "Code result has no complete original Code interpretation",
            )),
        }
    }

    /// Read the certified procedure occupying one emitted pointer slot. This
    /// does not follow pointers or read references elsewhere in the value.
    pub fn procedure_reference_at(
        &self,
        offset: u64,
    ) -> Result<Option<jai_jir::CertifiedDataReference>, Fault> {
        self.procedure_slot_at(offset)?
            .map(|reference| reference.product().optional_certified_reference())
            .transpose()
            .map(Option::flatten)
    }

    /// The certificate actually emitted for this slot, including its original
    /// source issuer if present. Inspecting a slot never registers a callable.
    pub fn procedure_relocation_certificate_at(
        &self,
        offset: u64,
    ) -> Result<Option<jai_jir::CertifiedDataReference>, Fault> {
        self.procedure_slot_at(offset)?
            .map(|reference| reference.product().relocation_certificate())
            .transpose()
            .map(Option::flatten)
    }

    /// Read the source receipt for one complete procedure slot. Its embedded
    /// certificate is the exact reference of that slot's executable product.
    pub fn procedure_issuance_at(
        &self,
        offset: u64,
    ) -> Result<Option<Arc<jai_jir::CertifiedCallableIssuance>>, Fault> {
        Ok(self
            .procedure_slot_at(offset)?
            .and_then(|reference| reference.product().callable_issuance().cloned()))
    }

    fn procedure_slot_at(
        &self,
        offset: u64,
    ) -> Result<Option<&crate::machine::ExactProcedureRef>, Fault> {
        let Ok(offset) = usize::try_from(offset) else {
            return Ok(None);
        };
        let width = self.image().target.pointer_size() as usize;
        let Some(end) = offset
            .checked_add(width)
            .filter(|end| *end <= self.value.len())
        else {
            return Ok(None);
        };
        match crate::machine::memory::interpreted_reference(&self.value, offset..end)
            .map_err(memory::representation_fault)?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Procedure(reference)) => {
                Ok(Some(reference))
            },
            _ => Ok(None),
        }
    }

    /// Resolve a pointer field in this retained value to its original static
    /// allocation identity, if the field carries storage provenance.
    pub fn static_data_target_at(&self, offset: u64) -> Result<Option<(String, i128)>, Fault> {
        let start =
            usize::try_from(offset).map_err(|_| Fault::new("pointer field offset is too large"))?;
        let end = start
            .checked_add(self.image().target.pointer_size() as usize)
            .filter(|end| *end <= self.value.len())
            .ok_or_else(|| Fault::new("pointer field exceeds retained value extent"))?;
        match crate::machine::memory::interpreted_reference(&self.value, start..end)
            .map_err(memory::representation_fault)?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) => self
                .memory
                .with_owner(|owner| reference.static_data_target(owner)),
            ReferenceObservation::Complete(ReferenceInterpretation::Reflection(reference)) => self
                .memory
                .with_owner(|owner| reference.storage.static_data_target(owner)),
            ReferenceObservation::Complete(_)
            | ReferenceObservation::Absent
            | ReferenceObservation::Incomplete
            | ReferenceObservation::Mixed => Ok(None),
        }
    }

    pub fn requires_original_storage(&self) -> Result<bool, Fault> {
        let snapshot = self
            .value
            .snapshot()
            .map_err(memory::representation_fault)?;
        if !snapshot.references().is_empty()
            || snapshot
                .runs()
                .iter()
                .any(|run| !matches!(run, jai_memory::RepresentationSnapshotRun::Bytes(_)))
        {
            return Ok(true);
        }
        let image = self.image();
        let mut layouts = jai_semantic_model::LayoutStore::new();
        layouts
            .requires_original_storage(image.types, image.aggregates, self.ty, image.target)
            .map_err(Fault::layout)
    }

    pub(in crate::machine) fn global(
        value: Representation<ReferenceInterpretation>,
        owner: &Machine,
        image: std::sync::Arc<dyn crate::machine::ExecutableImage>,
        ty: TypeId,
        machine: u64,
        key: Option<jai_jir::GlobalKey>,
        range: std::ops::Range<u64>,
        storage: StorageReference,
    ) -> Self {
        Self {
            value: Arc::new(value),
            memory: memory::MemoryAccess::new(owner),
            image,
            ty,
            machine,
            source: Arc::new(ProjectionSource::Global {
                key,
                range,
                storage,
                world: Arc::clone(&owner.world),
            }),
        }
    }

    pub fn image(&self) -> Image<'_> {
        self.image.image()
    }

    pub(in crate::machine) fn with_normalized_representation(
        &self,
        value: Representation<ReferenceInterpretation>,
        ty: TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Self, Fault> {
        let original = self.image();
        if original.universe_id() != Some(image.universe_id())
            || !original.target.same_semantics(image.target())
            || image.get_type(ty).is_none()
        {
            return Err(Fault::new(
                "normalized projection requires a selected type in its original semantic universe and target",
            ));
        }
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let layout = layouts
            .layout_of(image.types(), image.aggregates(), ty, image.target())
            .map_err(Fault::layout)?;
        if layouts
            .get(layout)
            .expect("computed normalized layout")
            .size as usize
            != value.len()
        {
            return Err(Fault::new(
                "normalized projection extent differs from its selected type",
            ));
        }
        Ok(Self {
            value: Arc::new(value),
            memory: self.memory.clone(),
            image,
            ty,
            machine: self.machine,
            source: Arc::new(ProjectionSource::Normalized {
                original: Arc::new(self.clone()),
            }),
        })
    }

    /// Select inline storage under the original allocation and stack custody.
    /// Unlike numeric normalization, this retains an addressable subobject.
    pub(in crate::machine) fn projected_place(
        &self,
        range: std::ops::Range<usize>,
        ty: TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Option<Self>, Fault> {
        let Some(storage) = self.storage() else {
            return Ok(None);
        };
        let original = self.image();
        if range.start > range.end
            || range.end > self.value.len()
            || original.universe_id() != Some(image.universe_id())
            || !original.target.same_semantics(image.target())
        {
            return Err(Fault::new(
                "selected subobject has another extent, universe or target",
            ));
        }
        let mut layouts = jai_semantic_model::LayoutStore::new();
        let layout = layouts
            .layout_of(image.types(), image.aggregates(), ty, image.target())
            .map_err(Fault::layout)?;
        if layouts.get(layout).expect("selected subobject layout").size as usize != range.len() {
            return Err(Fault::new(
                "selected subobject differs from its declared layout extent",
            ));
        }
        let value = self
            .value
            .project(range.clone())
            .map_err(memory::representation_fault)?;
        Ok(Some(Self {
            value: Arc::new(value),
            memory: self.memory.clone(),
            image,
            ty,
            machine: self.machine,
            source: Arc::new(ProjectionSource::StoredElement {
                original: Arc::new(self.clone()),
                storage: storage.offset_bytes(range.start as i128)?,
            }),
        }))
    }
    pub fn belongs_to(&self, machine: &Machine) -> bool {
        let world = match self.source.as_ref() {
            ProjectionSource::Returned { returned, .. } => &returned.world,
            ProjectionSource::Global { world, .. } => world,
            ProjectionSource::Produced { owner, .. } => {
                return owner.allocation.belongs_to(machine)
                    && owner
                        .originals
                        .iter()
                        .all(|argument| argument.belongs_to(machine));
            },
            ProjectionSource::Normalized { original, .. }
            | ProjectionSource::StoredElement { original, .. } => {
                return original.belongs_to(machine);
            },
            ProjectionSource::Derived { original, owner } => {
                return original.belongs_to(machine) && owner.belongs_to(machine);
            },
        };
        self.machine == machine.identity && Arc::ptr_eq(world, &machine.world)
    }

    pub fn source_range(&self) -> std::ops::Range<u64> {
        match self.source.as_ref() {
            ProjectionSource::Returned { range, .. } => range.start as u64..range.end as u64,
            ProjectionSource::Global { range, .. } => range.clone(),
            ProjectionSource::Produced { range, .. } => range.clone(),
            ProjectionSource::Normalized { original, .. } => original.source_range(),
            ProjectionSource::StoredElement { storage, .. } => {
                storage.address()..storage.address() + self.value.len() as u64
            },
            ProjectionSource::Derived { original, .. } => original.source_range(),
        }
    }

    fn machine_identity(&self) -> u64 {
        match self.source.as_ref() {
            ProjectionSource::Returned { returned, .. } => returned.machine_identity(),
            ProjectionSource::Global { .. } | ProjectionSource::Produced { .. } => self.machine,
            ProjectionSource::Normalized { original, .. }
            | ProjectionSource::StoredElement { original, .. }
            | ProjectionSource::Derived { original, .. } => original.machine_identity(),
        }
    }
    pub fn ty(&self) -> TypeId {
        self.ty
    }
    pub(in crate::machine) fn memory(&self) -> &memory::MemoryAccess {
        &self.memory
    }
    pub(in crate::machine) fn storage(&self) -> Option<StorageReference> {
        match self.source.as_ref() {
            ProjectionSource::Returned { .. }
            | ProjectionSource::Normalized { .. }
            | ProjectionSource::Derived { .. } => None,
            // A loaded element is a detached snapshot. Its source range is
            // useful provenance, but must never alias the mutable allocation.
            ProjectionSource::StoredElement { .. } => None,
            ProjectionSource::Global { storage, .. } => Some(storage.clone()),
            ProjectionSource::Produced { owner, .. } => Some(owner.allocation.value().reference),
        }
    }
    pub fn global_key(&self) -> Option<jai_jir::GlobalKey> {
        match self.source.as_ref() {
            ProjectionSource::Global { key, .. } => key.clone(),
            _ => None,
        }
    }
    pub fn bytes(&self) -> Result<&[u8], Fault> {
        self.value
            .initialized_bytes(0..self.value.len())
            .map_err(memory::representation_fault)
    }

    pub fn capture_storage(&self) -> Result<RetainedStorageCapture, Fault> {
        let snapshot = self
            .value
            .snapshot()
            .map_err(memory::representation_fault)?;
        Ok(RetainedStorageCapture {
            source: self.clone(),
            snapshot,
        })
    }

    pub fn procedure_dependencies(&self) -> Result<Vec<jai_jir::CertifiedDataReference>, Fault> {
        memory::procedure_dependencies(&self.memory, &self.value)
    }

    pub(in crate::machine) fn representation(&self) -> &Representation<ReferenceInterpretation> {
        &self.value
    }

    pub(in crate::machine) fn with_argument_owner(
        mut self,
        owner: crate::machine::ExecutionArgument,
    ) -> Self {
        self.source = Arc::new(ProjectionSource::Derived {
            original: Arc::new(self.clone()),
            owner: Arc::new(owner),
        });
        self
    }
}

/// A detached storage observation and the original execution/resource custody.
/// This is not a new typed place in the source image.
#[derive(Clone)]
pub struct RetainedStorageCapture<Source = OwnedReadProjection> {
    source: Source,
    snapshot: jai_memory::RepresentationSnapshot<ReferenceInterpretation>,
}

/// One original storage observation selected for a joint freeze.
///
/// Both forms retain their issuing execution custody until the complete shared
/// allocation graph has been frozen.
pub enum RetainedStorageRoot {
    /// An original typed projection issued by the execution owner.
    Projection(RetainedStorageCapture),
    /// A normalized or overlaid argument retaining its original custody.
    Argument(RetainedStorageCapture<crate::machine::ExecutionArgument>),
}

impl From<RetainedStorageCapture> for RetainedStorageRoot {
    fn from(value: RetainedStorageCapture) -> Self {
        Self::Projection(value)
    }
}

impl From<RetainedStorageCapture<crate::machine::ExecutionArgument>> for RetainedStorageRoot {
    fn from(value: RetainedStorageCapture<crate::machine::ExecutionArgument>) -> Self {
        Self::Argument(value)
    }
}

impl RetainedStorageRoot {
    fn snapshot(&self) -> &jai_memory::RepresentationSnapshot<ReferenceInterpretation> {
        match self {
            Self::Projection(root) => &root.snapshot,
            Self::Argument(root) => &root.snapshot,
        }
    }

    fn memory(&self) -> Option<crate::machine::memory::MemoryAccess> {
        match self {
            Self::Projection(root) => Some(root.source.memory.clone()),
            Self::Argument(root) => root.source.memory(),
        }
    }

    fn into_snapshot(self) -> jai_memory::RepresentationSnapshot<ReferenceInterpretation> {
        match self {
            Self::Projection(root) => root.snapshot,
            Self::Argument(root) => root.snapshot,
        }
    }
}

/// Immutable reachable allocation storage selected from one retained value.
///
/// It owns detached lanes and their original reference capabilities, and does
/// not retain a route back to mutable machine memory.
#[derive(Clone)]
pub struct FrozenRetainedStorage {
    root: jai_memory::RepresentationSnapshot<ReferenceInterpretation>,
    /// Original snapshot groups in canonical first-use order.
    root_groups: Box<[usize]>,
    allocations: Arc<crate::machine::memory::FrozenAllocationSnapshot>,
}

/// Stable within one prepared capture, independent of final image placement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NativeCallableSite {
    Root(usize),
    Backing(usize),
    /// Original retained allocation, independent of discovery-image placement.
    RetainedAllocation(jai_semantic_model::AllocationIdentity),
    /// Actual allocation in the selected Compiler cut, including private backing.
    Compiler(jai_semantic_model::AllocationIdentity),
}

/// Incremental observation of roots in one selected storage domain.
///
/// Captured allocations and root lanes stay fixed while new roots are added.
/// Roots retain their original owning custody while unresolved cross-domain
/// references await another root. No memory lock is held between additions.
/// The preparation is transferable data custody. Its operations expose allocation
/// observations, never an activation or authority to execute further work.
#[derive(Default)]
pub struct PreparedRetainedStorageFreeze {
    graph: crate::machine::memory::FrozenAllocationGraph,
    roots: Vec<Arc<RetainedStorageRoot>>,
    custodies: Vec<RetainedStorageCustody>,
    pending: std::collections::VecDeque<StorageReference>,
    native_cursor: Option<(usize, usize)>,
    native_metadata: Vec<crate::TypeInfoHandle>,
}

/// Owning custody of an actual selected root, without admitting its value lanes.
#[derive(Clone)]
pub struct RetainedStorageCustody(Arc<RetainedStorageRoot>);

const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<PreparedRetainedStorageFreeze>();
    shared::<RetainedStorageRoot>();
    shared::<RetainedStorageCustody>();
};

/// A root and its detached allocation observations within one freeze.
pub struct RetainedStorageView<'a> {
    root: &'a jai_memory::RepresentationSnapshot<ReferenceInterpretation>,
    allocations: &'a crate::machine::memory::FrozenAllocationSnapshot,
}

impl<'a> RetainedStorageView<'a> {
    /// Root lanes as originally observed.
    pub fn root(&self) -> &jai_memory::RepresentationSnapshot<ReferenceInterpretation> {
        self.root
    }

    /// Meaning of an opaque descriptor allocation retained by this capture.
    /// This does not read its bytes or turn an interior/raw alias into a Type.
    pub fn nominal_type_root(
        &self,
        reference: &StorageReference,
    ) -> Option<&crate::RetainedTypeValue> {
        self.allocations.nominal_type_root(reference)
    }

    /// Read a reachable allocation from this same frozen observation.
    pub fn allocation(
        &self,
        reference: &StorageReference,
    ) -> Result<Option<FrozenAllocationCapture>, Fault> {
        self.allocations.allocation_snapshot(reference)
    }
}

impl PreparedRetainedStorageFreeze {
    /// Prepare a native output observation. Static storage is an external edge:
    /// its runtime definition, not the current working bytes, owns its contents.
    pub fn for_native_output() -> Self {
        Self {
            graph: crate::machine::memory::FrozenAllocationGraph::for_native_output(),
            ..Default::default()
        }
    }

    /// Transfer named storage edges discovered since the preceding native batch.
    pub fn take_native_static_edges(&mut self) -> Vec<String> {
        self.graph.take_native_static_edges()
    }

    /// Include the selected Program read as an immutable argument root. Keep
    /// any original projection custody for its referenced allocations; do not
    /// turn a projection into an addressable copy of its source allocation.
    pub fn include_program_value(
        &mut self,
        value: ProgramValueRead,
        universe: jai_semantic_model::SemanticUniverseId,
        ty: TypeId,
        target: &jai_semantic_model::TargetSpec,
    ) -> Result<usize, Fault> {
        let image = value.image();
        if value.ty() != ty
            || image.universe_id() != Some(universe)
            || !image.target.same_semantics(target)
            || !image.certifies_type(ty)
        {
            return Err(Fault::new(
                "native original value has another semantic type or image",
            ));
        }
        let argument = match value.0 {
            ProgramValueReadSource::Projection(projection) => {
                crate::machine::ExecutionArgument::returned(MachineValue::from_projection(
                    projection,
                ))
            },
            ProgramValueReadSource::ReferenceFree { value, .. } => value,
        };
        let root = argument.capture_storage()?.into();
        Ok(self.include_roots(vec![root])?.start)
    }

    /// Number of backing ordinals in this capture, including opaque Type roots.
    /// A caller can attribute newly appended backings to the root admission
    /// that made them available without interpreting any references yet.
    pub fn native_backing_count(&self) -> usize {
        self.graph.native_backing_count()
    }

    /// Observe only new canonical roots and backings, without reading live allocation bytes.
    /// Foreign-origin lanes require the separate typed emission route; its late
    /// interpretation cannot be used as a native closure input here.
    pub fn take_native_callable_occurrences(
        &mut self,
    ) -> Result<Vec<(NativeCallableSite, crate::machine::NativeCallableOccurrence)>, Fault> {
        let (roots, backings) = self.native_cursor.unwrap_or_default();
        let mut found = Vec::new();
        let mut metadata = Vec::new();
        for index in roots..self.roots.len() {
            let value = self.image_argument(index).ok_or_else(|| {
                Fault::new("native callable discovery requires an admitted argument root")
            })?;
            found.extend(
                self.graph
                    .prepared_native_callables(value.representation(), &mut metadata)?
                    .into_iter()
                    .map(|occurrence| (NativeCallableSite::Root(index), occurrence)),
            );
        }
        for index in backings..self.graph.native_backing_count() {
            if let Some(value) = self.graph.native_backing(index) {
                found.extend(
                    self.graph
                        .prepared_native_callables(value, &mut metadata)?
                        .into_iter()
                        .map(|occurrence| (NativeCallableSite::Backing(index), occurrence)),
                );
            }
        }
        self.native_metadata.extend(metadata);
        self.native_cursor = Some((self.roots.len(), self.graph.native_backing_count()));
        Ok(found)
    }

    /// Metadata handles observed alongside the prepared callable lanes.
    pub fn native_metadata(&self) -> &[crate::TypeInfoHandle] {
        &self.native_metadata
    }

    pub(crate) fn native_discovery_current(&self) -> bool {
        self.native_cursor == Some((self.roots.len(), self.graph.native_backing_count()))
    }

    pub(crate) fn image_graph(&self) -> &crate::machine::FrozenAllocationGraph {
        &self.graph
    }

    pub(crate) fn image_argument(
        &self,
        index: usize,
    ) -> Option<&crate::machine::ExecutionArgument> {
        match self.roots.get(index)?.as_ref() {
            RetainedStorageRoot::Argument(root) => Some(&root.source),
            RetainedStorageRoot::Projection(_) => None,
        }
    }

    pub(crate) fn image_root_count(&self) -> usize {
        self.roots.len()
    }

    /// Resume only unresolved allocations using the already retained owners.
    ///
    /// Completed roots and allocation snapshots are never reread. The original
    /// faulting edge remains pending on refusal, and no memory loan is retained.
    pub fn resume(&mut self) -> Result<(), Fault> {
        self.graph.resume_retained(&mut self.pending)
    }

    /// Supply an original memory owner without adding its historical value lanes.
    ///
    /// This closes cross-observation references while keeping the two observations
    /// distinct. No allocation already selected by this preparation is reread.
    pub fn supply_root_custody(&mut self, root: RetainedStorageCustody) -> Result<(), Fault> {
        if let Some(memory) = root.0.memory() {
            self.graph.register_retained_owner(memory);
        }
        self.custodies.push(root);
        self.graph.resume_retained(&mut self.pending)
    }

    /// Share a genuine root's owner with another selected observation.
    pub fn root_custody(&self, index: usize) -> Option<RetainedStorageCustody> {
        self.roots
            .get(index)
            .map(|root| RetainedStorageCustody(Arc::clone(root)))
    }

    /// Include original roots and retain their indices in insertion order.
    ///
    /// # Errors
    ///
    /// Returns the original fault when an available allocation cannot be read.
    /// Added roots and completed observations remain retained on failure.
    /// Concurrent mutation requires the caller's synchronization.
    pub fn include_roots(
        &mut self,
        roots: Vec<RetainedStorageRoot>,
    ) -> Result<std::ops::Range<usize>, Fault> {
        let start = self.roots.len();
        self.roots.extend(roots.into_iter().map(Arc::new));
        let added = &self.roots[start..];
        let memories = added.iter().map(|root| root.memory()).collect::<Vec<_>>();
        self.graph.include_retained(
            &mut self.pending,
            added
                .iter()
                .zip(&memories)
                .map(|(root, memory)| (memory.as_ref(), root.snapshot())),
        )?;
        Ok(start..self.roots.len())
    }

    /// Whether all selected storage references have an observed allocation.
    pub fn is_closed(&self) -> bool {
        self.pending.is_empty()
    }

    /// Observe one root and allocations captured so far by this preparation.
    /// A missing allocation may be an unresolved edge until the graph closes.
    pub fn root(&self, index: usize) -> Option<RetainedStorageView<'_>> {
        Some(RetainedStorageView {
            root: self.roots.get(index)?.snapshot(),
            allocations: self.graph.snapshot(),
        })
    }

    /// Detach all roots when closed, or return the unchanged preparation.
    pub fn finish(self) -> Result<Vec<FrozenRetainedStorage>, Box<Self>> {
        if !self.is_closed() || self.graph.is_native_output() {
            return Err(Box::new(self));
        }
        let graph = Arc::new(self.graph.detach());
        Ok(self
            .roots
            .into_iter()
            .map(|root| {
                let snapshot = match Arc::try_unwrap(root) {
                    Ok(root) => root.into_snapshot(),
                    Err(root) => root.snapshot().clone(),
                };
                FrozenRetainedStorage::from_snapshot(snapshot, Arc::clone(&graph))
            })
            .collect())
    }
}

impl std::fmt::Debug for FrozenRetainedStorage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FrozenRetainedStorage")
            .finish_non_exhaustive()
    }
}

/// One frozen allocation's alignment and original reference-bearing lanes.
pub struct FrozenAllocationCapture {
    pub(in crate::machine) alignment: u64,
    pub(in crate::machine) snapshot: jai_memory::RepresentationSnapshot<ReferenceInterpretation>,
    pub(in crate::machine) global_origin: Option<jai_jir::GlobalKey>,
}

impl FrozenRetainedStorage {
    /// Inspect an opaque descriptor boundary without traversing its contents.
    /// Original reference interpretations and pointer identity remain unchanged.
    pub fn nominal_type_root(
        &self,
        reference: &StorageReference,
    ) -> Option<&crate::RetainedTypeValue> {
        self.allocations.nominal_type_root(reference)
    }

    fn from_snapshot(
        snapshot: jai_memory::RepresentationSnapshot<ReferenceInterpretation>,
        allocations: Arc<crate::machine::memory::FrozenAllocationSnapshot>,
    ) -> Self {
        let mut seen = vec![false; snapshot.references().len()];
        let mut groups = Vec::new();
        for run in snapshot.runs() {
            if let jai_memory::RepresentationSnapshotRun::Reference { group, .. } = run
                && !seen[*group]
            {
                seen[*group] = true;
                groups.push(*group);
            }
        }
        Self {
            root: snapshot,
            root_groups: groups.into_boxed_slice(),
            allocations,
        }
    }

    /// Borrow the original root and its detached allocation observation.
    pub fn view(&self) -> RetainedStorageView<'_> {
        RetainedStorageView {
            root: &self.root,
            allocations: &self.allocations,
        }
    }

    /// Freeze one explicit selected root set in a shared allocation graph.
    ///
    /// Aliases across roots retain one captured backing. The caller must
    /// synchronize concurrent native writes during the observation.
    ///
    /// # Errors
    ///
    /// Returns the original memory fault if a reachable allocation cannot be
    /// captured from its issuing world.
    pub fn freeze_joint(roots: Vec<RetainedStorageCapture>) -> Result<Vec<Self>, Fault> {
        Self::freeze_selected_joint(roots.into_iter().map(Into::into).collect())
    }

    /// Freeze projection and normalized argument roots in one allocation graph.
    ///
    /// Root order is preserved. Scalar arguments need no memory owner; a
    /// storage reference without its original owner is refused.
    ///
    /// # Errors
    ///
    /// Returns the original memory fault if any selected allocation cannot be
    /// observed. Concurrent native mutation requires caller synchronization.
    pub fn freeze_selected_joint(roots: Vec<RetainedStorageRoot>) -> Result<Vec<Self>, Fault> {
        let mut preparation = PreparedRetainedStorageFreeze::default();
        preparation.include_roots(roots)?;
        preparation
            .finish()
            .map_err(|_| Fault::new("retained allocation memory has expired"))
    }

    /// The original selected result lanes, captured before traversing allocations.
    pub fn root(&self) -> &jai_memory::RepresentationSnapshot<ReferenceInterpretation> {
        &self.root
    }

    /// Resolve the original reference selected by this root's canonical group.
    pub fn root_reference(
        &self,
        group: usize,
        key: &jai_semantic_model::ReferenceValueKey,
    ) -> Option<&ReferenceInterpretation> {
        let original = *self.root_groups.get(group)?;
        let reference = &self.root.references().get(original)?.interpretation;
        (reference.value_key().as_ref() == Some(key)).then_some(reference)
    }

    /// Select the exact reachable allocation carried by an issued reference.
    ///
    /// Returns `None` for an allocation outside this selected graph.
    ///
    /// # Errors
    ///
    /// Returns a representation fault if its frozen lanes cannot be observed.
    pub fn allocation(
        &self,
        reference: &StorageReference,
    ) -> Result<Option<FrozenAllocationCapture>, Fault> {
        self.allocations.allocation_snapshot(reference)
    }
}

impl FrozenAllocationCapture {
    /// Actual original global placement, unaffected by later alias keys or writes.
    /// This names the allocation, not the producer of its later contents.
    pub fn global_origin(&self) -> Option<&jai_jir::GlobalKey> {
        self.global_origin.as_ref()
    }

    pub fn alignment(&self) -> u64 {
        self.alignment
    }

    pub fn snapshot(&self) -> &jai_memory::RepresentationSnapshot<ReferenceInterpretation> {
        &self.snapshot
    }

    /// Project frozen reference objects without reading mutable backing again.
    pub fn try_storage_key<K: Clone, E>(
        &self,
        reference_key: impl FnMut(&ReferenceInterpretation) -> Result<K, E>,
    ) -> Result<jai_semantic_model::StorageValueKey<K>, StorageCaptureKeyError<E>> {
        storage_key(&self.snapshot, reference_key)
    }
}

#[derive(Debug)]
pub enum StorageCaptureKeyError<E> {
    Reference(E),
    Representation(jai_memory::RepresentationError),
    Storage(jai_semantic_model::StorageValueKeyError),
}

impl<Source> RetainedStorageCapture<Source> {
    pub fn source(&self) -> &Source {
        &self.source
    }

    pub fn snapshot(&self) -> &jai_memory::RepresentationSnapshot<ReferenceInterpretation> {
        &self.snapshot
    }

    /// Metadata keys come from the original frozen semantic owners. Refusal
    /// leaves this capture and its original raw return available for retry.
    pub fn try_storage_key<K: Clone, E>(
        &self,
        reference_key: impl FnMut(&ReferenceInterpretation) -> Result<K, E>,
    ) -> Result<jai_semantic_model::StorageValueKey<K>, StorageCaptureKeyError<E>> {
        storage_key(&self.snapshot, reference_key)
    }
}

impl RetainedStorageCapture {
    /// Freeze the allocation graph reachable from this retained observation.
    ///
    /// The graph retains original reference objects and initializedness.
    /// Concurrent native mutation requires the program's synchronization.
    ///
    /// # Errors
    ///
    /// Returns the original memory fault if reachable storage cannot be captured.
    pub fn freeze_allocations(&self) -> Result<FrozenRetainedStorage, Fault> {
        Ok(FrozenRetainedStorage::freeze_joint(vec![self.clone()])?
            .pop()
            .expect("one retained root produces one frozen root"))
    }
}

impl crate::machine::ExecutionArgument {
    /// Observe the current converted storage while retaining its actual owner.
    /// No target type image or new addressable place is required for this read.
    pub fn capture_storage(
        &self,
    ) -> Result<RetainedStorageCapture<crate::machine::ExecutionArgument>, Fault> {
        let snapshot = self
            .representation()
            .snapshot()
            .map_err(memory::representation_fault)?;
        Ok(RetainedStorageCapture {
            source: self.clone(),
            snapshot,
        })
    }
}

pub fn storage_key<R, K: Clone, E>(
    snapshot: &jai_memory::RepresentationSnapshot<R>,
    mut reference_key: impl FnMut(&R) -> Result<K, E>,
) -> Result<jai_semantic_model::StorageValueKey<K>, StorageCaptureKeyError<E>> {
    use jai_memory::RepresentationSnapshotRun as Run;
    use jai_semantic_model::{StorageKeyReference, StorageKeyRun, StorageValueKey};

    let references = snapshot
        .references()
        .iter()
        .map(|reference| {
            Ok(StorageKeyReference {
                interpretation: reference_key(&reference.interpretation)
                    .map_err(StorageCaptureKeyError::Reference)?,
                width: reference.width,
            })
        })
        .collect::<Result<Vec<_>, StorageCaptureKeyError<E>>>()?;
    let runs = snapshot.runs().iter().map(|run| match run {
        Run::Bytes(bytes) => StorageKeyRun::Bytes(bytes.to_vec()),
        Run::Uninitialized(length) => StorageKeyRun::Uninitialized(*length),
        Run::Reference {
            group,
            source,
            length,
            bytes,
        } => StorageKeyRun::Reference {
            group: *group,
            source: *source,
            length: *length,
            initialized: bytes.is_some(),
        },
    });
    StorageValueKey::new(runs, &references).map_err(StorageCaptureKeyError::Storage)
}

impl std::fmt::Debug for OwnedReadProjection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OwnedReadProjection")
            .field("ty", &self.ty)
            .field("machine", &self.machine)
            .field("extent", &self.value.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct MachineValue {
    projection: OwnedReadProjection,
    file: Option<Arc<crate::machine::produced_global::PlacedFileInput>>,
}

impl MachineValue {
    pub(in crate::machine) fn argument_value(
        &self,
    ) -> (
        Arc<Representation<ReferenceInterpretation>>,
        Vec<memory::ReturnedStackIdentity>,
    ) {
        let mut source = self.projection.source.as_ref();
        let mut stacks = Vec::new();
        loop {
            match source {
                ProjectionSource::Returned { returned, .. } => {
                    stacks.push(returned.image.stack);
                    break;
                },
                ProjectionSource::Global { .. } => break,
                ProjectionSource::Produced { owner, .. } => {
                    stacks.extend(
                        owner
                            .originals
                            .iter()
                            .flat_map(crate::machine::ExecutionArgument::returned_stacks),
                    );
                    break;
                },
                ProjectionSource::Normalized { original, .. }
                | ProjectionSource::StoredElement { original, .. } => {
                    source = original.source.as_ref()
                },
                ProjectionSource::Derived { original, owner } => {
                    stacks.extend(owner.returned_stacks());
                    source = original.source.as_ref();
                },
            }
        }
        (Arc::clone(&self.projection.value), stacks)
    }

    pub fn new(returned: Arc<RawReturn>, index: usize) -> Result<Self, Fault> {
        Ok(Self {
            projection: returned.projection(index)?,
            file: None,
        })
    }
    pub fn from_projection(projection: OwnedReadProjection) -> Self {
        Self {
            projection,
            file: None,
        }
    }
    /// Transfer the actual placed initializer, including callable dependencies of
    /// its backing. An independent reader cannot recreate these from a ConstId.
    pub fn from_file_initializer(projection: OwnedReadProjection) -> Result<Self, Fault> {
        let file = crate::machine::produced_global::PlacedFileInput::new(&projection)?;
        Ok(Self {
            projection,
            file: Some(Arc::new(file)),
        })
    }

    /// The exact callable certificate in private backing reached by this file publication.
    /// An allocation identity by itself grants no access to another file's backing.
    pub fn file_backing_callable(
        &self,
        allocation: jai_semantic_model::AllocationIdentity,
        offset: usize,
    ) -> Option<&jai_jir::CertifiedDataReference> {
        self.file
            .as_ref()?
            .dependencies
            .backing_callables
            .get(&(allocation, offset))
    }

    pub(in crate::machine) fn placed_file(
        &self,
    ) -> Option<&Arc<crate::machine::produced_global::PlacedFileInput>> {
        self.file.as_ref()
    }
    pub(in crate::machine) fn authorize_file_read(
        &self,
        machine: &crate::machine::Machine,
        reader: &dyn crate::machine::ExecutionInputs,
        ty: TypeId,
        key: &jai_jir::GlobalKey,
    ) -> Result<(), Fault> {
        if self.machine_identity() != machine.identity {
            return Err(Fault::new(
                "global initial value belongs to another execution machine",
            ));
        }
        if let Some(file) = &self.file {
            file.authorize(machine, reader, ty, key)?;
        }
        Ok(())
    }
    pub fn bytes(&self) -> Result<&[u8], Fault> {
        self.projection.bytes()
    }
    pub(crate) fn byte_len(&self) -> usize {
        self.projection.value.len()
    }

    /// Whether both values retain the same issued projection, not merely
    /// equal bytes from the same machine.
    pub fn retains_same_projection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.projection.source, &other.projection.source)
            && Arc::ptr_eq(&self.projection.value, &other.projection.value)
            && Arc::ptr_eq(&self.projection.image, &other.projection.image)
            && self.projection.ty == other.projection.ty
            && self.projection.machine == other.projection.machine
    }

    pub fn projection(&self) -> &OwnedReadProjection {
        &self.projection
    }
    pub fn machine_identity(&self) -> u64 {
        self.projection.machine_identity()
    }
    pub fn capture_storage(&self) -> Result<RetainedStorageCapture, Fault> {
        self.projection.capture_storage()
    }
    pub(in crate::machine) fn typing(
        &self,
    ) -> Option<(
        jai_semantic_model::SemanticUniverseId,
        jai_semantic_model::TypeId,
    )> {
        let image = self.projection.image();
        image
            .universe_id()
            .filter(|_| image.certifies_type(self.projection.ty))
            .map(|universe| (universe, self.projection.ty))
    }
    pub(in crate::machine) fn representation(&self) -> &Representation<ReferenceInterpretation> {
        &self.projection.value
    }
}
impl PartialEq for MachineValue {
    fn eq(&self, other: &Self) -> bool {
        self.machine_identity() == other.machine_identity()
            && match (self.bytes(), other.bytes()) {
                (Ok(left), Ok(right)) => left == right,
                _ => Arc::ptr_eq(&self.projection.value, &other.projection.value),
            }
    }
}
impl Eq for MachineValue {}
impl std::fmt::Debug for RawReturn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RawReturn")
            .field("result_count", &self.image.values.len())
            .finish_non_exhaustive()
    }
}
impl Drop for RawReturn {
    fn drop(&mut self) {
        self.memory.release_returned_stack(self.image.stack);
    }
}
