//! Placement of already-produced values in the build's original memory world.
//!
//! This operation has no executable entry or source evaluator. Its private
//! cache retains completed subobjects across a missing layout/metadata input,
//! and the resulting read keeps the original owners of copied reference lanes.

use std::collections::BTreeSet;
use std::sync::Arc;

use jai_memory::Representation;
use jai_semantic_model::{ConstantValue, Type};

use super::*;
use crate::{AggregateKey, Value};

const _: fn() = || {
    fn immutable<T: Send + Sync>() {}
    immutable::<OwnedReadProjection>();
    immutable::<ProducedValuePlacement>();
};

/// An original value awaiting memory placement, never a procedure to execute.
pub enum ProducedValueInput {
    Value(Value),
    Argument(ExecutionArgument),
    /// A concrete denotation selected at this source occurrence. Copies use
    /// Argument instead, and cannot reissue an existing leaf from a memory read.
    CheckedType {
        source: jai_semantic_model::TypeInfoSource,
        leaf: crate::CheckedTypeLeaf,
    },
    /// Bytes from an already checked CString literal conversion. Placement uses
    /// the existing literal memory owner and appends its required terminator.
    CString(Vec<u8>),
    /// Ordered checked writes over the already-selected initialization baseline.
    /// Placement never infers declaration defaults or evaluates their source.
    Fields {
        baseline: ProducedValueBaseline,
        fields: Vec<ProducedValueField>,
    },
}

/// Initial storage selected by the checked constructor recipe.
pub enum ProducedValueBaseline {
    /// The semantic operation explicitly selects zero initialization.
    Zero,
    /// Only the supplied fields establish initializedness.
    Uninitialized,
    /// A produced default object; shallow copying keeps its original referents.
    Original(ExecutionArgument),
}

/// One checked inline write into the selected constructor layout.
pub struct ProducedValueField {
    /// Byte offset in the destination root.
    pub offset: u64,
    /// Selected value type; its layout must match the original argument extent.
    pub ty: TypeId,
    /// Original already-produced storage and interpretation.
    pub value: ExecutionArgument,
}

impl ProducedValueInput {
    /// Direct semantic inputs of this already-produced tree. Qualification
    /// follows these roots, not the unrelated facts of its creating checker.
    /// Existing argument leaves retain their own metadata and memory custody.
    pub fn semantic_roots(&self, root: TypeId) -> jai_jir::FrozenSemanticRoots {
        let mut types = BTreeSet::from([root]);
        let mut layouts = BTreeSet::from([root]);
        let mut type_infos = BTreeSet::new();
        let mut type_reservations = BTreeSet::new();
        let mut codes = BTreeSet::new();
        let mut published = Vec::new();
        let mut pending = match self {
            Self::Value(value) => vec![value],
            Self::Argument(_) | Self::CString(_) => Vec::new(),
            Self::CheckedType { source, .. } => {
                type_reservations.insert(source.ty.type_id());
                Vec::new()
            },
            Self::Fields { fields, .. } => {
                for field in fields {
                    types.insert(field.ty);
                    layouts.insert(field.ty);
                }
                Vec::new()
            },
        };
        while let Some(value) = pending.pop() {
            match value {
                Value::Machine { ty, .. }
                | Value::ArrayDescriptor { ty, .. }
                | Value::Aggregate(crate::AggregateValue { ty, .. }) => {
                    types.insert(*ty);
                    layouts.insert(*ty);
                },
                Value::Type(ty) => {
                    type_reservations.insert(*ty);
                },
                Value::Any {
                    witness, type_info, ..
                } => {
                    types.insert(*witness);
                    layouts.insert(*witness);
                    if let Some(owner) = type_info.owner_id() {
                        type_infos.insert((owner, type_info.id()));
                    } else if let Some(graph) = crate::lookup_type_info_image_graph(type_info.id())
                    {
                        published.push(graph);
                    }
                },
                Value::TypeInfo(value) => {
                    if let Some(owner) = value.owner_id() {
                        type_infos.insert((owner, value.id()));
                    } else if let Some(graph) = crate::lookup_type_info_image_graph(value.id()) {
                        published.push(graph);
                    }
                },
                Value::Code(code) => {
                    codes.insert((code.owner, code.handle.version));
                },
                Value::CodeNode(node) => {
                    codes.insert((node.owner, node.handle.version));
                },
                Value::FunctionRef {
                    signature: Some(ty),
                    ..
                } => {
                    types.insert(*ty);
                },
                _ => {},
            }
            pending.extend(value.children().map(crate::ValueChild::value));
        }
        jai_jir::FrozenSemanticRoots::new(types, [], type_infos, codes)
            .with_layout_types(layouts)
            .with_type_reservations(type_reservations)
            .with_published_type_info_graphs(published)
    }
}

/// A real prerequisite of placing an already-produced value.
#[derive(Debug)]
pub enum ProducedValueError {
    /// The original build memory owner is currently borrowed by its execution.
    Busy,
    Storage(Fault),
    Callable(Box<jai_semantic_model::ExecutableCallableIdentity>),
    Reflection(crate::TypeInfoHandle),
    /// The pinned graph is retained by placement; its ordinary node-view
    /// materialization must be supplied by the existing Code memory owner.
    CodeNode(crate::OwnedCodeNode),
}

impl From<Fault> for ProducedValueError {
    fn from(value: Fault) -> Self {
        Self::Storage(value)
    }
}

/// One retained placement attempt. Repeated advances share its completed root;
/// refusals retain all completed children rather than constructing them again.
///
/// The caller must retain this operation across prerequisite waits. A new
/// operation denotes a new construction, even when its bytes happen to match.
pub struct ProducedValuePlacement {
    image: Arc<jai_jir::FrozenSemanticImage>,
    ty: TypeId,
    input: ProducedValueInput,
    progress: ProducedProgress,
}

enum ProducedProgress {
    Preparing {
        world: Option<Arc<MachineWorld>>,
        values: BTreeMap<Vec<ProducedPathStep>, Arc<Representation<ReferenceInterpretation>>>,
        originals: Vec<ExecutionArgument>,
    },
    Complete(OwnedReadProjection),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ProducedPathStep {
    Child(usize),
    DataPointer,
    Baseline,
}

type SelectedReflectionEncoder<'a> = dyn FnMut(
        &jai_jir::FrozenSemanticImage,
        &crate::TypeInfoHandle,
    ) -> Result<super::TypeInfoImage, Fault>
    + 'a;

impl ProducedValuePlacement {
    /// The same immutable qualification retained by placement and its root.
    pub fn image(&self) -> &Arc<jai_jir::FrozenSemanticImage> {
        &self.image
    }

    /// Qualify this root using genuine data demand. The image may have no
    /// executable bodies; it grants no callable authority by itself.
    pub fn new(
        image: Arc<jai_jir::FrozenSemanticImage>,
        ty: TypeId,
        input: ProducedValueInput,
    ) -> Result<Self, Fault> {
        if !Image::from_frozen(&image).certifies_type(ty) {
            return Err(Fault::new(
                "produced root is outside its admitted semantic inputs",
            ));
        }
        Ok(Self {
            image,
            ty,
            input,
            progress: ProducedProgress::Preparing {
                world: None,
                values: BTreeMap::new(),
                originals: Vec::new(),
            },
        })
    }

    /// Place in the original build world, retaining completed children on error.
    /// Layout and metadata errors precede any retry of that child's construction.
    pub fn advance(
        &mut self,
        machine: &mut Machine,
    ) -> Result<OwnedReadProjection, ProducedValueError> {
        self.advance_with_original_backing(machine, None)
    }

    /// Place with the original occurrence’s reserved referent, when the
    /// encoding has one. The local reservation never enters the frozen plan.
    pub fn advance_with_original_backing(
        &mut self,
        machine: &mut Machine,
        backing: Option<&OriginalBacking>,
    ) -> Result<OwnedReadProjection, ProducedValueError> {
        self.advance_placement(machine, backing, None)
    }

    /// Place the exact selected descriptor through the frozen image's issuer.
    /// The encoder is invoked only for a cold, authenticated root; it supplies
    /// data, not a Program or the authority to resolve callable relocations.
    pub fn advance_with_selected_reflection(
        &mut self,
        machine: &mut Machine,
        backing: Option<&OriginalBacking>,
        mut encode: impl FnMut(
            &jai_jir::FrozenSemanticImage,
            &crate::TypeInfoHandle,
        ) -> Result<super::TypeInfoImage, Fault>,
    ) -> Result<OwnedReadProjection, ProducedValueError> {
        self.advance_placement(machine, backing, Some(&mut encode))
    }

    fn advance_placement(
        &mut self,
        machine: &mut Machine,
        backing: Option<&OriginalBacking>,
        selected_reflection: Option<&mut SelectedReflectionEncoder<'_>>,
    ) -> Result<OwnedReadProjection, ProducedValueError> {
        if backing.is_some() && !matches!(self.input, ProducedValueInput::Value(Value::String(_))) {
            return Err(Fault::new("original backing has no matching placement recipe").into());
        }
        match &mut self.progress {
            ProducedProgress::Complete(value) => {
                if !value.belongs_to(machine) {
                    return Err(Fault::new("produced value belongs to another memory world").into());
                }
                Ok(value.clone())
            },
            ProducedProgress::Preparing {
                world,
                values,
                originals,
            } => {
                if world
                    .as_ref()
                    .is_some_and(|world| !Arc::ptr_eq(world, &machine.world))
                {
                    return Err(Fault::new("produced placement changed its memory world").into());
                }
                *world = Some(Arc::clone(&machine.world));
                let image = Image::from_frozen(&self.image);
                if let ProducedValueInput::Argument(value) = &self.input
                    && let Some(original) = value.original_projection()
                    && original.storage().is_some()
                {
                    // Observation of existing storage is not a copy
                    // construction. In particular, an array-to-view conversion
                    // must borrow this allocation rather than a fresh referent.
                    copy_argument(machine, &image, self.ty, value, originals)?;
                    let original = original.clone();
                    self.progress = ProducedProgress::Complete(original.clone());
                    return Ok(original);
                }
                let representation = match &self.input {
                    ProducedValueInput::Argument(value) => {
                        copy_argument(machine, &image, self.ty, value, originals)?
                    },
                    ProducedValueInput::Value(Value::TypeInfo(handle))
                        if let Some(encode) = selected_reflection =>
                    {
                        if !matches!(
                            super::decode::resolved(&image, self.ty),
                            Some(Type::Pointer { .. })
                        ) || machine.layout_extent(&image, self.ty)?.0 != 8
                        {
                            return Err(
                                Fault::new("selected Type_Info requires pointer storage").into()
                            );
                        }
                        let placed =
                            machine.place_selected_record(&image, handle, None, |handle| {
                                encode(&self.image, handle)
                            })?;
                        let ReferenceInterpretation::Reflection(mut reference) =
                            placed.interpretation(super::ReflectionReferenceKind::TypeInfo)
                        else {
                            return Err(Fault::new(
                                "selected descriptor lost its placed reference",
                            )
                            .into());
                        };
                        Arc::make_mut(&mut reference).selected_image =
                            Some(Arc::clone(&self.image));
                        Arc::new(Representation::from_reference(
                            placed.address().to_le_bytes(),
                            ReferenceInterpretation::Reflection(reference),
                        ))
                    },
                    ProducedValueInput::Value(value) => encode(
                        machine,
                        &image,
                        self.ty,
                        (value, backing),
                        &mut Vec::new(),
                        values,
                        originals,
                    )?,
                    ProducedValueInput::CheckedType { source, leaf } => {
                        if !matches!(
                            super::decode::resolved(&image, self.ty),
                            Some(Type::Primitive(jai_semantic_model::PrimitiveType::Type))
                        ) {
                            return Err(
                                Fault::new("checked Type placement requires a Type slot").into()
                            );
                        }
                        Arc::new(machine.reserve_type_value(
                            &image,
                            source.ty.type_id(),
                            Some((*source, *leaf)),
                        )?)
                    },
                    ProducedValueInput::CString(text) => {
                        if !matches!(super::decode::resolved(&image, self.ty),
                            Some(Type::Pointer { pointee, .. })
                                if matches!(super::decode::resolved(&image, *pointee),
                                    Some(Type::Primitive(jai_semantic_model::PrimitiveType::U8))))
                        {
                            return Err(Fault::new(
                                "checked CString placement requires its selected *u8 type",
                            )
                            .into());
                        }
                        if let Some(value) = values.get(&Vec::new()) {
                            Arc::clone(value)
                        } else {
                            let value = machine.memory.intern_c_string(text)?.into_representation();
                            values.insert(Vec::new(), Arc::clone(&value));
                            value
                        }
                    },
                    ProducedValueInput::Fields { baseline, fields } => {
                        if let Some(value) = values.get(&Vec::new()) {
                            Arc::clone(value)
                        } else {
                            let (size, _) = machine.layout_extent(&image, self.ty)?;
                            let size = usize::try_from(size).map_err(|_| {
                                Fault::new("produced constructor exceeds host extent")
                            })?;
                            let baseline_path = vec![ProducedPathStep::Baseline];
                            let initial = if let Some(value) = values.get(&baseline_path) {
                                Arc::clone(value)
                            } else {
                                let initial = match baseline {
                                    ProducedValueBaseline::Zero => Arc::new(
                                        Representation::zeroed(size)
                                            .map_err(|error| Fault::new(error.to_string()))?,
                                    ),
                                    ProducedValueBaseline::Uninitialized => Arc::new(
                                        Representation::uninitialized(size)
                                            .map_err(|error| Fault::new(error.to_string()))?,
                                    ),
                                    ProducedValueBaseline::Original(original) => copy_argument(
                                        machine, &image, self.ty, original, originals,
                                    )?,
                                };
                                values.insert(baseline_path, Arc::clone(&initial));
                                initial
                            };
                            let mut value = initial
                                .project(0..size)
                                .map_err(|error| Fault::new(error.to_string()))?;
                            for (index, field) in fields.iter().enumerate() {
                                if !image.certifies_type(field.ty) {
                                    return Err(Fault::new(
                                        "produced constructor field is outside its admitted inputs",
                                    )
                                    .into());
                                }
                                let path = vec![ProducedPathStep::Child(index)];
                                let child = if let Some(value) = values.get(&path) {
                                    Arc::clone(value)
                                } else {
                                    let value = copy_argument(
                                        machine,
                                        &image,
                                        field.ty,
                                        &field.value,
                                        originals,
                                    )?;
                                    values.insert(path, Arc::clone(&value));
                                    value
                                };
                                let start = usize::try_from(field.offset).map_err(|_| {
                                    Fault::new("produced constructor offset exceeds host extent")
                                })?;
                                let end = start
                                    .checked_add(child.len())
                                    .filter(|end| *end <= size)
                                    .ok_or_else(|| {
                                        Fault::new("produced constructor field exceeds its root")
                                    })?;
                                drop(
                                    value
                                        .replace(start..end, &child, 0..child.len())
                                        .map_err(|error| Fault::new(error.to_string()))?,
                                );
                            }
                            let value = Arc::new(value);
                            values.insert(Vec::new(), Arc::clone(&value));
                            value
                        }
                    },
                };
                let projection =
                    publish_storage(machine, &self.image, self.ty, representation, originals)?;
                self.progress = ProducedProgress::Complete(projection.clone());
                Ok(projection)
            },
        }
    }
}

fn publish_storage(
    machine: &mut Machine,
    frozen: &Arc<jai_jir::FrozenSemanticImage>,
    ty: TypeId,
    representation: Arc<Representation<ReferenceInterpretation>>,
    originals: &mut Vec<ExecutionArgument>,
) -> Result<OwnedReadProjection, Fault> {
    let (_, alignment) = machine.layout_extent(&Image::from_frozen(frozen), ty)?;
    let allocation = machine
        .memory
        .intern_representation(&representation, alignment)?;
    let owner = Arc::new(ProducedValueOwner {
        allocation: allocation.retain(machine),
        originals: std::mem::take(originals).into(),
    });
    Ok(OwnedReadProjection::produced(
        representation,
        machine,
        Arc::clone(frozen),
        ty,
        owner,
    ))
}

impl Machine {
    /// Register and place this exact certified procedure without running it.
    /// Callable equality may share address bytes, but storage must retain this
    /// Program's reference (not another registration of the same callable).
    pub fn place_source_callable(
        &mut self,
        inputs: &Rc<dyn ExecutionInputs>,
        key: &jai_jir::ExecutableBodyKey,
        symbol: &str,
        frozen: &Arc<jai_jir::FrozenSemanticImage>,
        ty: TypeId,
    ) -> Result<OwnedReadProjection, Fault> {
        let image = Image::from_frozen(frozen);
        if !image.certifies_type(ty)
            || !matches!(
                super::decode::resolved(&image, ty),
                Some(Type::Procedure { .. })
            )
            || self.layout_extent(&image, ty)?.0 != 8
        {
            return Err(Fault::new(
                "selected callable has no admitted procedure storage",
            ));
        }
        let (address, reference) = self.constant_procedure_value(
            constants::ConstantInputs::Local(inputs),
            key,
            symbol,
            Some(ty),
        )?;
        let representation = Arc::new(Representation::from_reference(
            address.to_le_bytes(),
            ReferenceInterpretation::Procedure(reference),
        ));
        publish_storage(self, frozen, ty, representation, &mut Vec::new())
    }
}

/// Original stack and resource custody carried by a placed root.
pub(super) struct ProducedValueOwner {
    pub(super) allocation: Allocation,
    pub(super) originals: Box<[ExecutionArgument]>,
}

fn copy_argument(
    machine: &Machine,
    image: &Image<'_>,
    ty: TypeId,
    value: &ExecutionArgument,
    originals: &mut Vec<ExecutionArgument>,
) -> Result<Arc<Representation<ReferenceInterpretation>>, Fault> {
    if !value.belongs_to(machine)
        || value
            .original_projection()
            .is_some_and(|original| original.image().target != image.target)
        || value
            .typing()
            .is_some_and(|(universe, actual)| Some(universe) != image.universe_id() || actual != ty)
        || value.representation().len() as u64 != machine.layout_extent(image, ty)?.0
    {
        return Err(Fault::new(
            "produced argument lost its original world, type or extent",
        ));
    }
    let result = value
        .representation()
        .project(0..value.representation().len())
        .map_err(|error| Fault::new(error.to_string()))?;
    originals.push(value.clone());
    Ok(Arc::new(result))
}

fn encode(
    machine: &mut Machine,
    image: &Image<'_>,
    ty: TypeId,
    (value, backing): (&Value, Option<&OriginalBacking>),
    path: &mut Vec<ProducedPathStep>,
    cache: &mut BTreeMap<Vec<ProducedPathStep>, Arc<Representation<ReferenceInterpretation>>>,
    originals: &mut Vec<ExecutionArgument>,
) -> Result<Arc<Representation<ReferenceInterpretation>>, ProducedValueError> {
    if let Some(value) = cache.get(path) {
        return Ok(Arc::clone(value));
    }
    let (size, _) = machine.layout_extent(image, ty)?;
    let size = usize::try_from(size)
        .map_err(|_| Fault::new("produced value exceeds the host address space"))?;
    if let Value::Machine { ty: actual, value } = value {
        if *actual != ty {
            return Err(Fault::new("produced leaf has another selected type").into());
        }
        let argument = ExecutionArgument::returned(value.clone());
        let value = copy_argument(machine, image, ty, &argument, originals)?;
        cache.insert(path.clone(), Arc::clone(&value));
        return Ok(value);
    }
    let mut result = Representation::zeroed(size).map_err(|error| Fault::new(error.to_string()))?;
    match value {
        Value::String(text) => {
            if !matches!(
                super::decode::resolved(image, ty),
                Some(Type::Primitive(jai_semantic_model::PrimitiveType::String))
            ) {
                return Err(Fault::new("produced text has another selected type").into());
            }
            machine.encode_text_with_backing(image, ty, text, &mut result, backing)?;
        },
        Value::Code(code) => {
            let value = crate::CodeValue::Code(*code);
            let semantic = image
                .semantic
                .ok_or_else(|| Fault::new("produced Code has no admitted graph image"))?;
            let graph = semantic
                .code_graphs()
                .get(&(code.owner, code.handle.version))
                .ok_or_else(|| Fault::new("produced Code lost its selected source graph"))?;
            let pin = crate::PinnedCodeValue::from_shared_graph(value, Arc::clone(graph))
                .map_err(|error| Fault::new(format!("cannot retain produced Code: {error:?}")))?;
            machine.encode_code_reference(OwnedCodeReference::from_pin(pin, None), &mut result)?;
        },
        Value::Float32(bits)
            if matches!(
                super::decode::resolved(image, ty),
                Some(Type::Primitive(jai_semantic_model::PrimitiveType::F32))
            ) =>
        {
            constants::write_bytes(&mut result, 0, &bits.to_le_bytes())?;
        },
        Value::Float64(bits)
            if matches!(
                super::decode::resolved(image, ty),
                Some(Type::Primitive(jai_semantic_model::PrimitiveType::F64))
            ) =>
        {
            constants::write_bytes(&mut result, 0, &bits.to_le_bytes())?;
        },
        Value::Null
            if matches!(
                super::decode::resolved(image, ty),
                Some(Type::Pointer { .. } | Type::Procedure { .. })
            ) => {},
        Value::AbsolutePointer { address } => {
            use num_traits::ToPrimitive;
            if !matches!(
                super::decode::resolved(image, ty),
                Some(Type::Pointer { .. } | Type::Procedure { .. })
            ) || !jai_semantic_model::absolute_pointer_address_is_canonical(
                address,
                image.target,
            ) {
                return Err(Fault::new(
                    "produced absolute pointer has another target representation",
                )
                .into());
            }
            let address = address
                .to_u64()
                .ok_or_else(|| Fault::new("produced address exceeds target width"))?;
            constants::write_bytes(&mut result, 0, &address.to_le_bytes())?;
        },
        Value::Type(described) => {
            result = machine.reserve_type_value(image, *described, None)?;
        },
        Value::TypeInfo(handle) => {
            let ready = {
                let metadata = machine.metadata();
                if let Some(record) = handle.local_record() {
                    metadata
                        .type_infos
                        .get(&(
                            record.source.ty.owner(),
                            record.source.ty.type_id(),
                            record.source.target,
                        ))
                        .and_then(super::type_values::TypePlacement::ready)
                        .cloned()
                } else {
                    metadata.symbols.get(&handle.id().image_symbol()).cloned()
                }
            };
            let Some(ready) = ready else {
                return Err(ProducedValueError::Reflection(handle.clone()));
            };
            result = ready.representation(super::ReflectionReferenceKind::TypeInfo)?;
        },
        Value::CodeNode(node) => return Err(ProducedValueError::CodeNode(*node)),
        Value::FunctionRef {
            callable,
            signature,
            ..
        } => {
            let domain = jai_semantic_model::ValueKeyDomain {
                universe: image.universe_id().ok_or_else(|| {
                    Fault::new("produced callable has no original semantic universe")
                })?,
                target: *image.target,
            };
            let function = machine
                .procedures()
                .value_ids
                .get(&ProcedureRegistrationKey::Value {
                    domain,
                    callable: callable.as_ref().clone(),
                })
                .copied();
            let Some(function) = function else {
                return Err(ProducedValueError::Callable(callable.clone()));
            };
            let reference = machine
                .procedure_reference(function)?
                .ok_or_else(|| Fault::new("produced callable lost its registered owner"))?;
            if let Some(signature) = signature {
                let selected = reference.product();
                let actual = selected
                    .function()
                    .and_then(|body| body.signatures.get(&body.signature));
                let source = image.semantic.expect("qualified placement image");
                if !actual
                    .zip(selected.image().semantic)
                    .is_some_and(|(actual, executable)| {
                        source.matches_callable_signature(*signature, executable, actual)
                    })
                {
                    return Err(
                        Fault::new("produced callable has another executable signature").into(),
                    );
                }
            }
            let reference = reference.with_source_signature(*signature);
            // The registered executable is the actual producer of this value.
            // Reuse its normal code-cell/native-callback transition rather than
            // requiring an unrelated earlier consumer to have prepared it.
            let address = machine.procedure_value(function, None)?;
            drop(
                result
                    .write_reference(
                        0..8,
                        &address.to_le_bytes(),
                        ReferenceInterpretation::Procedure(reference),
                    )
                    .map_err(|refused| Fault::new(refused.error.to_string()))?,
            );
        },
        Value::ArrayDescriptor {
            ty: actual,
            data,
            count,
            capacity,
            allocator,
            backing_tail,
        } => {
            use num_traits::ToPrimitive;
            if *actual != ty {
                return Err(Fault::new("produced descriptor changed its selected type").into());
            }
            let (element, resizable) = match super::decode::resolved(image, ty) {
                Some(Type::ArrayView { element }) => (*element, false),
                Some(Type::ResizableArray { element }) => (*element, true),
                _ => return Err(Fault::new("produced descriptor has no array type").into()),
            };
            let count = count
                .to_u64()
                .ok_or_else(|| Fault::new("produced array count is out of range"))?;
            let capacity = capacity
                .as_ref()
                .map(|value| {
                    value
                        .to_u64()
                        .ok_or_else(|| Fault::new("produced array capacity is out of range"))
                })
                .transpose()?;
            if resizable != capacity.is_some() || capacity.is_some_and(|capacity| count > capacity)
            {
                return Err(
                    Fault::new("produced descriptor has inconsistent count and capacity").into(),
                );
            }
            let fields = machine.named_fields(image, ty)?;
            let offset = |name: &str| {
                fields
                    .iter()
                    .find(|(field, ..)| field == name)
                    .map(|(_, offset, _)| *offset)
                    .ok_or_else(|| Fault::new("produced descriptor lost a selected layout field"))
            };
            let data_offset = offset("data")?;
            let count_offset = offset("count")?;
            constants::write_bytes(&mut result, count_offset, &count.to_le_bytes())?;
            if let Some(capacity) = capacity {
                constants::write_bytes(&mut result, offset("allocated")?, &capacity.to_le_bytes())?;
            }
            if let Some(allocator) = allocator {
                let allocator_ty = match allocator.as_ref() {
                    Value::Machine { ty, .. } => *ty,
                    Value::Aggregate(value) => value.ty,
                    _ => {
                        return Err(Fault::new(
                            "produced allocator requires its original typed value",
                        )
                        .into());
                    },
                };
                path.push(ProducedPathStep::Child(1));
                let encoded = encode(
                    machine,
                    image,
                    allocator_ty,
                    (allocator, None),
                    path,
                    cache,
                    originals,
                );
                path.pop();
                let encoded = encoded?;
                let start = offset("allocator")?;
                drop(
                    result
                        .replace(start..start + encoded.len(), &encoded, 0..encoded.len())
                        .map_err(|error| Fault::new(error.to_string()))?,
                );
            }
            path.push(ProducedPathStep::DataPointer);
            let pointer = if let Some(pointer) = cache.get(path) {
                Arc::clone(pointer)
            } else {
                let pointer = match data.as_ref() {
                    Value::Null if count == 0 && capacity.unwrap_or(0) == 0 =>
                        Arc::new(Representation::zeroed(8).map_err(|error| Fault::new(error.to_string()))?),
                    Value::Machine { ty: data_ty, value } => {
                        let argument = ExecutionArgument::returned(value.clone());
                        let representation = copy_argument(machine, image, *data_ty, &argument, originals)?;
                        match super::decode::resolved(image, *data_ty) {
                            Some(Type::Pointer { pointee, .. }) if *pointee == element => representation,
                            Some(Type::FixedArray { element: actual, length })
                                if *actual == element && *length >= capacity.unwrap_or(count) => {
                                let storage = value.projection().storage().ok_or_else(|| Fault::new(
                                    "produced array view requires its original addressable backing",
                                ))?;
                                let size = machine.layout_extent(image, *data_ty)?.0;
                                let stride = machine.layout_extent(image, element)?.0;
                                let storage = storage.declared_extent(size).array_data(*length, stride);
                                Arc::new(Representation::from_reference(
                                    storage.address().to_le_bytes(),
                                    ReferenceInterpretation::Storage(storage),
                                ))
                            }
                            _ => return Err(Fault::new("produced array data lost its original element type").into()),
                        }
                    }
                    Value::Aggregate(value) => {
                        let data_ty = value.ty;
                        let Some(Type::FixedArray { element: actual, length }) = super::decode::resolved(image, data_ty) else {
                            return Err(Fault::new("produced array construction has no selected backing type").into());
                        };
                        if *actual != element || *length < capacity.unwrap_or(count) {
                            return Err(Fault::new("produced backing does not cover its declared extent").into());
                        }
                        path.pop();
                        path.push(ProducedPathStep::Child(0));
                        let encoded = encode(machine, image, data_ty, (data, None), path, cache, originals);
                        path.pop();
                        path.push(ProducedPathStep::DataPointer);
                        let encoded = encoded?;
                        let mut backing = encoded.project(0..encoded.len())
                            .map_err(|error| Fault::new(error.to_string()))?;
                        if let Some(tail) = backing_tail {
                            let start = backing.len();
                            let end = start.checked_add(tail.len())
                                .ok_or_else(|| Fault::new("produced array tail extent overflows"))?;
                            drop(backing.resize_uninitialized(end)
                                .map_err(|error| Fault::new(error.to_string()))?);
                            constants::write_bytes(&mut backing, start, tail)?;
                        }
                        let (_, alignment) = machine.layout_extent(image, data_ty)?;
                        machine.memory.intern_representation(&backing, alignment)?.into_representation()
                    }
                    _ => return Err(Fault::new("produced descriptor requires original storage or a fresh array constructor").into()),
                };
                cache.insert(path.clone(), Arc::clone(&pointer));
                pointer
            };
            path.pop();
            drop(
                result
                    .replace(
                        data_offset..data_offset + pointer.len(),
                        &pointer,
                        0..pointer.len(),
                    )
                    .map_err(|error| Fault::new(error.to_string()))?,
            );
        },
        Value::Aggregate(value) => {
            if value.ty != ty {
                return Err(Fault::new("produced aggregate changed its selected type").into());
            }
            let mut layouts = LayoutStore::new();
            let layout = layouts
                .layout_of(image.types, image.aggregates, ty, image.target)
                .map_err(Fault::layout)?;
            let layout = layouts.get(layout).expect("computed produced layout");
            // Only positional keys consume the initialization sequence. Named
            // writes can explicitly supply storage through a marker view.
            let mut positional = None;
            for (ordinal, (key, value)) in value.fields.iter().enumerate() {
                let (offset, child_ty) = match super::decode::resolved(image, ty) {
                    Some(Type::FixedArray { element, length }) => {
                        let AggregateKey::Index(index) = key else {
                            return Err(Fault::new("produced array has a non-index field").into());
                        };
                        if index >= length {
                            return Err(
                                Fault::new("produced array index exceeds its extent").into()
                            );
                        }
                        (index * machine.layout_extent(image, *element)?.0, *element)
                    },
                    _ => {
                        let field = match key {
                            AggregateKey::Member(name) => {
                                layout.storage_fields().find(|field| field.name == *name)
                            },
                            AggregateKey::Positional(index) => {
                                usize::try_from(*index).ok().and_then(|index| {
                                    positional
                                        .get_or_insert_with(|| {
                                            layout.physical_fields().collect::<Vec<_>>()
                                        })
                                        .get(index)
                                        .copied()
                                })
                            },
                            AggregateKey::Index(_) => None,
                        }
                        .ok_or_else(|| {
                            Fault::new("produced field is absent from its selected layout")
                        })?;
                        let jai_semantic_model::LayoutIdentity::Semantic(child_ty) = layouts
                            .get(field.layout)
                            .expect("computed child layout")
                            .identity
                        else {
                            return Err(Fault::new(
                                "produced field requires its selected descriptor type",
                            )
                            .into());
                        };
                        (field.offset, child_ty)
                    },
                };
                path.push(ProducedPathStep::Child(ordinal));
                let child = encode(
                    machine,
                    image,
                    child_ty,
                    (value, None),
                    path,
                    cache,
                    originals,
                );
                path.pop();
                let child = child?;
                let start = usize::try_from(offset)
                    .map_err(|_| Fault::new("produced field offset overflows"))?;
                drop(
                    result
                        .replace(start..start + child.len(), &child, 0..child.len())
                        .map_err(|error| Fault::new(error.to_string()))?,
                );
            }
        },
        _ => {
            let constant = match value {
                Value::Bool(value) => ConstantValue::Bool(*value),
                Value::Integer(value) => ConstantValue::Integer(value.clone()),
                Value::Float(value) => ConstantValue::Float(value.clone()),
                Value::Character(value) => ConstantValue::Character(*value),
                Value::Null => ConstantValue::Null,
                _ => {
                    return Err(Fault::new(
                        "produced value requires its original argument representation",
                    )
                    .into());
                },
            };
            let shape = scalar_shape(image, ty)
                .ok_or_else(|| Fault::new("produced scalar has no selected representation"))?;
            result = constants::folded_scalar(&constant, shape)?
                .ok_or_else(|| Fault::new("produced scalar requires original reference storage"))?;
        },
    }
    if result.len() != size {
        return Err(Fault::new("produced representation changed its selected extent").into());
    }
    let result = Arc::new(result);
    cache.insert(path.clone(), Arc::clone(&result));
    Ok(result)
}

fn scalar_shape(image: &Image<'_>, ty: TypeId) -> Option<ScalarRepresentation> {
    if let Some(Type::Aggregate { definition, .. }) = super::decode::resolved(image, ty) {
        let definition = image.aggregates.get(*definition)?;
        if matches!(
            definition.key.kind,
            jai_semantic_model::AggregateKind::Enum | jai_semantic_model::AggregateKind::EnumFlags
        ) {
            return scalar_shape(image, definition.underlying?);
        }
        return None;
    }
    let Type::Primitive(primitive) = super::decode::resolved(image, ty)? else {
        return None;
    };
    use jai_semantic_model::PrimitiveType as P;
    match primitive {
        P::Bool => Some(ScalarRepresentation::Bool),
        P::F32 => Some(ScalarRepresentation::Float(
            jai_semantic_model::FloatWidth::F32,
        )),
        P::F64 => Some(ScalarRepresentation::Float(
            jai_semantic_model::FloatWidth::F64,
        )),
        primitive => primitive
            .integer_representation(image.target)
            .map(ScalarRepresentation::Integer),
    }
}

// A semantic data image certifies interpretation, never executable bodies.
impl ExecutableImage for jai_jir::FrozenSemanticImage {
    fn function(&self, _: &jai_jir::ExecutableBodyKey) -> Option<&jai_jir::Function> {
        None
    }
    fn call_target(
        &self,
        _: &jai_jir::ExecutableBodyKey,
        _: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        None
    }
    fn function_ref_target(
        &self,
        _: &jai_jir::ExecutableBodyKey,
        _: jai_jir::InstId,
    ) -> Option<&jai_jir::DirectCallTarget> {
        None
    }
    fn callable(
        &self,
        _: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<&jai_jir::ExecutableBodyKey> {
        None
    }
    fn image(&self) -> Image<'_> {
        Image::from_frozen(self)
    }
    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        None
    }
}
