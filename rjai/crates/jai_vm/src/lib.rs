#![feature(current_thread_id, deref_patterns, iter_order_by, thread_id_value)]
#![recursion_limit = "512"]

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use jai_semantic_model::{
    ByteAddend, ConstId, ConstantInterner, ConstantValue, SemanticRecords, TypeId, TypeInfoGraph,
    TypeInfoId,
};
use num_bigint::BigInt;

#[cfg(test)]
mod code_fixtures;
mod code_tree;
pub mod machine;
pub use code_tree::{
    CodeCells, CodeSourceSpan, CodeTreeEditor, CodeTreeRuntime, CodeTreeRuntimeError, CodeValue,
    CodeValueCaptureError, PinnedCodeValue,
};
#[cfg(test)]
mod execution_budget_tests;
#[cfg(test)]
mod value_children_tests;
use serde::{Deserialize, Serialize};
mod data_image;
pub use data_image::{
    CompilerDataCapture, CtfeTypeInfoImport, DataImage, DataImageAllocation, DataImageBuilder,
    DataImageError, DataImageRelocation, DataImageRelocationTarget, DataImageRoot, DataImageValue,
    DataImageValueKind, NativeDataDependency, NativeDataImage, RetainedMetadata,
    data_image_callables,
};
mod effects;
pub use effects::{LocalEffectProvider, OutputPolicy};
mod execution_policy;
pub use execution_policy::{
    CallbackCause, CallbackFailure, CompilationExecution, CompilationExecutionPolicy,
    CompileTimeExecutionOptions,
};
mod service_progress;
pub use service_progress::{
    CompilerServiceDemand, CompilerServiceInput, CompilerServicePublisher, CompilerServiceWait,
    CompilerServices, ExecutionProgress, ExecutionProgressOwner, ExecutionProgressRoute,
    ExecutionReplyRefusal, PendingCompilerService, ReadyExecutionReply, SourceInboxSnapshot,
    SourceProgressFrontier, SourceWait, UndeliveredCompilerService,
};
mod type_info_images;
mod type_value;
pub use jai_semantic_model::PublishedTypeInfoGraph;
pub use type_info_images::{
    OwnedTypeValue, OwnedTypeValueError, is_type_info_image_id, lookup_type_info_handle,
    lookup_type_info_image, lookup_type_info_image_constant, lookup_type_info_image_graph,
    publish_type_info_image,
};
pub use type_value::{
    CheckedTypeLeaf, ExecutedTypeCall, ExecutedTypeValueOrigin, RetainedTypeValue,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OwnedCode {
    pub owner: jai_semantic_model::MetadataOwnerId,
    pub handle: jai_codetree::CodeHandle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OwnedCodeNode {
    pub owner: jai_semantic_model::MetadataOwnerId,
    pub handle: jai_codetree::CodeNodeHandle,
}

#[derive(Clone)]
pub enum TypeInfoHandle {
    Local {
        graph: Arc<TypeInfoGraph>,
        id: TypeInfoId,
    },
    Image {
        id: TypeInfoId,
    },
}

impl std::fmt::Debug for TypeInfoHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local { .. } => formatter
                .debug_struct("LocalTypeInfo")
                .field("owner", &self.owner_id())
                .field("id", &self.id())
                .finish(),
            Self::Image { .. } => formatter
                .debug_struct("ImageTypeInfo")
                .field("id", &self.id())
                .finish(),
        }
    }
}

impl TypeInfoHandle {
    pub fn local(store: &dyn jai_semantic_model::TypeInfoRead, id: TypeInfoId) -> Self {
        Self::Local {
            graph: store.capture_graph(id),
            id,
        }
    }
    pub(crate) fn image(id: TypeInfoId) -> Self {
        Self::Image { id }
    }
    pub fn id(&self) -> TypeInfoId {
        match self {
            Self::Local { id, .. } | Self::Image { id } => *id,
        }
    }
    pub fn owner_id(&self) -> Option<jai_semantic_model::MetadataOwnerId> {
        match self {
            Self::Local { graph, .. } => graph.metadata_owner(),
            Self::Image { .. } => None,
        }
    }
    pub fn child(&self, id: TypeInfoId) -> Self {
        match self {
            Self::Local { graph, .. } => Self::Local {
                graph: Arc::clone(graph),
                id,
            },
            Self::Image { .. } => Self::Image { id },
        }
    }
    pub fn is_image(&self) -> bool {
        matches!(self, Self::Image { .. })
    }
    pub fn belongs_to(&self, store: &dyn jai_semantic_model::TypeInfoRead) -> bool {
        matches!(self, Self::Local { graph, .. } if Arc::ptr_eq(&graph.identity(), &store.identity()))
    }
    pub fn local_graph(&self) -> Option<&TypeInfoGraph> {
        match self {
            Self::Local { graph, .. } => Some(graph),
            Self::Image { .. } => None,
        }
    }
    pub fn local_record(&self) -> Option<&jai_semantic_model::TypeInfo> {
        self.local_graph()?.get(self.id())
    }

    /// Authenticate this exact issue, not just its ordinal or nominal type,
    /// against a descriptor explicitly selected in the frozen image.
    pub fn authenticates_frozen_record(&self, image: &jai_jir::FrozenSemanticImage) -> bool {
        let Some(owner) = self.owner_id() else {
            return false;
        };
        image.get_type_info(owner, self.id()).is_some()
            && image
                .type_info_store(owner)
                .is_some_and(|issuer| self.authenticates_record(issuer, image.target()))
    }

    /// Check the issuing store, target and original publication receipts before
    /// translating an execution-local descriptor into a different product.
    pub fn authenticates_record(
        &self,
        issuer: &dyn jai_semantic_model::TypeInfoRead,
        target: &jai_semantic_model::TargetSpec,
    ) -> bool {
        let Some(graph) = self.local_graph() else {
            return false;
        };
        let id = self.id();
        self.belongs_to(issuer)
            && self
                .owner_id()
                .is_some_and(|owner| Some(owner) == issuer.metadata_owner())
            && self
                .local_record()
                .zip(issuer.get(id))
                .is_some_and(|(issued, selected)| {
                    issued.source == selected.source && issued.source.target == *target
                })
            && graph
                .semantic_receipt(id, target)
                .zip(issuer.semantic_receipt(id, target))
                .is_some_and(|(issued, selected)| issued.same_facts(selected))
    }
}

impl PartialEq for TypeInfoHandle {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Local {
                    graph: left,
                    id: left_id,
                    ..
                },
                Self::Local {
                    graph: right,
                    id: right_id,
                    ..
                },
            ) => left.shares_owner(right) && left_id == right_id,
            (Self::Image { id: left }, Self::Image { id: right }) => left == right,
            _ => false,
        }
    }
}
impl Eq for TypeInfoHandle {}

fn jai_vm_image_handle(id: jai_semantic_model::TypeInfoId) -> Value {
    lookup_type_info_handle(id)
        .map(Value::TypeInfo)
        .unwrap_or(Value::Error)
}

pub use jai_comptime_protocol::{
    CompilerMessageData, CompilerMessageKind, CompilerWorkspaceIdentity, EffectError, EffectLog,
    EffectProvider, EffectRecord, HostCompletion, HostEffectReply, HostEffectRequest,
    HostEffectResult, HostReplySlot,
};

/// A value produced by the scalar VM profile. Host-effect results are
/// materialized into these ordinary value variants at the resume boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Error,
    Unknown,
    Bool(bool),
    Integer(BigInt),
    Float(jai_semantic_model::FloatLiteral),
    Float32(u32),
    Float64(u64),
    Aggregate(AggregateValue),
    ArrayDescriptor {
        ty: TypeId,
        data: Box<Value>,
        count: BigInt,
        capacity: Option<BigInt>,
        allocator: Option<Box<Value>>,
        /// Present for allocation-backed storage, even when its tail is empty;
        /// bytes begin after the logical elements.
        backing_tail: Option<Vec<u8>>,
    },
    String(Vec<u8>),
    Character(u32),
    Null,
    /// A relocation-free target address. It does not name VM-owned storage.
    AbsolutePointer {
        address: BigInt,
    },
    Type(jai_semantic_model::TypeId),
    TypeInfo(TypeInfoHandle),
    /// A runtime value erased into `Any`, retaining the canonical reflection
    /// identity alongside the payload. The payload remains a VM value rather
    /// than a host address so compile-time execution cannot leak pointers.
    Any {
        type_info: TypeInfoHandle,
        /// Source type used to lay out the payload in a native data image.
        witness: TypeId,
        value: Box<Value>,
    },
    /// Opaque, generation-checked public CodeTree handles. The VM never sees
    /// host pointers or mutable Rust arena references. The owner names the
    /// MetadataOwner whose store holds the revision.
    Code(OwnedCode),
    CodeNode(OwnedCodeNode),
    /// A procedure value named by its linkage symbol, which is what data
    /// images, native relocations and published constants resolve.
    FunctionRef {
        symbol: String,
        callable: Box<jai_semantic_model::ExecutableCallableIdentity>,
        signature: Option<TypeId>,
    },
    /// Bytes for a compiler-owned target allocation. Relocations are relative
    /// to this value and are rebased when the allocation is placed in the
    /// final image; this is the representation for mixed typed constant
    /// storage such as generic Type_Info parameters.
    RawBytes {
        bytes: Vec<u8>,
        relocations: Vec<DataImageRelocation>,
    },
    DataPointer {
        target: String,
        addend: ByteAddend,
    },
    /// A compile-time value with no constant form -- a pointer into the
    /// compile-time machine's memory -- kept with its storage interpretation. It means
    /// something only to the machine that produced it, which every job of a
    /// build shares.
    Machine {
        ty: TypeId,
        value: machine::MachineValue,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AggregateKey {
    Member(String),
    Index(u64),
    /// An unnamed source value kept positional until its aggregate shape is known.
    Positional(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateValue {
    pub ty: TypeId,
    pub fields: BTreeMap<AggregateKey, Value>,
}

/// One ordinary value nested directly in another value.
#[derive(Clone, Copy, Debug)]
pub enum ValueChild<'a> {
    Field {
        key: &'a AggregateKey,
        value: &'a Value,
    },
    ArrayData(&'a Value),
    ArrayAllocator(&'a Value),
    AnyPayload(&'a Value),
}

impl<'a> ValueChild<'a> {
    pub fn value(self) -> &'a Value {
        match self {
            Self::Field { value, .. }
            | Self::ArrayData(value)
            | Self::ArrayAllocator(value)
            | Self::AnyPayload(value) => value,
        }
    }
}

/// Borrowed, allocation-free traversal of a value's direct ordinary children.
pub struct ValueChildren<'a> {
    state: ValueChildrenState<'a>,
}

enum ValueChildrenState<'a> {
    Fields(btree_map::Iter<'a, AggregateKey, Value>),
    Array {
        data: Option<&'a Value>,
        allocator: Option<&'a Value>,
    },
    SingleAny(Option<&'a Value>),
    Empty,
}

impl<'a> Iterator for ValueChildren<'a> {
    type Item = ValueChild<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.state {
            ValueChildrenState::Fields(fields) => fields
                .next()
                .map(|(key, value)| ValueChild::Field { key, value }),
            ValueChildrenState::Array { data, allocator } => data
                .take()
                .map(ValueChild::ArrayData)
                .or_else(|| allocator.take().map(ValueChild::ArrayAllocator)),
            ValueChildrenState::SingleAny(payload) => payload.take().map(ValueChild::AnyPayload),
            ValueChildrenState::Empty => None,
        }
    }
}

// Every VM value slot pays for the largest inline payload.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Value>() <= 128);

impl Value {
    /// A procedure value carrying its exact callable identity independently of linkage.
    pub fn function_ref(
        symbol: String,
        callable: jai_semantic_model::ExecutableCallableIdentity,
        signature: Option<TypeId>,
    ) -> Self {
        Self::FunctionRef {
            symbol,
            callable: Box::new(callable),
            signature,
        }
    }
    /// Direct aggregate, descriptor and `Any` values; metadata and pointer
    /// provenance are separate relations and are not traversed here.
    pub fn children(&self) -> ValueChildren<'_> {
        let state = match self {
            Self::Aggregate(aggregate) => ValueChildrenState::Fields(aggregate.fields.iter()),
            Self::ArrayDescriptor {
                data, allocator, ..
            } => ValueChildrenState::Array {
                data: Some(data),
                allocator: allocator.as_deref(),
            },
            Self::Any { value, .. } => ValueChildrenState::SingleAny(Some(value)),
            Self::Error
            | Self::Unknown
            | Self::Bool(_)
            | Self::Integer(_)
            | Self::Float(_)
            | Self::Float32(_)
            | Self::Float64(_)
            | Self::String(_)
            | Self::Character(_)
            | Self::Null
            | Self::AbsolutePointer { .. }
            | Self::Type(_)
            | Self::TypeInfo(_)
            | Self::Code(_)
            | Self::CodeNode(_)
            | Self::FunctionRef { .. }
            | Self::RawBytes { .. }
            | Self::DataPointer { .. }
            | Self::Machine { .. } => ValueChildrenState::Empty,
        };
        ValueChildren { state }
    }
}

/// A VM aggregate field after its stored key is resolved against its declaration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedAggregateValueField<'a> {
    pub key: &'a AggregateKey,
    pub name: &'a str,
    pub ty: TypeId,
    pub value: &'a Value,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AggregateValueFieldError {
    #[error("aggregate `{aggregate}` has no completed field product")]
    MemberProductUnavailable { aggregate: String },
    #[error("aggregate `{aggregate}` has no direct member `{name}`")]
    UnknownMember { aggregate: String, name: String },
    #[error("aggregate `{aggregate}` initializes member `{name}` more than once")]
    DuplicateMember { aggregate: String, name: String },
    #[error("aggregate `{aggregate}` has too many positional fields")]
    TooManyPositional { aggregate: String },
    #[error("aggregate `{aggregate}` has index key {index}, not a named or positional field")]
    IndexKey { aggregate: String, index: u64 },
    #[error("aggregate `{aggregate}` member `{name}` has a type pending per-instance completion")]
    UnresolvedMemberType { aggregate: String, name: String },
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ArrayValueFieldError {
    #[error("has non-index field `{name}`")]
    NonIndex { name: String },
    #[error("initializes index {index} more than once")]
    DuplicateIndex { index: u64 },
    #[error("has out-of-range index {index} for length {length}")]
    OutOfRange { index: u64, length: u64 },
    #[error("has too many positional fields{}", .length.map(|n| format!(" for length {n}")).unwrap_or_default())]
    TooManyPositional { length: Option<u64> },
}

impl AggregateValue {
    /// Resolve aggregate keys by declared member identity and positional ordinal.
    pub fn resolve_aggregate_fields<'a>(
        &'a self,
        definition: &'a jai_semantic_model::AggregateDef,
    ) -> Result<Vec<ResolvedAggregateValueField<'a>>, AggregateValueFieldError> {
        let mut initialized = BTreeSet::new();
        let mut resolved = Vec::with_capacity(self.fields.len());
        let positional_fields = if self
            .fields
            .iter()
            .any(|(key, _)| matches!(key, AggregateKey::Positional(_)))
        {
            Some(definition.source_initialization_fields().map_err(|_| {
                AggregateValueFieldError::MemberProductUnavailable {
                    aggregate: definition.key.qualified_name.clone(),
                }
            })?)
        } else {
            None
        };
        for (key, value) in &self.fields {
            let (name, ty) = match key {
                AggregateKey::Member(name) => {
                    let field = definition
                        .constant_field(name)
                        .map_err(|_| AggregateValueFieldError::MemberProductUnavailable {
                            aggregate: definition.key.qualified_name.clone(),
                        })?
                        .ok_or_else(|| AggregateValueFieldError::UnknownMember {
                            aggregate: definition.key.qualified_name.clone(),
                            name: name.clone(),
                        })?;
                    match field {
                        jai_semantic_model::AggregateConstantField::Member(member) => (
                            member.name(),
                            member.ty().ok_or_else(|| {
                                AggregateValueFieldError::UnresolvedMemberType {
                                    aggregate: definition.key.qualified_name.clone(),
                                    name: member.name().to_owned(),
                                }
                            })?,
                        ),
                        jai_semantic_model::AggregateConstantField::UnionTag(tag) => {
                            (tag.name.as_str(), tag.ty)
                        },
                    }
                },
                AggregateKey::Positional(index) => {
                    let fields = positional_fields
                        .as_ref()
                        .expect("positional field keys require the initialization projection");
                    let member = usize::try_from(*index)
                        .ok()
                        .and_then(|index| fields.get(index))
                        .map(|field| field.member)
                        .ok_or_else(|| AggregateValueFieldError::TooManyPositional {
                            aggregate: definition.key.qualified_name.clone(),
                        })?;
                    (
                        member.name(),
                        member.ty().ok_or_else(|| {
                            AggregateValueFieldError::UnresolvedMemberType {
                                aggregate: definition.key.qualified_name.clone(),
                                name: member.name().to_owned(),
                            }
                        })?,
                    )
                },
                AggregateKey::Index(index) => {
                    return Err(AggregateValueFieldError::IndexKey {
                        aggregate: definition.key.qualified_name.clone(),
                        index: *index,
                    });
                },
            };
            if !initialized.insert(name) {
                return Err(AggregateValueFieldError::DuplicateMember {
                    aggregate: definition.key.qualified_name.clone(),
                    name: name.to_owned(),
                });
            }
            resolved.push(ResolvedAggregateValueField {
                key,
                name,
                ty,
                value,
            });
        }
        Ok(resolved)
    }

    /// Resolve named array indexes and positional values into their storage slots.
    pub fn resolve_array_fields(
        &self,
        length: Option<u64>,
    ) -> Result<BTreeMap<u64, &Value>, ArrayValueFieldError> {
        let mut resolved = BTreeMap::new();
        let mut positional = Vec::new();
        for (key, value) in &self.fields {
            let index = match key {
                AggregateKey::Member(name) => Some(
                    name.parse::<u64>()
                        .map_err(|_| ArrayValueFieldError::NonIndex { name: name.clone() })?,
                ),
                AggregateKey::Index(index) => Some(*index),
                AggregateKey::Positional(position) => {
                    positional.push((*position, value));
                    None
                },
            };
            if let Some(index) = index {
                if let Some(length) = length
                    && index >= length
                {
                    return Err(ArrayValueFieldError::OutOfRange { index, length });
                }
                if resolved.insert(index, value).is_some() {
                    return Err(ArrayValueFieldError::DuplicateIndex { index });
                }
            }
        }
        positional.sort_by_key(|(position, _)| *position);
        let mut index = 0u64;
        for (_, value) in positional {
            while resolved.contains_key(&index) {
                index = index
                    .checked_add(1)
                    .ok_or(ArrayValueFieldError::TooManyPositional { length })?;
            }
            if length.is_some_and(|length| index >= length) {
                return Err(ArrayValueFieldError::TooManyPositional { length });
            }
            resolved.insert(index, value);
        }
        Ok(resolved)
    }
}

fn float_bits_value(literal: &jai_semantic_model::FloatLiteral) -> Option<Value> {
    match literal.bit_pattern().ok().flatten()? {
        jai_semantic_model::FloatBits::F32(bits) => Some(Value::Float32(bits)),
        jai_semantic_model::FloatBits::F64(bits) => Some(Value::Float64(bits)),
    }
}

impl From<ConstantValue> for Value {
    fn from(value: ConstantValue) -> Self {
        match value {
            ConstantValue::Error => Self::Error,

            ConstantValue::Bool(value) => Self::Bool(value),
            ConstantValue::Integer(value) => Self::Integer(value),
            ConstantValue::Float(value) => float_bits_value(&value).unwrap_or(Self::Float(value)),
            ConstantValue::String(value) => Self::String(value),
            ConstantValue::Character(value) => Self::Character(value),
            ConstantValue::Null => Self::Null,
            ConstantValue::AbsolutePointer { address, .. } => Self::AbsolutePointer { address },
            ConstantValue::Type(value) => Self::Type(value),
            ConstantValue::TypeInfo { id, .. } if is_type_info_image_id(id) => {
                jai_vm_image_handle(id)
            },
            // Local reflection and Code handles need their semantic metadata
            // owner. The generic VM boundary has no owner registry, so it must
            // not erase that provenance; sema projects them before execution.
            ConstantValue::TypeInfo { .. }
            | ConstantValue::Code { .. }
            | ConstantValue::CodeNode { .. } => Self::Error,
            ConstantValue::DataPointer { target, addend } => Self::DataPointer { target, addend },
            ConstantValue::Procedure {
                symbol,
                ty,
                callable,
            } => Self::function_ref(symbol, callable, Some(ty)),
            ConstantValue::ProcedureAddress {
                symbol,
                callable,
                callable_signature,
                ..
            } => Self::function_ref(symbol, callable, callable_signature),
            ConstantValue::ArrayDescriptor { .. } | ConstantValue::ArrayStorage { .. } => {
                Self::Error
            },
            ConstantValue::Aggregate { .. } | ConstantValue::Storage { .. } => Self::Error,
            // Durable Any values are rehydrated by sema, where the destination
            // TypeInfoStore can resolve the source witness. Numeric conversion
            // here would violate that boundary.
            ConstantValue::Any { .. } => Self::Error,
        }
    }
}

#[derive(Clone, Copy)]
pub struct ConstantExecutionContext<'a> {
    pub type_infos: &'a dyn jai_semantic_model::TypeInfoByOwner,
    pub execution_owner: jai_semantic_model::MetadataOwnerId,
    pub code_trees: Option<&'a jai_codetree::CodeTreeStore>,
    pub code_graphs: Option<
        &'a BTreeMap<
            (
                jai_semantic_model::MetadataOwnerId,
                jai_codetree::CodeTreeVersion,
            ),
            std::sync::Arc<jai_codetree::CodeGraphImage>,
        >,
    >,
    pub code_cells: Option<
        &'a BTreeMap<jai_semantic_model::MetadataOwnerId, &'a RefCell<jai_codetree::CodeTreeStore>>,
    >,
    /// Source Type_Info graph for constants encoded from one published
    /// producer projection. Destination layouts remain in the DataImageBuilder.
    pub source_type_info_graph: Option<&'a jai_semantic_model::PublishedTypeInfoGraph>,
}

impl<'a> ConstantExecutionContext<'a> {
    pub fn with_source_type_info_graph(
        self,
        graph: &'a jai_semantic_model::PublishedTypeInfoGraph,
    ) -> Self {
        Self {
            source_type_info_graph: Some(graph),
            ..self
        }
    }
}

pub trait ConstantProvider {
    fn constant(&self, id: ConstId) -> Option<Value>;
    fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        self.semantic_constants()?.get_shared(id)
    }
    fn constant_with_execution_context(
        &self,
        id: ConstId,
        _context: &ConstantExecutionContext<'_>,
    ) -> Option<Value> {
        self.constant(id)
    }
    fn semantic_constants(&self) -> Option<&ConstantInterner> {
        None
    }
}

impl ConstantProvider for ConstantInterner {
    fn constant(&self, id: ConstId) -> Option<Value> {
        constant_value(self, id)
    }
    fn constant_with_execution_context(
        &self,
        id: ConstId,
        context: &ConstantExecutionContext<'_>,
    ) -> Option<Value> {
        constant_value_with_execution_context(self, id, context)
    }
    fn semantic_constants(&self) -> Option<&ConstantInterner> {
        Some(self)
    }
}

impl ConstantProvider for SemanticRecords<'_> {
    fn constant(&self, id: ConstId) -> Option<Value> {
        constant_value(self, id)
    }

    fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        SemanticRecords::constant_record(self, id)
    }

    fn constant_with_execution_context(
        &self,
        id: ConstId,
        context: &ConstantExecutionContext<'_>,
    ) -> Option<Value> {
        constant_value_with_execution_context(self, id, context)
    }
}

fn constant_value(constants: &dyn ConstantProvider, id: ConstId) -> Option<Value> {
    let record = constants.constant_record(id)?;
    match record.as_ref() {
        ConstantValue::Aggregate { ty, fields }
        | ConstantValue::ArrayStorage { ty, fields, .. } => {
            let mut positional = 0;
            let fields = fields
                .iter()
                .map(|(name, value)| {
                    let key = aggregate_value_key(name.as_deref(), &mut positional);
                    (
                        key,
                        constant_value(constants, *value).unwrap_or(Value::Error),
                    )
                })
                .collect();
            Some(Value::Aggregate(AggregateValue { ty: *ty, fields }))
        },
        // ArrayDescriptor carries a nested ConstId for its data pointer; only the interner
        // walk can resolve it. `From<ConstantValue>` cannot, and maps this variant to Error.
        ConstantValue::ArrayDescriptor {
            ty,
            data,
            count,
            capacity,
        } => {
            let backing_tail = match constants.constant_record(*data).as_deref() {
                Some(ConstantValue::ArrayStorage { trailing_bytes, .. }) => {
                    Some(trailing_bytes.clone())
                },
                _ => None,
            };
            let data = constant_value(constants, *data).unwrap_or(Value::Error);
            Some(Value::ArrayDescriptor {
                ty: *ty,
                data: Box::new(array_descriptor_data(data, count)),
                count: count.clone(),
                capacity: capacity.clone(),
                allocator: None,
                backing_tail,
            })
        },
        ConstantValue::TypeInfo { id, .. } if is_type_info_image_id(*id) => {
            Some(jai_vm_image_handle(*id))
        },
        ConstantValue::TypeInfo { .. }
        | ConstantValue::Code { .. }
        | ConstantValue::CodeNode { .. } => Some(Value::Error),
        value => Some(Value::from(value.clone())),
    }
}

fn aggregate_value_key(name: Option<&str>, positional: &mut u64) -> AggregateKey {
    match name {
        // Numeric ConstantValue keys identify array slots; Jai field names
        // cannot be numeric identifiers.
        Some(name) => name
            .parse::<u64>()
            .map(AggregateKey::Index)
            .unwrap_or_else(|_| AggregateKey::Member(name.into())),
        None => {
            let key = AggregateKey::Positional(*positional);
            *positional += 1;
            key
        },
    }
}

fn array_descriptor_data(value: Value, count: &BigInt) -> Value {
    let Value::Aggregate(mut data) = value else {
        return value;
    };
    // A descriptor supplies the array shape needed to resolve positional values.
    let Ok(length) = count.to_string().parse::<u64>() else {
        return Value::Error;
    };
    let Ok(fields) = data.resolve_array_fields(Some(length)) else {
        return Value::Error;
    };
    data.fields = fields
        .into_iter()
        .map(|(index, value)| (AggregateKey::Index(index), value.clone()))
        .collect();
    Value::Aggregate(data)
}

fn type_info_store_for_owner<'a>(
    context: &'a ConstantExecutionContext<'a>,
    owner: jai_semantic_model::MetadataOwnerId,
) -> Option<jai_semantic_model::TypeInfoStoreGuard<'a>> {
    context.type_infos.type_info_store(owner)
}

fn code_pin_for_owner(
    context: &ConstantExecutionContext<'_>,
    owner: jai_semantic_model::MetadataOwnerId,
    version: jai_codetree::CodeTreeVersion,
) -> Result<Option<jai_codetree::PublishedCodeTree>, CodeTreeRuntimeError> {
    if let Some(cells) = context.code_cells {
        let Some(cell) = cells.get(&owner) else {
            return Ok(None);
        };
        let store = cell.borrow();
        let store = code_tree::authenticated_code_store(&store, owner)?;
        return Ok(store.published(version));
    }
    if owner == context.execution_owner
        && let Some(store) = context.code_trees
    {
        code_tree::authenticated_code_store(store, owner)?;
        return Ok(store.published(version));
    }
    let Some(pin) = context
        .code_graphs
        .and_then(|graphs| graphs.get(&(owner, version)))
        .and_then(|image| image.tree(owner.into(), version))
    else {
        return Ok(None);
    };
    Ok(Some(pin.clone()))
}

fn constant_value_with_execution_context(
    constants: &dyn ConstantProvider,
    id: ConstId,
    context: &ConstantExecutionContext<'_>,
) -> Option<Value> {
    let record = constants.constant_record(id)?;
    match record.as_ref() {
        ConstantValue::TypeInfo { owner, id } => {
            if id.is_published_image() {
                context
                    .type_infos
                    .published_type_info_graph(*id)?
                    .get(*id)?;
                return Some(Value::TypeInfo(TypeInfoHandle::image(*id)));
            }
            let store = type_info_store_for_owner(context, *owner)?;
            store.get(*id)?;
            Some(Value::TypeInfo(TypeInfoHandle::local(&*store, *id)))
        },
        ConstantValue::Code { owner, handle } => {
            let pin = code_pin_for_owner(context, *owner, handle.version).ok()??;
            pin.tree().check_root(handle.root).ok()?;
            Some(Value::Code(OwnedCode {
                owner: *owner,
                handle: *handle,
            }))
        },
        ConstantValue::CodeNode { owner, handle } => {
            let pin = code_pin_for_owner(context, *owner, handle.version).ok()??;
            pin.tree().node(handle.node).ok()?;
            Some(Value::CodeNode(OwnedCodeNode {
                owner: *owner,
                handle: *handle,
            }))
        },
        ConstantValue::Any { witness, payload } => {
            let handle = if let Some(graph) = context.source_type_info_graph {
                let id = graph.source_type_info_id(*witness)?;
                TypeInfoHandle::image(id)
            } else {
                let store = type_info_store_for_owner(context, context.execution_owner)?;
                let info = store.find_source_type(*witness)?;
                let handle = TypeInfoHandle::local(&*store, info);
                drop(store);
                handle
            };
            Some(Value::Any {
                type_info: handle,
                witness: *witness,
                value: Box::new(constant_value_with_execution_context(
                    constants, *payload, context,
                )?),
            })
        },
        ConstantValue::Aggregate { ty, fields }
        | ConstantValue::ArrayStorage { ty, fields, .. } => {
            let mut positional = 0;
            let fields = fields
                .iter()
                .map(|(name, value)| {
                    let key = aggregate_value_key(name.as_deref(), &mut positional);
                    Some((
                        key,
                        constant_value_with_execution_context(constants, *value, context)?,
                    ))
                })
                .collect::<Option<BTreeMap<_, _>>>()?;
            Some(Value::Aggregate(AggregateValue { ty: *ty, fields }))
        },
        ConstantValue::ArrayDescriptor {
            ty,
            data,
            count,
            capacity,
        } => {
            let backing_tail = match constants.constant_record(*data).as_deref() {
                Some(ConstantValue::ArrayStorage { trailing_bytes, .. }) => {
                    Some(trailing_bytes.clone())
                },
                _ => None,
            };
            let data = constant_value_with_execution_context(constants, *data, context)?;
            Some(Value::ArrayDescriptor {
                ty: *ty,
                data: Box::new(array_descriptor_data(data, count)),
                count: count.clone(),
                capacity: capacity.clone(),
                allocator: None,
                backing_tail,
            })
        },
        value => Some(Value::from(value.clone())),
    }
}

#[derive(Clone, Debug)]
pub struct VmResult {
    pub values: Vec<Value>,
    pub instructions: u64,
    pub code_trees: Option<jai_codetree::CodeTreeStore>,
    pub execution_root: Arc<machine::RawReturn>,
    // Live Code stores stay creator-local rather than entering the transferable RawReturn.
    _code_sources: Option<CodeCells>,
}

impl VmResult {
    pub fn new(
        values: Vec<Value>,
        instructions: u64,
        execution_root: Arc<machine::RawReturn>,
        code_sources: Option<CodeCells>,
    ) -> Self {
        fn contains_code(value: &Value) -> bool {
            matches!(value, Value::Code(_) | Value::CodeNode(_))
                || value.children().any(|child| contains_code(child.value()))
        }
        let contains_code = values.iter().any(contains_code);
        debug_assert!(!contains_code || code_sources.is_some());
        Self {
            values,
            instructions,
            code_trees: None,
            execution_root,
            _code_sources: code_sources.filter(|_| contains_code),
        }
    }
}

impl PartialEq for VmResult {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
            && self.instructions == other.instructions
            && self.code_trees == other.code_trees
    }
}
impl Eq for VmResult {}

/// Driver-owned VM work accounting. Clones share one execution identity, so a
/// continuation resumed by a fresh interpreter cannot reset its budget.
#[derive(Clone, Debug)]
pub struct VmExecutionBudget(Arc<VmExecutionBudgetState>);

/// Cancellation shared by independently counted executions in one compilation.
#[derive(Clone, Debug, Default)]
pub struct VmExecutionCancellation(Arc<AtomicU8>);

impl VmExecutionCancellation {
    // One shared load per poll, but shutdown must not overwrite the reason
    // guest execution was interrupted or count a failure as cancellation.
    const CANCELLED: u8 = 1;
    const CALLBACK_FAILED: u8 = 2;
    const STOP_WORKERS: u8 = 4;

    fn stop_workers(&self) {
        self.0.fetch_or(Self::STOP_WORKERS, Ordering::Release);
    }

    pub fn cancel(&self) {
        self.0.fetch_or(Self::CANCELLED, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire) & Self::CANCELLED != 0
    }

    fn fail_callback(&self) {
        self.0.fetch_or(Self::CALLBACK_FAILED, Ordering::Release);
    }

    fn callback_failed(&self) -> bool {
        self.0.load(Ordering::Acquire) & Self::CALLBACK_FAILED != 0
    }

    fn poll(&self) -> Result<(), VmExecutionBudgetError> {
        let flags = self.0.load(Ordering::Acquire);
        if flags & Self::CALLBACK_FAILED != 0 {
            return Err(VmExecutionBudgetError::CallbackFailed);
        }
        if flags & Self::CANCELLED != 0 {
            return Err(VmExecutionBudgetError::Cancelled);
        }
        if flags & Self::STOP_WORKERS != 0 {
            return Err(VmExecutionBudgetError::WorkerShutdown);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VmExecutionBudgetError {
    CallbackFailed,
    WorkerShutdown,
    Cancelled,
    DeadlineExceeded,
    InstructionLimitExceeded,
}

impl VmExecutionBudgetError {
    pub(crate) const fn message(self) -> &'static str {
        match self {
            Self::CallbackFailed => "VM execution interrupted by a failed callback",
            Self::WorkerShutdown => "unfinished callback interrupted by Thread shutdown",
            Self::Cancelled => "VM execution cancelled",
            Self::DeadlineExceeded => "compile-time execution exceeded the configured time limit",
            Self::InstructionLimitExceeded => {
                "compile-time execution exceeded the configured instruction limit"
            },
        }
    }
}

#[derive(Debug)]
struct VmExecutionBudgetState {
    identity: u64,
    max_instructions: Option<u64>,
    deadline: Option<std::time::Instant>,
    collect_metrics: bool,
    cancelled: AtomicBool,
    compilation_cancellation: Option<VmExecutionCancellation>,
    instructions: AtomicU64,
    frames: AtomicU64,
    branch_transitions: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VmExecutionMetrics {
    pub instructions: u64,
    pub frames: u64,
    pub branch_transitions: u64,
    pub cancellations: u64,
}

static NEXT_VM_EXECUTION_BUDGET_ID: AtomicU64 = AtomicU64::new(1);

impl VmExecutionBudget {
    pub fn unlimited() -> Self {
        Self::new(None)
    }
    pub fn with_instruction_limit(max_instructions: u64) -> Self {
        Self::new(Some(max_instructions))
    }
    pub fn new(max_instructions: Option<u64>) -> Self {
        Self::with_limits(max_instructions, None)
    }
    pub fn with_limits(
        max_instructions: Option<u64>,
        deadline: Option<std::time::Instant>,
    ) -> Self {
        Self::with_cancellation(max_instructions, deadline, None)
    }

    pub fn with_cancellation(
        max_instructions: Option<u64>,
        deadline: Option<std::time::Instant>,
        compilation_cancellation: Option<VmExecutionCancellation>,
    ) -> Self {
        Self::with_accounting(max_instructions, deadline, compilation_cancellation, true)
    }

    fn with_accounting(
        max_instructions: Option<u64>,
        deadline: Option<std::time::Instant>,
        compilation_cancellation: Option<VmExecutionCancellation>,
        collect_metrics: bool,
    ) -> Self {
        Self(Arc::new(VmExecutionBudgetState {
            collect_metrics: collect_metrics || max_instructions.is_some(),
            identity: NEXT_VM_EXECUTION_BUDGET_ID.fetch_add(1, Ordering::Relaxed),
            max_instructions,
            deadline,
            cancelled: AtomicBool::new(false),
            compilation_cancellation,
            instructions: AtomicU64::new(0),
            frames: AtomicU64::new(0),
            branch_transitions: AtomicU64::new(0),
        }))
    }
    pub fn identity(&self) -> u64 {
        self.0.identity
    }
    /// Observe counters independently; quiesce execution to obtain final totals.
    /// Session budgets without an instruction limit leave work counters at zero.
    pub fn metrics(&self) -> VmExecutionMetrics {
        VmExecutionMetrics {
            instructions: self.0.instructions.load(Ordering::Relaxed),
            frames: self.0.frames.load(Ordering::Relaxed),
            branch_transitions: self.0.branch_transitions.load(Ordering::Relaxed),
            cancellations: u64::from(self.is_cancelled()),
        }
    }
    pub fn cancel(&self) {
        self.0.cancelled.store(true, Ordering::Release);
    }
    fn is_cancelled(&self) -> bool {
        self.0.cancelled.load(Ordering::Acquire)
            || self
                .0
                .compilation_cancellation
                .as_ref()
                .is_some_and(VmExecutionCancellation::is_cancelled)
    }
    fn poll(&self) -> Result<(), VmExecutionBudgetError> {
        if let Some(compilation) = &self.0.compilation_cancellation {
            compilation.poll()?;
        }
        if self.0.cancelled.load(Ordering::Acquire) {
            return Err(VmExecutionBudgetError::Cancelled);
        }
        if self
            .0
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(VmExecutionBudgetError::DeadlineExceeded);
        }
        Ok(())
    }
    fn record_instruction(&self) -> Result<(), VmExecutionBudgetError> {
        self.poll()?;
        if self.0.collect_metrics {
            self.count_instruction()?;
        }
        Ok(())
    }
    fn count_instruction(&self) -> Result<(), VmExecutionBudgetError> {
        let instructions = self.0.instructions.fetch_add(1, Ordering::Relaxed) + 1;
        if self
            .0
            .max_instructions
            .is_some_and(|limit| instructions > limit)
        {
            return Err(VmExecutionBudgetError::InstructionLimitExceeded);
        }
        Ok(())
    }
    fn record_frame(&self) {
        if self.0.collect_metrics {
            self.0.frames.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn record_branch_transition(&self) {
        if self.0.collect_metrics {
            self.0.branch_transitions.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A single uninterrupted bytecode segment. Calls, returns and decoded
/// operations poll independently; cancellation and deadlines are sampled
/// at entry and every 256 instructions within a segment. A finite limit is
/// shared across concurrent executions: never reserve work ahead of use.
struct InstructionBatch<'a> {
    budget: &'a VmExecutionBudget,
    instructions: u16,
    branches: u16,
}

impl<'a> InstructionBatch<'a> {
    fn new(budget: &'a VmExecutionBudget) -> Self {
        Self {
            budget,
            instructions: 0,
            branches: 0,
        }
    }

    fn flush(&mut self) {
        if !self.budget.0.collect_metrics {
            self.instructions = 0;
            self.branches = 0;
            return;
        }
        if self.instructions != 0 && self.budget.0.max_instructions.is_none() {
            self.budget
                .0
                .instructions
                .fetch_add(u64::from(self.instructions), Ordering::Relaxed);
        }
        if self.branches != 0 {
            self.budget
                .0
                .branch_transitions
                .fetch_add(u64::from(self.branches), Ordering::Relaxed);
        }
        self.instructions = 0;
        self.branches = 0;
    }

    fn record_instruction(&mut self) -> Result<(), VmExecutionBudgetError> {
        if self.instructions == 256 {
            self.flush();
        }
        if self.instructions == 0 {
            self.budget.poll()?;
        }
        if self.budget.0.max_instructions.is_some() {
            self.budget.count_instruction()?;
        }
        self.instructions += 1;
        Ok(())
    }
}

impl Drop for InstructionBatch<'_> {
    fn drop(&mut self) {
        self.flush();
    }
}

pub use jai_jir::ctfe_global_symbol;
