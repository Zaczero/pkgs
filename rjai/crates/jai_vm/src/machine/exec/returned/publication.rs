//! Terminal reads of compile-time expressions. Selection is from the actual
//! returning entry, not a caller's projection or a reconstruction of its heap.

use std::collections::HashMap;
use std::ops::Range;

use jai_jir::CtfeResultUse;
use jai_memory::ReferenceOrigin;
use jai_semantic_model::{
    AggregateDef, AggregateKind, AllocationReferenceKey, LayoutFieldOrigin, LayoutFieldRole,
    LayoutId, LayoutStore, PrimitiveType, Type,
};

use super::*;
use crate::machine::WorkspaceIdentity;
use crate::machine::constants::{
    DataPointerSlot, DescriptorExtentError, builtin_descriptor_fields, descriptor_extent,
};
use crate::machine::decode::resolved;
use crate::machine::memory::representation_fault;

/// Detached publication. A rejected hook does not read any bindings. A
/// successful hook never reads its reason and stops at an unfilled Type.
pub enum PublishedResults {
    Values(Vec<PublishedConstant>),
    Rejected(Vec<u8>),
}

/// Physical values in declaration order. The source interner still owns
/// nominal types, procedure compatibility and literal-view identity. Neither
/// storage addresses nor projections of the executing machine escape here.
pub enum PublishedConstant {
    Scalar {
        bytes: [u8; 16],
        width: u8,
    },
    NonNullPointer,
    /// The original backing of a complete, unadjusted #modify input pointer.
    /// This grants no memory access and does not by itself identify a constant.
    InputPointer(jai_semantic_model::AllocationIdentity),
    Type(Option<Box<crate::RetainedTypeValue>>),
    Code(Option<Box<crate::PinnedCodeValue>>),
    Procedure(Option<Box<jai_jir::CertifiedDataReference>>),
    Text(Vec<u8>),
    CompilerBytes {
        symbol: String,
        offset: u64,
        count: u64,
    },
    Bytes(Vec<u8>),
    Strings(Arc<[Vec<u8>]>),
    Records(Vec<Box<[Self]>>),
    Struct(Box<[Self]>),
    Fixed(Box<[Self]>),
    Overlay,
    /// A typed void marker occupies a slot, but has no bytes to read.
    Marker,
    Unsupported,
}

impl RawReturn {
    /// Take only the detached result of the original terminal read. An
    /// ordinary raw return has no such result and cannot acquire one later.
    pub fn take_publication(&mut self) -> Option<PublishedResults> {
        self.publication.take().map(|value| *value)
    }

    pub(in crate::machine::exec) fn publish(
        values: Vec<Value>,
        machine: &mut Machine,
        run: &mut Run,
        call: CtfeResultUse,
    ) -> Result<Self, Fault> {
        // from_run transfers argument dependencies to the returned stack.
        // Save inert identities first, never a pointer or a copy of its payload.
        let mut inputs = jai_base::HashMap::default();
        if call == CtfeResultUse::Modify {
            for arg in &run.core().arguments {
                let value = arg.representation();
                for (reference, range, source, width) in value.reference_slices() {
                    if width == 8
                        && source.start == 0
                        && matches!(reference, ReferenceInterpretation::Storage(_))
                        && let Some((key, origin)) = storage_input(value, range.start)
                    {
                        inputs.insert(origin.clone(), key);
                    }
                }
            }
        }
        let raw = Self::from_run(values, run, machine);
        let frame = raw
            .image
            .frame
            .as_ref()
            .ok_or_else(|| Fault::new("compile-time return has no root frame"))?;
        if frame.product.body() != &run.entry
            || !Arc::ptr_eq(&frame.product.shared_image(), &run.inputs.shared_image())
        {
            return Err(Fault::new("compile-time return belongs to another entry"));
        }
        let mut reader = Reader {
            machine,
            layouts: LayoutStore::new(),
            workspace: run.inputs.workspace_identity(),
            inputs,
        };
        let raw = Arc::new(raw);
        let results = reader.results(&raw, call)?;
        // All temporary projections have been dropped. The result cannot
        // retain its own frame, even when it contains Type or Code values.
        let mut raw = Arc::try_unwrap(raw).expect("only the terminal read owns the return");
        raw.publication = Some(Box::new(results));
        Ok(raw)
    }
}

struct Reader<'a> {
    machine: &'a mut Machine,
    layouts: LayoutStore,
    workspace: Option<WorkspaceIdentity>,
    inputs: jai_base::HashMap<ReferenceOrigin, AllocationReferenceKey>,
}

type Value = Representation<ReferenceInterpretation>;

// Whole initialized storage pointers only. Require the exact issuance as
// well as the allocation lifetime, displacement and view bounds: a new
// reference to the same address is not a copy of the input.
fn storage_input(value: &Value, at: usize) -> Option<(AllocationReferenceKey, &ReferenceOrigin)> {
    let (ReferenceInterpretation::Storage(storage), origin) =
        value.complete_reference(at..at.checked_add(8)?).ok()??
    else {
        return None;
    };
    let bytes = value.initialized_array::<8>(at).ok()?;
    (*bytes == storage.address().to_le_bytes()).then(|| (storage.value_key(), origin))
}

fn exclude_references(value: &Value, range: Range<usize>) -> Result<(), Fault> {
    match value.reference(range).map_err(representation_fault)? {
        ReferenceObservation::Absent => Ok(()),
        _ => Err(Fault::new("returned scalar contains reference bytes")),
    }
}

// SAFETY requirement: only for initialized, synchronized, active data of the
// actual evaluation. Never an arbitrary retained representation or padding.
unsafe fn payload(value: &Value, range: Range<usize>) -> Result<&[u8], Fault> {
    exclude_references(value, range.clone())?;
    // SAFETY: caller supplies the native proof. The private lane check
    // remains mandatory. This does not promote or modify any backing facts.
    unsafe { value.typed_bytes(range) }.map_err(representation_fault)
}

struct Field<'a> {
    name: &'a str,
    ty: TypeId,
    range: Range<usize>,
    kind: FieldKind,
}

// Reuse each nested layout even in an empty table: expanding repeated
// inline structs into a tree can cost as much as materializing a whole row.
type RecordSchema<'a> = HashMap<LayoutId, Vec<Field<'a>>>;

enum FieldKind {
    Overlay,
    Inline,
    Marker,
    Number,
    Pointer,
    Procedure,
    Text,
    Record(LayoutId),
}

impl Reader<'_> {
    fn results(
        &mut self,
        raw: &Arc<RawReturn>,
        call: CtfeResultUse,
    ) -> Result<PublishedResults, Fault> {
        let first = match call {
            CtfeResultUse::Run => 0,
            CtfeResultUse::Modify => {
                // Sealing checked the whole hook signature. Do not even
                // project a slot on the inactive branch.
                let status = raw.projection(0)?;
                exclude_references(&status.value, 0..1)?;
                if status.bytes()? == [0] {
                    return self
                        .machine
                        .string_projection_bytes(&raw.projection(1)?)
                        .map(PublishedResults::Rejected);
                }
                2
            },
        };
        let mut values = Vec::with_capacity(raw.len() - first);
        for index in first..raw.len() {
            let value = raw
                .projection(index)
                .and_then(|projection| self.read(projection))
                .map_err(|mut error| {
                    if first == 0 {
                        error.message = format!("#run result {}: {}", index + 1, error.message);
                    }
                    error
                })?;
            let missing = matches!(value, PublishedConstant::Type(None));
            values.push(value);
            if missing {
                break;
            }
        }
        Ok(PublishedResults::Values(values))
    }

    fn read(&mut self, value: OwnedReadProjection) -> Result<PublishedConstant, Fault> {
        use PublishedConstant as Out;
        let image = value.image();
        let size = value.value.len();
        match resolved(&image, value.ty) {
            Some(Type::Primitive(PrimitiveType::Void)) => Self::marker(size),
            Some(Type::Primitive(PrimitiveType::Type)) => {
                Ok(Out::Type(value.type_value()?.map(Box::new)))
            },
            Some(Type::Primitive(PrimitiveType::Code)) => {
                Ok(Out::Code(value.code_value()?.map(Box::new)))
            },
            Some(Type::Primitive(PrimitiveType::String)) => {
                self.machine.string_projection_bytes(&value).map(Out::Text)
            },
            Some(Type::Procedure { .. }) => Self::procedure(&value, 0..size),
            Some(Type::Pointer { .. } | Type::RecursiveAlias { .. }) => {
                if value.bytes()? != [0; 8] {
                    if !self.inputs.is_empty()
                        && let Some((key, origin)) = storage_input(&value.value, 0)
                        && key.displacement == 0
                        && self.inputs.get(origin) == Some(&key)
                    {
                        return Ok(Out::InputPointer(key.allocation));
                    }
                    return Ok(Out::NonNullPointer);
                }
                exclude_references(&value.value, 0..size)?;
                Ok(Out::Scalar {
                    bytes: [0; 16],
                    width: 8,
                })
            },
            Some(Type::ArrayView { element }) => {
                let (_, count) = builtin_descriptor_fields(&image);
                exclude_references(&value.value, count..count + 8)?;
                // Preserve the established native text consumer. Record fields,
                // in contrast, must be backed by retained, bounded VM storage.
                match image.types.get(*element) {
                    Some(Type::Primitive(PrimitiveType::U8)) => {
                        let view = value.snapshot_view(&mut self.layouts)?;
                        if let Some(workspace) = self.workspace
                            && let Some((symbol, offset)) = view.compiler_data_target(workspace)?
                        {
                            return Ok(Out::CompilerBytes {
                                symbol,
                                offset,
                                count: view.len(),
                            });
                        }
                        if view.is_empty() {
                            return Ok(Out::Bytes(Vec::new()));
                        }
                        let data = view.data.as_ref().expect("validated nonempty byte view");
                        self.bytes(data, view.len()).map(Out::Bytes)
                    },
                    Some(Type::Primitive(PrimitiveType::String)) => {
                        let mut read = self.machine.prepare_string_array_read(value)?;
                        self.machine
                            .advance_string_array_read(&mut read)
                            .map(Out::Strings)
                    },
                    _ => self.records(&value, *element),
                }
            },
            Some(Type::FixedArray { element, length }) => {
                let stride = self.machine.size_of(&image, *element)?;
                let mut elements = Vec::new();
                elements
                    .try_reserve_exact(*length as usize)
                    .map_err(|e| Fault::new(format!("cannot allocate returned elements: {e}")))?;
                let parent = Arc::new(value.clone());
                for i in 0..*length {
                    let range = (i * stride) as usize..((i + 1) * stride) as usize;
                    elements.push(self.read(Self::inline(&parent, *element, range)?)?);
                }
                Ok(Out::Fixed(elements.into_boxed_slice()))
            },
            Some(Type::Aggregate { definition, .. }) => {
                let def = image
                    .semantic
                    .and_then(|s| s.get_aggregate(*definition))
                    .ok_or_else(|| Fault::new("returned aggregate is not certified"))?;
                match def.key.kind {
                    AggregateKind::Enum | AggregateKind::EnumFlags => {
                        Self::number(&value.value, 0..size)
                    },
                    AggregateKind::Struct => {
                        let layout = self.layout(&image, value.ty)?;
                        let fields = self.fields(&image, layout, def, None)?;
                        let parent = Arc::new(value.clone());
                        let elements = fields
                            .into_iter()
                            .map(|field| match field.kind {
                                FieldKind::Overlay => Ok(Out::Overlay),
                                _ => self.read(Self::inline(&parent, field.ty, field.range)?),
                            })
                            .collect::<Result<_, _>>()?;
                        Ok(Out::Struct(elements))
                    },
                    _ => Ok(Out::Unsupported),
                }
            },
            Some(Type::Primitive(p)) if numeric(*p, &image) => Self::number(&value.value, 0..size),
            _ => Ok(Out::Unsupported),
        }
    }

    fn marker(size: usize) -> Result<PublishedConstant, Fault> {
        if size != 0 {
            return Err(Fault::new(
                "returned void marker has a nonempty representation",
            ));
        }
        Ok(PublishedConstant::Marker)
    }

    fn inline(
        parent: &Arc<OwnedReadProjection>,
        ty: TypeId,
        range: Range<usize>,
    ) -> Result<OwnedReadProjection, Fault> {
        Ok(OwnedReadProjection {
            value: Arc::new(parent.value.project(range).map_err(representation_fault)?),
            image: Arc::clone(&parent.image),
            memory: parent.memory.clone(),
            ty,
            machine: parent.machine,
            source: Arc::new(ProjectionSource::Normalized {
                original: Arc::clone(parent),
            }),
        })
    }

    fn layout(&mut self, image: &Image<'_>, ty: TypeId) -> Result<LayoutId, Fault> {
        self.layouts
            .layout_of(image.types, image.aggregates, ty, image.target)
            .map_err(Fault::layout)
    }

    fn fields<'a>(
        &self,
        image: &Image<'a>,
        id: LayoutId,
        def: &'a AggregateDef,
        mut table: Option<&mut RecordSchema<'a>>,
    ) -> Result<Vec<Field<'a>>, Fault> {
        let layout = self.layouts.get(id).expect("computed struct layout");
        if table.is_some() && (layout.size == 0 || !def.has_independent_struct_field_storage()) {
            return Err(Fault::new(format!(
                "unsupported #run record type {}",
                def.key.qualified_name
            )));
        }
        let members = def
            .field_records()
            .map_err(|error| Fault::new(error.to_string()))?;
        if members.len() != layout.fields.len() {
            return Err(Fault::new(
                "returned record has no matching certified layout",
            ));
        }
        let mut fields = Vec::with_capacity(layout.fields.len());
        for (member, field) in members.iter().zip(&layout.fields) {
            let child = self.layouts.get(field.layout).expect("field layout");
            let ty = member
                .ty()
                .ok_or_else(|| Fault::new("missing certified result member"))?;
            if field.origin != LayoutFieldOrigin::Member(member.identity())
                || image.semantic.and_then(|s| s.get_type(ty)).is_none()
            {
                return Err(Fault::new("returned field is outside its certified layout"));
            }
            let end = field
                .offset
                .checked_add(child.size)
                .filter(|end| *end <= layout.size)
                .ok_or_else(|| Fault::new("record field exceeds element"))?;
            let name = member.name();
            let kind = if let Some(schema) = table.as_deref_mut() {
                let unsupported = || {
                    Fault::new(format!(
                        "unsupported #run record field {name} in {}",
                        def.key.qualified_name
                    ))
                };
                match resolved(image, ty) {
                    Some(Type::Primitive(PrimitiveType::Void)) => FieldKind::Marker,
                    Some(Type::Primitive(PrimitiveType::String)) => FieldKind::Text,
                    Some(Type::Primitive(p)) if numeric(*p, image) => FieldKind::Number,
                    Some(Type::Aggregate { definition, .. }) => {
                        let nested = image
                            .semantic
                            .and_then(|s| s.get_aggregate(*definition))
                            .ok_or_else(unsupported)?;
                        match nested.key.kind {
                            AggregateKind::Enum | AggregateKind::EnumFlags => FieldKind::Number,
                            AggregateKind::Struct => {
                                if !schema.contains_key(&field.layout) {
                                    let fields =
                                        self.fields(image, field.layout, nested, Some(schema))?;
                                    schema.insert(field.layout, fields);
                                }
                                FieldKind::Record(field.layout)
                            },
                            _ => return Err(unsupported()),
                        }
                    },
                    Some(Type::Pointer { .. } | Type::RecursiveAlias { .. }) => FieldKind::Pointer,
                    Some(Type::Procedure { .. }) => FieldKind::Procedure,
                    _ => return Err(unsupported()),
                }
            } else {
                match field.role {
                    LayoutFieldRole::Physical { .. } => FieldKind::Inline,
                    LayoutFieldRole::OverlayAlias { .. } => FieldKind::Overlay,
                }
            };
            fields.push(Field {
                name,
                ty,
                range: field.offset as usize..end as usize,
                kind,
            });
        }
        Ok(fields)
    }

    fn records(
        &mut self,
        value: &OwnedReadProjection,
        element: TypeId,
    ) -> Result<PublishedConstant, Fault> {
        let image = value.image();
        let Some(Type::Aggregate { definition, .. }) = resolved(&image, element) else {
            return Ok(PublishedConstant::Unsupported);
        };
        let def = image
            .semantic
            .and_then(|s| s.get_aggregate(*definition))
            .ok_or_else(|| Fault::new("returned record is not certified"))?;
        // Validate even an empty view; an unsupported field cannot become a
        // valid constant type merely because no row happened to be present.
        let layout = self.layout(&image, element)?;
        let mut schema = RecordSchema::new();
        let fields = self.fields(&image, layout, def, Some(&mut schema))?;
        let array = value.snapshot_view(&mut self.layouts)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(array.len() as usize)
            .map_err(|e| Fault::new(format!("cannot allocate returned records: {e}")))?;
        for i in 0..array.len() {
            let row = array.element(i)?.expect("validated record index");
            let cells = self.record(&row, 0, &fields, &schema).map_err(|mut e| {
                e.message = format!("record {i} {}", e.message);
                e
            })?;
            rows.push(cells);
        }
        Ok(PublishedConstant::Records(rows))
    }

    // Keep references relative to the original row. Every child range was
    // checked against its enclosing layout; never read struct padding or
    // switch to ordinary result semantics for a nested string or pointer.
    fn record(
        &self,
        row: &OwnedReadProjection,
        base: usize,
        fields: &[Field<'_>],
        schema: &RecordSchema<'_>,
    ) -> Result<Box<[PublishedConstant]>, Fault> {
        fields
            .iter()
            .map(|field| {
                let r = base + field.range.start..base + field.range.end;
                let result = match field.kind {
                    FieldKind::Marker => Self::marker(r.len()),
                    FieldKind::Number => Self::number(&row.value, r),
                    FieldKind::Text => self.field_text(row, r),
                    FieldKind::Procedure => Self::procedure(row, r),
                    FieldKind::Pointer => Self::null_pointer(&row.value, r),
                    FieldKind::Record(id) => self
                        .record(row, r.start, &schema[&id], schema)
                        .map(PublishedConstant::Struct),
                    FieldKind::Inline | FieldKind::Overlay => {
                        unreachable!("checked table schema")
                    },
                };
                result.map_err(|mut e| {
                    e.message = format!("field `{}`: {}", field.name, e.message);
                    e
                })
            })
            .collect()
    }

    fn field_text(
        &self,
        row: &OwnedReadProjection,
        range: Range<usize>,
    ) -> Result<PublishedConstant, Fault> {
        let (data, count) = builtin_descriptor_fields(&row.image());
        let count = range.start + count;
        exclude_references(&row.value, count..count + 8)?;
        let count =
            descriptor_extent(&row.value, count).map_err(DescriptorExtentError::into_fault)?;
        if count == 0 {
            return Ok(PublishedConstant::Text(Vec::new()));
        }
        let storage = DataPointerSlot::decode(&row.value, range.start + data)?
            .storage()
            .ok_or_else(|| Fault::new("returned descriptor lacks retained backing"))?;
        array_view::check_parent(storage, count, 1, count)?;
        self.bytes(storage, count).map(PublishedConstant::Text)
    }

    fn bytes(&self, storage: &StorageReference, count: u64) -> Result<Vec<u8>, Fault> {
        let value = self
            .machine
            .memory
            .domain()
            .read_reference(storage, count)?;
        // SAFETY: this is the terminal source read of an active string or
        // []u8, not a descriptor copy. The producer owes exactly `count`
        // initialized, synchronized bytes; read_reference just checked the
        // original storage and lifetime. No capacity or padding is selected.
        Ok(unsafe { payload(&value, 0..value.len()) }?.to_vec())
    }

    fn procedure(
        value: &OwnedReadProjection,
        range: Range<usize>,
    ) -> Result<PublishedConstant, Fault> {
        if let Some(reference) = value.procedure_reference_at(range.start as u64)? {
            return Ok(PublishedConstant::Procedure(Some(Box::new(reference))));
        }
        if value
            .value
            .initialized_bytes(range.clone())
            .map_err(representation_fault)?
            != [0; 8]
        {
            return Err(Fault::new(
                "non-null procedure result has no certified body",
            ));
        }
        exclude_references(&value.value, range)?;
        Ok(PublishedConstant::Procedure(None))
    }

    fn null_pointer(value: &Value, range: Range<usize>) -> Result<PublishedConstant, Fault> {
        exclude_references(value, range.clone())?;
        if value
            .initialized_bytes(range)
            .map_err(representation_fault)?
            != [0; 8]
        {
            return Err(Fault::new(
                "cannot use a compile-time address as a constant",
            ));
        }
        Ok(PublishedConstant::Scalar {
            bytes: [0; 16],
            width: 8,
        })
    }

    fn number(value: &Value, range: Range<usize>) -> Result<PublishedConstant, Fault> {
        let mut bytes = [0; 16];
        let dst = bytes
            .get_mut(..range.len())
            .ok_or_else(|| Fault::new("unsupported scalar width"))?;
        // SAFETY: terminal access to exactly one physical scalar selected
        // by the original result signature or an admitted field of its row.
        // Just as for Op::Load, the source producer guarantees synchronized
        // initialization of these native data lanes, never adjacent padding.
        dst.copy_from_slice(unsafe { payload(value, range.clone()) }?);
        Ok(PublishedConstant::Scalar {
            bytes,
            width: range.len() as u8,
        })
    }
}

fn numeric(p: PrimitiveType, image: &Image<'_>) -> bool {
    p.integer_representation(image.target).is_some()
        || matches!(
            p,
            PrimitiveType::Bool | PrimitiveType::F32 | PrimitiveType::F64
        )
}
