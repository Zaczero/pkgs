//! Host values to and from Jai values in machine memory, laid out by type.
//!
//! Going out, a value is an [`Answer`] written by the destination type's
//! layout: records by field name, lists as views or `[..]` the program owns,
//! text as `string`, and an enum member named by its text. A record naming a
//! field its type does not declare faults rather than dropping the value. A
//! compiler-API struct whose field names are its Jai declaration's (the
//! schema-generated `Build_Options`) is described by its own `Serialize`.
//! Coming in, [`Reader`] is a serde deserializer over a Jai value, driven by
//! the Rust type: a `Vec<u8>` reads a `string` as bytes, and an enum reads its
//! member's name.

use std::rc::Rc;
use std::sync::Arc;

use jai_memory::Representation;
use jai_semantic_model::{ConstantValue, PrimitiveType, Type, TypeId, TypeInfoId};
use serde::de::{self, IntoDeserializer};
use serde::{Serialize, forward_to_deserialize_any, ser};

use super::decode::{Kind, resolved};
use super::{ExecutionInputs, Fault, Image, Machine, Program, ReferenceInterpretation};
use crate::CodeValue;

/// Incremental names from an actual retained string array. Descriptor reads and
/// completed strings survive a later readiness interruption in the same world.
pub struct StringArrayRead {
    original: super::OwnedReadProjection,
    array: ArrayRead,
    progress: StringArrayReadProgress,
}

enum StringArrayReadProgress {
    Reading {
        current: Option<super::ExecutionArgument>,
        names: Vec<Vec<u8>>,
    },
    Complete(Arc<[Vec<u8>]>),
}

struct ArrayRead {
    element: TypeId,
    stride: usize,
    count: usize,
    backing: ArrayReadBacking,
}

enum ArrayReadBacking {
    Inline,
    Pointer { offset: usize },
}

/// A host value before it has a layout.
pub(super) enum Answer {
    Int(i128),
    Float(f64),
    Text(Vec<u8>),
    Code(Option<CodeValue>),
    CodeReference(super::OwnedCodeReference),
    TypeInfo(Option<TypeInfoId>),
    /// A session descriptor validated against the issuing image and memory world.
    IssuedTypeInfo(Box<super::WorkspaceDescriptor>),
    Pointer(super::memory::StorageReference),
    DataView {
        pointer: super::memory::StorageReference,
        count: u64,
    },
    List(Vec<Answer>),
    /// Fields by name; the rest of the record stays zero.
    Record(Vec<(&'static str, Answer)>),
    Allocation(super::AllocationValue),
}

pub(super) fn record<const N: usize>(fields: [(&'static str, Answer); N]) -> Answer {
    Answer::Record(fields.into())
}

impl Answer {
    /// `value` as its own `Serialize` describes it.
    pub(super) fn describe(value: &impl Serialize) -> Result<Self, Fault> {
        value
            .serialize(Describe)
            .map_err(|error| Fault::new(format!("cannot describe a compiler value: {}", error.0)))
    }
}

pub(super) fn text_count(
    value: &Representation<ReferenceInterpretation>,
    offset: usize,
) -> Result<usize, Fault> {
    let count = super::constants::descriptor_extent(value, offset)
        .map_err(crate::machine::constants::DescriptorExtentError::into_fault)?;
    usize::try_from(count).map_err(|_| Fault::new("string byte count exceeds the host extent"))
}

/// A bounded field in a still-private answer. Edits update the enclosing
/// representation's reference fragments without copying the field out and back.
pub(super) struct AnswerSlot<'a> {
    out: &'a mut Representation<ReferenceInterpretation>,
    start: usize,
    size: usize,
}

impl<'a> AnswerSlot<'a> {
    pub(super) fn whole(out: &'a mut Representation<ReferenceInterpretation>) -> Self {
        Self {
            start: 0,
            size: out.len(),
            out,
        }
    }

    fn range(&self, offset: usize, size: usize) -> Result<std::ops::Range<usize>, Fault> {
        if offset > self.size || size > self.size - offset {
            return Err(Fault::new("Compiler answer exceeds its destination field"));
        }
        let start = self.start + offset;
        Ok(start..start + size)
    }

    pub(super) fn field(&mut self, offset: usize, size: usize) -> Result<AnswerSlot<'_>, Fault> {
        let start = self.range(offset, size)?.start;
        Ok(AnswerSlot {
            out: self.out,
            start,
            size,
        })
    }

    fn write(&mut self, offset: usize, bytes: &[u8]) -> Result<(), Fault> {
        let range = self.range(offset, bytes.len())?;
        drop(
            self.out
                .write_initialized(range, bytes)
                .map_err(|error| Fault::new(error.to_string()))?,
        );
        Ok(())
    }

    fn reference(
        &mut self,
        offset: usize,
        bits: &[u8; 8],
        reference: ReferenceInterpretation,
    ) -> Result<(), Fault> {
        let range = self.range(offset, 8)?;
        drop(
            self.out
                .write_reference(range, bits, reference)
                .map_err(|refused| Fault::new(refused.error.to_string()))?,
        );
        Ok(())
    }

    fn copy(
        &mut self,
        offset: usize,
        value: &Representation<ReferenceInterpretation>,
        size: usize,
    ) -> Result<(), Fault> {
        let range = self.range(offset, size)?;
        drop(
            self.out
                .replace(range, value, 0..size)
                .map_err(|error| Fault::new(error.to_string()))?,
        );
        Ok(())
    }
}

enum AnswerKind {
    Ordinary,
    Message(Option<AllocatorTemplate>),
}

/// The ordinary Preload allocator has a procedure and plain data. Resolve it
/// once per message, but issue a fresh procedure reference for each descriptor:
/// fragments of independently constructed references must not recombine.
struct AllocatorTemplate {
    procedure: ReferenceInterpretation,
    bits: [u8; 8],
    data: [u8; 8],
}

impl AllocatorTemplate {
    fn from_value(value: &Representation<ReferenceInterpretation>) -> Option<Self> {
        use jai_memory::ReferenceObservation::Complete;
        if value.len() != 16 || value.has_foreign_origin(0..16).ok()? {
            return None;
        }
        let Complete(procedure @ ReferenceInterpretation::Procedure(_)) =
            value.reference(0..8).ok()?
        else {
            return None;
        };
        Some(Self {
            procedure: procedure.clone(),
            bits: *value.initialized_array(0).ok()?,
            data: value.plain_bytes(8..16).ok()??.try_into().ok()?,
        })
    }
}

impl Machine {
    /// Prepare a fixed, view or resizable string array without entering guest
    /// code. The original projection supplies target, world and backing custody.
    pub fn prepare_string_array_read(
        &mut self,
        original: super::OwnedReadProjection,
    ) -> Result<StringArrayRead, Fault> {
        if !original.belongs_to(self) {
            return Err(Fault::new(
                "string array belongs to another execution world",
            ));
        }
        let image = original.image();
        let element = match resolved(&image, original.ty()) {
            Some(
                Type::FixedArray { element, .. }
                | Type::ArrayView { element }
                | Type::ResizableArray { element },
            ) => *element,
            _ => return Err(Fault::compiler_input("expected an array of strings")),
        };
        if !matches!(
            resolved(&image, element),
            Some(Type::Primitive(PrimitiveType::String))
        ) {
            return Err(Fault::compiler_input("expected an array of strings"));
        }
        let array = self.array_read(&image, original.ty(), original.representation())?;
        Ok(StringArrayRead {
            original,
            array,
            progress: StringArrayReadProgress::Reading {
                current: None,
                names: Vec::new(),
            },
        })
    }

    /// Observe each original element and string once. A fault retains the same
    /// current descriptor and completed prefix; successful reobservation is shared.
    pub fn advance_string_array_read(
        &mut self,
        read: &mut StringArrayRead,
    ) -> Result<Arc<[Vec<u8>]>, Fault> {
        if !read.original.belongs_to(self) {
            return Err(Fault::new(
                "string array belongs to another execution world",
            ));
        }
        let image = read.original.image();
        match &mut read.progress {
            StringArrayReadProgress::Complete(names) => Ok(Arc::clone(names)),
            StringArrayReadProgress::Reading { current, names } => {
                while names.len() < read.array.count {
                    if current.is_none() {
                        let descriptor = self.array_read_element(
                            &image,
                            read.original.representation(),
                            &read.array,
                            names.len(),
                        )?;
                        // Keep the observed lanes under the existing immutable
                        // world/storage owner while source readiness advances.
                        *current = Some(super::ExecutionArgument::encoded(descriptor, self));
                    }
                    let bytes = self.read_text_representation(
                        &image,
                        read.array.element,
                        current.as_ref().expect("selected element").representation(),
                    )?;
                    names.push(bytes);
                    *current = None;
                }
                let names: Arc<[Vec<u8>]> = Arc::from(std::mem::take(names));
                read.progress = StringArrayReadProgress::Complete(Arc::clone(&names));
                Ok(names)
            },
        }
    }

    fn array_read(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<ArrayRead, Fault> {
        let (element, count, backing) = match resolved(image, ty) {
            Some(Type::FixedArray { element, length }) => (
                *element,
                usize::try_from(*length)
                    .map_err(|_| Fault::new("array length exceeds the host extent"))?,
                ArrayReadBacking::Inline,
            ),
            Some(Type::ArrayView { element } | Type::ResizableArray { element }) => {
                let (data, count) = self.descriptor_fields(image, ty)?;
                let count = super::constants::descriptor_extent(value, count)
                    .map_err(crate::machine::constants::DescriptorExtentError::into_fault)?;
                let count = usize::try_from(count)
                    .map_err(|_| Fault::new("array count exceeds the host extent"))?;
                (*element, count, ArrayReadBacking::Pointer { offset: data })
            },
            other => return Err(Fault::new(format!("expected a list, found {other:?}"))),
        };
        let stride = usize::try_from(self.size_of(image, element)?)
            .map_err(|_| Fault::new("array stride exceeds the host extent"))?;
        Ok(ArrayRead {
            element,
            stride,
            count,
            backing,
        })
    }

    fn array_read_element(
        &mut self,
        image: &Image<'_>,
        value: &Representation<ReferenceInterpretation>,
        array: &ArrayRead,
        index: usize,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let offset = index
            .checked_mul(array.stride)
            .ok_or_else(|| Fault::new("array element offset overflows"))?;
        match array.backing {
            ArrayReadBacking::Inline => {
                let end = offset
                    .checked_add(array.stride)
                    .ok_or_else(|| Fault::new("array element extent overflows"))?;
                value
                    .project(offset..end)
                    .map_err(|error| Fault::new(error.to_string()))
            },
            ArrayReadBacking::Pointer { offset: data } => {
                // Read through the issued reference, not a recycled numeric address.
                let mut item =
                    self.pointer_payload(value, data, offset as u64, array.stride as u64)?;
                // SAFETY: this is that exact element under the descriptor's
                // existing typed native-value contract.
                unsafe {
                    super::foreign_values::mark_foreign_data_fields(
                        image,
                        array.element,
                        &mut item,
                    )?;
                }
                Ok(item)
            },
        }
    }

    /// Encode the selected Preload allocator by value. Its outer record never
    /// needs a guest address; interning it would pin one block per reply.
    fn reply_allocator(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
    ) -> Result<Representation<ReferenceInterpretation>, Fault> {
        let service = program.service_product();
        let service_image = service.as_ref().map(|product| product.image());
        let allocator_image = if image.semantic.is_some() {
            *image
        } else {
            service_image
                .ok_or_else(|| Fault::new("Compiler reply has no authenticated program image"))?
        };
        let semantic = allocator_image
            .semantic
            .ok_or_else(|| Fault::new("Compiler reply has no authenticated program image"))?;
        let allocator = semantic
            .default_allocator()
            .ok_or_else(|| Fault::new("Compiler reply has no selected default allocator"))?;
        let Some(ConstantValue::Aggregate { fields, .. }) =
            semantic.get_constant(allocator.value())
        else {
            return Err(Fault::new("Compiler reply allocator is not an aggregate"));
        };
        let procedure = fields
            .iter()
            .find(|(name, _)| name.as_deref() == Some("proc"))
            .or_else(|| fields.first().filter(|(name, _)| name.is_none()))
            .map(|(_, value)| *value)
            .ok_or_else(|| Fault::new("Compiler reply allocator has no procedure"))?;
        let Some(ConstantValue::Procedure { callable, .. }) = semantic.get_constant(procedure)
        else {
            return Err(Fault::new(
                "Compiler reply allocator procedure is unavailable",
            ));
        };
        let product = program
            .data_callable_product(callable)
            .filter(|product| product.incarnation() == program.incarnation())
            .ok_or_else(|| Fault::new("Compiler reply allocator belongs to another program"))?;
        self.encoded_constant(
            &mut super::Registers::default(),
            &allocator_image,
            super::constants::ConstantInputs::Captured(&product),
            allocator.value(),
            allocator.ty(),
        )
    }

    /// Encode an owner-bound semantic Type as Jai's ordinary public Type pointer.
    pub fn owned_type_argument(
        &mut self,
        image: &Image<'_>,
        program: &Rc<dyn ExecutionInputs>,
        storage_type: TypeId,
        value: &crate::OwnedTypeValue,
    ) -> Result<super::ExecutionArgument, Fault> {
        if !matches!(
            resolved(image, storage_type),
            Some(Type::Primitive(PrimitiveType::Type))
        ) || image.target.pointer_size() != 8
        {
            return Err(Fault::new(
                "an owned Type value requires the certified 64-bit Type storage type",
            ));
        }
        if !value.target().same_semantics(image.target) {
            return Err(Fault::new(
                "a Type value's Type_Info belongs to a different target",
            ));
        }
        let Some((universe, storage_type)) = image.storage_typing_for(&**program, storage_type)
        else {
            return Err(Fault::new(
                "owned Type storage has no matching certified semantic identity",
            ));
        };
        let address = self.owned_type_info_address(&**program, value)?;
        let reference = self
            .memory
            .storage_reference(address)
            .ok_or_else(|| Fault::new("the owned Type_Info root has no allocation owner"))?;
        let representation = reference.pointer_representation();
        Ok(super::ExecutionArgument::encoded_typed(
            representation,
            self,
            universe,
            storage_type,
        ))
    }

    /// Keep reference and initialization facts through every projected field;
    /// the reader observes only the leaves requested by the host type.
    pub(super) fn deserialize_value<T: serde::de::DeserializeOwned>(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        value: Representation<ReferenceInterpretation>,
    ) -> Result<T, Fault> {
        T::deserialize(self.reader(image, ty, value)).map_err(|error| Fault::new(error.0))
    }

    #[cfg(test)]
    pub(super) fn decode_serde<T: serde::de::DeserializeOwned>(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        bytes: &[u8],
    ) -> Result<T, Fault> {
        let value =
            Representation::initialized(bytes).map_err(|error| Fault::new(error.to_string()))?;
        self.deserialize_value(image, ty, value)
    }

    /// One output effect per call, including an entire typed string pack.
    /// Resolve all descriptors before publishing any part of the message.
    pub(super) fn output_text(
        &mut self,
        image: &Image<'_>,
        slots: &super::exec::SlotWindow<'_>,
        arguments: &[(super::decode::Slot, TypeId)],
    ) -> Result<Vec<u8>, Fault> {
        if let &[(slot, ty)] = arguments
            && let Some(Type::ArrayView { element }) = resolved(image, ty)
            && is_string(image, *element)
        {
            let view = slots.representation(slot, self.size_of(image, ty)? as usize)?;
            let array = self.array_read(image, ty, &view)?;
            let mut output = Vec::new();
            for i in 0..array.count {
                let text = self.array_read_element(image, &view, &array, i)?;
                let bytes = self.read_text_representation(image, array.element, &text)?;
                output.extend_from_slice(&bytes);
            }
            return Ok(output);
        }
        let value = |machine: &mut Self, &(slot, ty): &(super::decode::Slot, TypeId)| {
            let text = slots.representation(slot, machine.size_of(image, ty)? as usize)?;
            machine.read_text_representation(image, ty, &text)
        };
        if let [format, text] = arguments
            && value(self, format)? == b"%s"
        {
            return value(self, text);
        }
        Err(Fault::new(
            "compile-time output takes a string pack or `%s` and one string",
        ))
    }

    /// Project the descriptor, not just its bytes: issued pointers must still
    /// name their original allocation when the host reads the text.
    pub(super) fn read_text_operand(
        &mut self,
        image: &Image<'_>,
        slots: &super::exec::SlotWindow<'_>,
        (slot, ty, size): super::workspace::Operand,
    ) -> Result<Vec<u8>, Fault> {
        let value = slots.representation(slot, size as usize)?;
        self.read_text_representation(image, ty, &value)
    }

    #[cfg(test)]
    pub(super) fn decode_text(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        bytes: &[u8],
    ) -> Result<Vec<u8>, Fault> {
        let value =
            Representation::initialized(bytes).map_err(|error| Fault::new(error.to_string()))?;
        self.read_text_representation(image, ty, &value)
    }

    /// Read a retained descriptor through the same memory owner while keeping
    /// reflection/global-input interruptions typed for the requesting consumer.
    pub(super) fn read_text_representation(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        value: &Representation<ReferenceInterpretation>,
    ) -> Result<Vec<u8>, Fault> {
        let (data, count) = self.descriptor_fields(image, ty)?;
        super::constants::DataPointerSlot::decode(value, data)?
            .text(self, text_count(value, count)?)
    }

    #[cfg(test)]
    pub(super) fn decode_int(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        bytes: &[u8],
    ) -> Result<i128, Fault> {
        let value =
            Representation::initialized(bytes).map_err(|error| Fault::new(error.to_string()))?;
        self.reader(image, ty, value)
            .integer()
            .map_err(|error| Fault::new(error.0))
    }

    fn reader<'m, 'i, 'a>(
        &'m mut self,
        image: &'i Image<'a>,
        ty: TypeId,
        value: Representation<ReferenceInterpretation>,
    ) -> Reader<'m, 'i, 'a> {
        Reader {
            machine: self,
            image,
            ty,
            value,
            path: aggregate_name(image, ty).unwrap_or("").to_owned(),
        }
    }

    pub(super) fn encode_answer(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
        answer: Answer,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.encode_answer_field(image, program, ty, answer, AnswerSlot::whole(out))
    }

    pub(super) fn encode_answer_field(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
        answer: Answer,
        out: AnswerSlot<'_>,
    ) -> Result<(), Fault> {
        self.encode_answer_inner(image, program, ty, answer, out, &mut AnswerKind::Ordinary)
    }

    /// Encode a compiler message with its allocator-backed resizable lists.
    pub(super) fn encode_message_answer(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
        answer: Answer,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.encode_answer_inner(
            image,
            program,
            ty,
            answer,
            AnswerSlot::whole(out),
            &mut AnswerKind::Message(None),
        )
    }

    fn encode_answer_inner(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
        answer: Answer,
        mut out: AnswerSlot<'_>,
        kind: &mut AnswerKind,
    ) -> Result<(), Fault> {
        match answer {
            Answer::Allocation(allocation) => {
                if !matches!(resolved(image, ty), Some(Type::Pointer { .. })) || out.size != 8 {
                    return Err(Fault::new(
                        "an issued message allocation requires an 8-byte pointer field",
                    ));
                }
                out.copy(0, &allocation.into_representation(), 8)?;
            },
            Answer::Pointer(pointer) => {
                if !matches!(resolved(image, ty), Some(Type::Pointer { .. })) || out.size != 8 {
                    return Err(Fault::new(
                        "Compiler pointer result has a non-pointer destination",
                    ));
                }
                out.reference(
                    0,
                    &pointer.address().to_le_bytes(),
                    ReferenceInterpretation::Storage(pointer),
                )?;
            },
            Answer::DataView { pointer, count } => {
                let Some(Type::ArrayView { element }) = resolved(image, ty) else {
                    return Err(Fault::new("Compiler data result must be a byte view"));
                };
                if !matches!(
                    resolved(image, *element),
                    Some(Type::Primitive(PrimitiveType::U8))
                ) {
                    return Err(Fault::new("Compiler data result must contain u8"));
                }
                let (data_offset, count_offset) = self.descriptor_fields(image, ty)?;
                out.reference(
                    data_offset,
                    &pointer.address().to_le_bytes(),
                    ReferenceInterpretation::Storage(pointer),
                )?;
                out.write(count_offset, &count.to_le_bytes())?;
            },
            Answer::Int(value) => {
                let size = out.size.min(16);
                out.write(0, &value.to_le_bytes()[..size])?;
            },
            Answer::Float(value) => match out.size {
                4 => out.write(0, &(value as f32).to_le_bytes())?,
                _ => out.write(0, &value.to_le_bytes())?,
            },
            Answer::Code(None) => out.write(0, &0_u64.to_le_bytes())?,
            Answer::Code(Some(_)) | Answer::CodeReference(_) => {
                // The Code codec can replace its entire destination.
                let mut value = out
                    .out
                    .project(out.range(0, out.size)?)
                    .map_err(|error| Fault::new(error.to_string()))?;
                match answer {
                    Answer::Code(Some(code)) => {
                        self.encode_code_in_image(image, code, program, &mut value)?
                    },
                    Answer::CodeReference(reference)
                        if matches!(reference.value(), crate::CodeValue::Node(_)) =>
                    {
                        self.encode_code_node_reference(image, program, reference, &mut value)?
                    },
                    Answer::CodeReference(reference) => {
                        self.encode_code_reference(reference, &mut value)?
                    },
                    _ => unreachable!(),
                }
                out.copy(0, &value, out.size)?;
            },
            Answer::IssuedTypeInfo(value) => out.copy(0, value.representation(), 8)?,
            // A record is named by the type it describes, which is how one
            // the executing owner did not make is found.
            Answer::TypeInfo(id) => {
                let placement = match id {
                    None => {
                        out.write(0, &0_u64.to_le_bytes())?;
                        return Ok(());
                    },
                    Some(id) if crate::is_type_info_image_id(id) => {
                        self.published_type_info_placement(program, id)?
                    },
                    Some(id) => {
                        let described =
                            self.recorded_type(image, program, id).ok_or_else(|| {
                                Fault::new(format!("Type_Info {id} describes no known type"))
                            })?;
                        self.type_info_placement(image, program, described)?
                    },
                };
                out.reference(
                    0,
                    &placement.address().to_le_bytes(),
                    placement.interpretation(super::ReflectionReferenceKind::TypeInfo),
                )?;
            },
            Answer::Text(text) if enum_members(image, ty).is_some() => {
                let name = String::from_utf8_lossy(&text);
                let value = enum_members(image, ty)
                    .into_iter()
                    .flatten()
                    .find(|(member, _)| *member == name)
                    .map(|(_, value)| value)
                    .ok_or_else(|| {
                        let enum_name = aggregate_name(image, ty).unwrap_or("enum");
                        Fault::new(format!("enum `{enum_name}` has no member `{name}`"))
                    })?;
                let size = out.size.min(16);
                out.write(0, &value.to_le_bytes()[..size])?;
            },
            Answer::Text(text) => self.encode_text_slot(image, ty, &text, out, None)?,
            // A byte list going into a `string`: serde's form of `Vec<u8>`.
            Answer::List(items) if is_string(image, ty) => {
                let text = items
                    .into_iter()
                    .map(|item| match item {
                        Answer::Int(byte) => Ok(byte as u8),
                        _ => Err(Fault::new("a string built from a list holds only bytes")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                self.encode_text_slot(image, ty, &text, out, None)?;
            },
            Answer::List(items) => {
                match resolved(image, ty) {
                    Some(Type::FixedArray { element, length }) => {
                        let expected = usize::try_from(*length)
                            .map_err(|_| Fault::new("fixed array extent does not fit this host"))?;
                        if items.len() != expected {
                            return Err(Fault::new(format!(
                                "fixed array requires {expected} elements, not {}",
                                items.len()
                            )));
                        }
                        let stride = self.size_of(image, *element)? as usize;
                        let size = stride
                            .checked_mul(expected)
                            .ok_or_else(|| Fault::new("fixed array extent overflows"))?;
                        if out.size != size {
                            return Err(Fault::new(
                                "fixed array storage does not match its declared extent",
                            ));
                        }
                        let mut encoded = jai_memory::Representation::zeroed(size)
                            .map_err(|error| Fault::new(error.to_string()))?;
                        let mut array = AnswerSlot::whole(&mut encoded);
                        for (index, item) in items.into_iter().enumerate() {
                            self.encode_answer_inner(
                                image,
                                program,
                                *element,
                                item,
                                array.field(index * stride, stride)?,
                                kind,
                            )?;
                        }
                        out.copy(0, &encoded, size)?;
                    },
                    Some(Type::ArrayView { element } | Type::ResizableArray { element }) => {
                        // Compiler reply lists use the selected
                        // Preload allocator, independently of the caller's
                        // mutable context allocator.
                        let resizable =
                            matches!(resolved(image, ty), Some(Type::ResizableArray { .. }));
                        let mut custom = None;
                        if resizable
                            && let AnswerKind::Message(template) = kind
                            && template.is_none()
                        {
                            let value = self.reply_allocator(image, program)?;
                            *template = AllocatorTemplate::from_value(&value);
                            if template.is_none() {
                                // Nonstandard allocator data may itself carry references.
                                custom = Some(value);
                            }
                        }
                        let stride = self.size_of(image, *element)?;
                        let count = items.len() as u64;
                        let allocation = if count == 0 {
                            None
                        } else {
                            Some(self.allocate_reply_storage(
                                stride.checked_mul(count).ok_or_else(|| {
                                    Fault::new("a Compiler list extent overflows")
                                })?,
                                16,
                            )?)
                        };
                        if let Some(allocation) = &allocation {
                            // Batch only unpublished backing, bounded to one page or
                            // one large element per nesting level. The allocation
                            // stays in the enclosing rollback set across all chunks.
                            let stride = stride as usize;
                            let batch = (4096 / stride.max(1)).max(1);
                            let mut items = items.into_iter();
                            let mut offset = 0;
                            while !items.as_slice().is_empty() {
                                let n = batch.min(items.len());
                                let mut bytes = Representation::zeroed(n * stride)
                                    .map_err(|error| Fault::new(error.to_string()))?;
                                let mut chunk = AnswerSlot::whole(&mut bytes);
                                for (index, item) in items.by_ref().take(n).enumerate() {
                                    self.encode_answer_inner(
                                        image,
                                        program,
                                        *element,
                                        item,
                                        chunk.field(index * stride, stride)?,
                                        kind,
                                    )?;
                                }
                                self.memory.domain().write_reference(
                                    &allocation.reference.offset_bytes(offset)?,
                                    &bytes,
                                )?;
                                offset += bytes.len() as i128;
                            }
                        }
                        let mut layouts = self.layouts(image);
                        let id = layouts
                            .layout_of(image.types, image.aggregates, ty, image.target)
                            .map_err(Fault::layout)?;
                        let layout = layouts
                            .get(id)
                            .ok_or_else(|| Fault::new("layout disappeared"))?;
                        for field in &layout.fields {
                            let offset = field.offset as usize;
                            match field.name.as_str() {
                                "data" => {
                                    if let Some(allocation) = allocation.as_ref() {
                                        out.copy(
                                            offset,
                                            &allocation.clone().into_representation(),
                                            8,
                                        )?;
                                    }
                                },
                                "count" | "allocated" => out.write(offset, &count.to_le_bytes())?,
                                "allocator" if resizable => {
                                    if let Some(value) = &custom {
                                        out.copy(offset, value, value.len())?;
                                    } else if let AnswerKind::Message(Some(template)) = kind {
                                        out.reference(
                                            offset,
                                            &template.bits,
                                            template.procedure.clone(),
                                        )?;
                                        out.write(offset + 8, &template.data)?;
                                    }
                                },
                                _ => {},
                            }
                        }
                    },
                    other => return Err(Fault::new(format!("a list typed as {other:?}"))),
                }
            },
            // A record a field points at is written beside it and the field
            // holds its address.
            Answer::Record(fields) if matches!(resolved(image, ty), Some(Type::Pointer { .. })) => {
                let Some(&Type::Pointer { pointee, .. }) = resolved(image, ty) else {
                    unreachable!("matched a pointer above")
                };
                let size = self.size_of(image, pointee)?;
                let allocation = self.allocate_reply_storage(size.max(1), 16)?;
                let mut bytes = jai_memory::Representation::zeroed(size as usize)
                    .map_err(|error| Fault::new(error.to_string()))?;
                self.encode_answer_inner(
                    image,
                    program,
                    pointee,
                    Answer::Record(fields),
                    AnswerSlot::whole(&mut bytes),
                    kind,
                )?;
                self.memory
                    .domain()
                    .write_reference(&allocation.reference, &bytes)?;
                out.copy(0, &allocation.into_representation(), 8)?;
            },
            Answer::Record(fields) => {
                // Resolve only the requested fields under one layout loan. Drop
                // the loan before recursion, which may need the same store.
                let mut layouts = self.layouts(image);
                let id = layouts
                    .layout_of(image.types, image.aggregates, ty, image.target)
                    .map_err(Fault::layout)?;
                let layout = layouts
                    .get(id)
                    .ok_or_else(|| Fault::new("layout disappeared"))?;
                let mut destinations = Vec::with_capacity(fields.len());
                for (name, _) in &fields {
                    let Some(field) = layout.fields.iter().find(|field| field.name == *name) else {
                        let type_name = match resolved(image, ty) {
                            Some(Type::Aggregate { definition, .. }) => image
                                .aggregates
                                .get(*definition)
                                .map_or("<unknown aggregate>", |definition| {
                                    definition.key.qualified_name.as_str()
                                }),
                            _ => "<non-aggregate>",
                        };
                        return Err(Fault::new(format!(
                            "type `{type_name}` declares no field `{name}`"
                        )));
                    };
                    let offset = field.offset as usize;
                    let child = layouts
                        .get(field.layout)
                        .ok_or_else(|| Fault::new("layout disappeared"))?;
                    let jai_semantic_model::LayoutIdentity::Semantic(field_ty) = child.identity
                    else {
                        return Err(Fault::new(format!(
                            "field `{name}` of type {} has no type",
                            ty.0
                        )));
                    };
                    let size = child.size as usize;
                    destinations.push((field_ty, offset, size));
                }
                drop(layouts);
                for ((_, answer), (field_ty, offset, size)) in fields.into_iter().zip(destinations)
                {
                    self.encode_answer_inner(
                        image,
                        program,
                        field_ty,
                        answer,
                        out.field(offset, size)?,
                        kind,
                    )?;
                }
            },
        }
        Ok(())
    }

    /// Text the machine materializes is C-compatible, as native string data
    /// is: its bytes are followed by a NUL outside the count, so a constant
    /// passed as `*u8` reads the same string at compile time and at run time.
    pub(super) fn encode_text(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        text: &[u8],
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.encode_text_with_backing(image, ty, text, out, None)
    }

    pub(super) fn encode_text_with_backing(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        text: &[u8],
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
        backing: Option<&super::OriginalBacking>,
    ) -> Result<(), Fault> {
        self.encode_text_slot(image, ty, text, AnswerSlot::whole(out), backing)
    }

    fn encode_text_slot(
        &mut self,
        image: &Image<'_>,
        ty: TypeId,
        text: &[u8],
        mut out: AnswerSlot<'_>,
        backing: Option<&super::OriginalBacking>,
    ) -> Result<(), Fault> {
        if text.is_empty() {
            let (data, count) = self.descriptor_fields(image, ty)?;
            out.write(data, &0_u64.to_le_bytes())?;
            out.write(count, &0_u64.to_le_bytes())?;
            return Ok(());
        }
        let size = (text.len() as u64)
            .checked_add(1)
            .ok_or_else(|| Fault::new("a Compiler string extent overflows"))?;
        let (allocation, initialize) = match backing {
            Some(backing) => {
                let (allocation, initialize) = self
                    .memory
                    .materialize_original_backing(self, backing, size, 1)?;
                (allocation.into_value(), initialize)
            },
            None => (self.allocate_reply_storage(size, 1)?, true),
        };
        if initialize {
            self.memory.initialize_text(&allocation.reference, text)?;
        }
        let (data, count) = self.descriptor_fields(image, ty)?;
        out.write(count, &(text.len() as u64).to_le_bytes())?;
        out.copy(data, &allocation.into_representation(), 8)?;
        Ok(())
    }
}

fn is_string(image: &Image<'_>, ty: TypeId) -> bool {
    matches!(
        resolved(image, ty),
        Some(Type::Primitive(PrimitiveType::String))
    )
}

fn aggregate_name<'a>(image: &'a Image<'_>, ty: TypeId) -> Option<&'a str> {
    let Some(Type::Aggregate { definition, .. }) = resolved(image, ty) else {
        return None;
    };
    image
        .aggregates
        .get(*definition)
        .map(|definition| definition.key.qualified_name.as_str())
}

fn using_field_is_fully_promoted(image: &Image<'_>, ty: TypeId, name: &str) -> bool {
    let Some(Type::Aggregate { definition, .. }) = resolved(image, ty) else {
        return false;
    };
    image
        .aggregates
        .get(*definition)
        .and_then(|definition| definition.field_records().ok())
        .is_some_and(|fields| {
            fields.iter().any(|member| {
                member.name() == name
                    && member.exposure().is_using()
                    && member.exposure().promotes(name)
            })
        })
}

/// The members of `ty` by name and value, when it is an enum.
pub(super) fn enum_members(image: &Image<'_>, ty: TypeId) -> Option<Vec<(String, i128)>> {
    let Some(Type::Aggregate { definition, .. }) = resolved(image, ty) else {
        return None;
    };
    let definition = image.aggregates.get(*definition)?;
    let enum_members = definition.enum_members().ok()?;
    Some(
        enum_members
            .members()
            .iter()
            .filter_map(|member| match image.constants.get(member.payload.value)? {
                ConstantValue::Integer(value) => Some((
                    member.name.clone(),
                    super::exec::integer_constant_bits(value).ok()?,
                )),
                _ => None,
            })
            .collect(),
    )
}

#[derive(Debug)]
pub(super) struct MarshalError(String);

impl std::fmt::Display for MarshalError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for MarshalError {}

impl de::Error for MarshalError {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

impl ser::Error for MarshalError {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

impl From<Fault> for MarshalError {
    fn from(fault: Fault) -> Self {
        Self(fault.into_detail().message)
    }
}

impl From<jai_memory::RepresentationError> for MarshalError {
    fn from(error: jai_memory::RepresentationError) -> Self {
        super::memory::representation_fault(error).into()
    }
}

/// One Jai value, read as the Rust type deserializing it asks.
struct Reader<'m, 'i, 'a> {
    machine: &'m mut Machine,
    image: &'i Image<'a>,
    ty: TypeId,
    value: Representation<ReferenceInterpretation>,
    path: String,
}

impl<'i, 'a> Reader<'_, 'i, 'a> {
    fn word(&self, offset: usize, size: usize) -> Result<u64, MarshalError> {
        let mut buffer = [0u8; 8];
        buffer[..size].copy_from_slice(self.value.initialized_bytes(offset..offset + size)?);
        Ok(u64::from_le_bytes(buffer))
    }

    fn text(&mut self) -> Result<Vec<u8>, MarshalError> {
        self.machine
            .read_text_representation(self.image, self.ty, &self.value)
            .map_err(MarshalError::from)
    }

    /// The elements of a view, `[..]` or fixed array: their type and bytes.
    fn elements(
        &mut self,
    ) -> Result<(TypeId, Vec<Representation<ReferenceInterpretation>>), MarshalError> {
        let array = self.machine.array_read(self.image, self.ty, &self.value)?;
        let mut items = Vec::with_capacity(array.count);
        for index in 0..array.count {
            items.push(
                self.machine
                    .array_read_element(self.image, &self.value, &array, index)?,
            );
        }
        Ok((array.element, items))
    }

    fn integer(&mut self) -> Result<i128, MarshalError> {
        let kind = self.machine.kind(self.image, self.ty)?;
        self.integer_with_kind(kind)
    }

    fn integer_with_kind(&self, kind: Kind) -> Result<i128, MarshalError> {
        match kind {
            Kind::Int(width) => {
                let size = usize::from(width.bits / 8);
                let mut bytes = [0; 16];
                bytes[..size].copy_from_slice(self.value.initialized_bytes(0..size)?);
                Ok(super::exec::wrap(i128::from_le_bytes(bytes), width))
            },
            Kind::Bool => Ok(i128::from(self.word(0, 1)? != 0)),
            Kind::Pointer => Ok(i128::from(self.word(0, 8)?)),
            other => Err(MarshalError(format!(
                "expected an integer, found {other:?}"
            ))),
        }
    }

    fn nested(
        &mut self,
        ty: TypeId,
        value: Representation<ReferenceInterpretation>,
        path: String,
    ) -> Reader<'_, 'i, 'a> {
        Reader {
            machine: &mut *self.machine,
            image: self.image,
            ty,
            value,
            path,
        }
    }
}

impl<'de> de::Deserializer<'de> for Reader<'_, '_, '_> {
    type Error = MarshalError;

    fn deserialize_any<V: de::Visitor<'de>>(
        mut self,
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        match resolved(self.image, self.ty) {
            Some(Type::Primitive(PrimitiveType::String)) => self.deserialize_string(visitor),
            Some(
                Type::ArrayView { .. } | Type::ResizableArray { .. } | Type::FixedArray { .. },
            ) => self.deserialize_seq(visitor),
            Some(Type::Aggregate { .. }) if enum_members(self.image, self.ty).is_none() => {
                let fields = self
                    .machine
                    .named_fields(self.image, self.ty)?
                    .into_iter()
                    .map(|(name, ..)| name)
                    .collect();
                self.fields(fields, visitor)
            },
            _ => match self.machine.kind(self.image, self.ty)? {
                Kind::Bool => visitor.visit_bool(self.word(0, 1)? != 0),
                Kind::F32 => visitor.visit_f32(f32::from_bits(self.word(0, 4)? as u32)),
                Kind::F64 => visitor.visit_f64(f64::from_bits(self.word(0, 8)?)),
                Kind::Int(width) => {
                    let value = self.integer_with_kind(Kind::Int(width))?;
                    if width.signed {
                        match u64::try_from(value) {
                            Ok(value) => visitor.visit_u64(value),
                            Err(_) => match i64::try_from(value) {
                                Ok(value) => visitor.visit_i64(value),
                                Err(_) => visitor.visit_i128(value),
                            },
                        }
                    } else {
                        match u64::try_from(value as u128) {
                            Ok(value) => visitor.visit_u64(value),
                            Err(_) => visitor.visit_u128(value as u128),
                        }
                    }
                },
                Kind::Pointer => visitor.visit_u64(self.word(0, 8)?),
                other => Err(MarshalError(format!(
                    "expected an integer, found {other:?}"
                ))),
            },
        }
    }

    fn deserialize_string<V: de::Visitor<'de>>(
        mut self,
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        let text = String::from_utf8(self.text()?)
            .map_err(|_| MarshalError("a string field is not UTF-8".into()))?;
        visitor.visit_string(text)
    }

    fn deserialize_str<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, MarshalError> {
        self.deserialize_string(visitor)
    }

    fn deserialize_byte_buf<V: de::Visitor<'de>>(
        mut self,
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        visitor.visit_byte_buf(self.text()?)
    }

    fn deserialize_bytes<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, MarshalError> {
        self.deserialize_byte_buf(visitor)
    }

    fn deserialize_seq<V: de::Visitor<'de>>(
        mut self,
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        if is_string(self.image, self.ty) {
            return visitor.visit_seq(de::value::SeqDeserializer::new(self.text()?.into_iter()));
        }
        let (element, items) = self.elements()?;
        visitor.visit_seq(Items {
            reader: &mut self,
            element,
            items: items.into_iter(),
        })
    }

    fn deserialize_struct<V: de::Visitor<'de>>(
        mut self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        self.fields(
            fields.iter().map(|field| (*field).to_owned()).collect(),
            visitor,
        )
    }

    fn deserialize_enum<V: de::Visitor<'de>>(
        mut self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        let value = self.integer()?;
        let enum_name = aggregate_name(self.image, self.ty).unwrap_or("enum");
        let field_path = if self.path.is_empty() {
            enum_name
        } else {
            self.path.as_str()
        };
        let name = enum_members(self.image, self.ty)
            .into_iter()
            .flatten()
            .find(|(_, member)| *member == value)
            .map(|(name, _)| name)
            .ok_or_else(|| {
                MarshalError(format!(
                    "{field_path} must be a value of enum `{enum_name}`; received {value}"
                ))
            })?;
        visitor.visit_enum(name.into_deserializer())
    }

    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, MarshalError> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: de::Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        visitor.visit_newtype_struct(self)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char unit unit_struct
        tuple tuple_struct map identifier ignored_any
    }
}

impl<'de> Reader<'_, '_, '_> {
    /// The record's `names` fields that its type declares, as a map.
    fn fields<V: de::Visitor<'de>>(
        &mut self,
        names: Vec<String>,
        visitor: V,
    ) -> Result<V::Value, MarshalError> {
        let layout = self.machine.named_fields(self.image, self.ty)?;
        let mut fields = Vec::new();
        for name in names {
            let Some((_, offset, Some(field))) =
                layout.iter().find(|(candidate, ..)| *candidate == name)
            else {
                continue;
            };
            let (offset, field) = (*offset, *field);
            let size = self.machine.size_of(self.image, field)? as usize;
            let end = offset
                .checked_add(size)
                .ok_or_else(|| MarshalError("record field extent overflows".into()))?;
            fields.push((name, field, self.value.project(offset..end)?));
        }
        visitor.visit_map(Fields {
            reader: self,
            fields: fields.into_iter(),
            value: None,
        })
    }
}

struct Items<'r, 'm, 'i, 'a> {
    reader: &'r mut Reader<'m, 'i, 'a>,
    element: TypeId,
    items: std::vec::IntoIter<Representation<ReferenceInterpretation>>,
}

impl<'de> de::SeqAccess<'de> for Items<'_, '_, '_, '_> {
    type Error = MarshalError;

    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, MarshalError> {
        match self.items.next() {
            None => Ok(None),
            Some(bytes) => {
                let path = self.reader.path.clone();
                seed.deserialize(self.reader.nested(self.element, bytes, path))
                    .map(Some)
            },
        }
    }
}

struct Fields<'r, 'm, 'i, 'a> {
    reader: &'r mut Reader<'m, 'i, 'a>,
    fields: std::vec::IntoIter<(String, TypeId, Representation<ReferenceInterpretation>)>,
    value: Option<(String, TypeId, Representation<ReferenceInterpretation>)>,
}

impl<'de> de::MapAccess<'de> for Fields<'_, '_, '_, '_> {
    type Error = MarshalError;

    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, MarshalError> {
        match self.fields.next() {
            None => Ok(None),
            Some((name, ty, bytes)) => {
                self.value = Some((name.clone(), ty, bytes));
                seed.deserialize(name.into_deserializer()).map(Some)
            },
        }
    }

    fn next_value_seed<V: de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, MarshalError> {
        let (name, ty, bytes) = self
            .value
            .take()
            .ok_or_else(|| MarshalError("a record value was read before its name".into()))?;
        let mut path = self.reader.path.clone();
        if !using_field_is_fully_promoted(self.reader.image, self.reader.ty, &name) {
            if !path.is_empty() {
                path.push('.');
            }
            path.push_str(&name);
        }
        seed.deserialize(self.reader.nested(ty, bytes, path))
    }
}

/// A host value described by its own `Serialize`: a struct as a record of its
/// fields, a sequence as a list, a unit variant by name and `None` as zero.
struct Describe;

type Unsupported = ser::Impossible<Answer, MarshalError>;

fn unsupported<T>(shape: &str) -> Result<T, MarshalError> {
    Err(MarshalError(format!(
        "a compiler value has no Jai form for {shape}"
    )))
}

impl ser::Serializer for Describe {
    type Ok = Answer;
    type Error = MarshalError;
    type SerializeSeq = DescribedList;
    type SerializeTuple = DescribedList;
    type SerializeTupleStruct = DescribedList;
    type SerializeTupleVariant = Unsupported;
    type SerializeMap = Unsupported;
    type SerializeStruct = DescribedRecord;
    type SerializeStructVariant = Unsupported;

    fn serialize_bool(self, value: bool) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_i8(self, value: i8) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_i16(self, value: i16) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_i32(self, value: i32) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_i64(self, value: i64) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_i128(self, value: i128) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value))
    }
    fn serialize_u128(self, value: u128) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value as i128))
    }
    fn serialize_u8(self, value: u8) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_u16(self, value: u16) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_u32(self, value: u32) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_u64(self, value: u64) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(value.into()))
    }
    fn serialize_f32(self, value: f32) -> Result<Answer, MarshalError> {
        Ok(Answer::Float(value.into()))
    }
    fn serialize_f64(self, value: f64) -> Result<Answer, MarshalError> {
        Ok(Answer::Float(value))
    }
    fn serialize_char(self, value: char) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(u32::from(value).into()))
    }
    fn serialize_str(self, value: &str) -> Result<Answer, MarshalError> {
        Ok(Answer::Text(value.as_bytes().to_vec()))
    }
    fn serialize_bytes(self, value: &[u8]) -> Result<Answer, MarshalError> {
        Ok(Answer::Text(value.to_vec()))
    }
    fn serialize_none(self) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(0))
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Answer, MarshalError> {
        value.serialize(self)
    }
    fn serialize_unit(self) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(0))
    }
    fn serialize_unit_struct(self, _name: &'static str) -> Result<Answer, MarshalError> {
        Ok(Answer::Int(0))
    }
    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<Answer, MarshalError> {
        Ok(Answer::Text(variant.as_bytes().to_vec()))
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Answer, MarshalError> {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        _index: u32,
        variant: &'static str,
        _value: &T,
    ) -> Result<Answer, MarshalError> {
        unsupported(&format!("variant {name}::{variant}"))
    }
    fn serialize_seq(self, length: Option<usize>) -> Result<DescribedList, MarshalError> {
        Ok(DescribedList(Vec::with_capacity(length.unwrap_or(0))))
    }
    fn serialize_tuple(self, length: usize) -> Result<DescribedList, MarshalError> {
        self.serialize_seq(Some(length))
    }
    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        length: usize,
    ) -> Result<DescribedList, MarshalError> {
        self.serialize_seq(Some(length))
    }
    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _index: u32,
        variant: &'static str,
        _length: usize,
    ) -> Result<Unsupported, MarshalError> {
        unsupported(&format!("variant {name}::{variant}"))
    }
    fn serialize_map(self, _length: Option<usize>) -> Result<Unsupported, MarshalError> {
        unsupported("a map")
    }
    fn serialize_struct(
        self,
        _name: &'static str,
        length: usize,
    ) -> Result<DescribedRecord, MarshalError> {
        Ok(DescribedRecord(Vec::with_capacity(length)))
    }
    fn serialize_struct_variant(
        self,
        name: &'static str,
        _index: u32,
        variant: &'static str,
        _length: usize,
    ) -> Result<Unsupported, MarshalError> {
        unsupported(&format!("variant {name}::{variant}"))
    }
}

struct DescribedList(Vec<Answer>);

impl ser::SerializeSeq for DescribedList {
    type Ok = Answer;
    type Error = MarshalError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), MarshalError> {
        self.0.push(value.serialize(Describe)?);
        Ok(())
    }
    fn end(self) -> Result<Answer, MarshalError> {
        Ok(Answer::List(self.0))
    }
}

impl ser::SerializeTuple for DescribedList {
    type Ok = Answer;
    type Error = MarshalError;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), MarshalError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Answer, MarshalError> {
        ser::SerializeSeq::end(self)
    }
}

impl ser::SerializeTupleStruct for DescribedList {
    type Ok = Answer;
    type Error = MarshalError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), MarshalError> {
        ser::SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<Answer, MarshalError> {
        ser::SerializeSeq::end(self)
    }
}

struct DescribedRecord(Vec<(&'static str, Answer)>);

impl ser::SerializeStruct for DescribedRecord {
    type Ok = Answer;
    type Error = MarshalError;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        name: &'static str,
        value: &T,
    ) -> Result<(), MarshalError> {
        self.0.push((name, value.serialize(Describe)?));
        Ok(())
    }
    fn end(self) -> Result<Answer, MarshalError> {
        Ok(Answer::Record(self.0))
    }
}

#[test]
fn message_lists_issue_independent_allocator_references() {
    use jai_memory::ReferenceObservation::{Complete, Mixed};
    super::placement_tests::with_compiler_records(|image, records| {
        let mut machine = Machine::new().unwrap();
        let ty = records.record_type("Message_Typechecked").unwrap();
        let size = machine.size_of(image, ty).unwrap() as usize;
        let mut out = Representation::zeroed(size).unwrap();
        let names = ["procedure_headers", "procedure_bodies"];
        machine
            .encode_message_answer(
                image,
                records,
                ty,
                record(names.map(|name| (name, Answer::List(Vec::new())))),
                &mut out,
            )
            .unwrap();
        let fields = machine.named_fields(image, ty).unwrap();
        let [first, second] = names.map(|name| {
            let (_, offset, list) = fields.iter().find(|f| f.0 == name).unwrap();
            let allocator = machine
                .named_fields(image, list.unwrap())
                .unwrap()
                .into_iter()
                .find(|f| f.0 == "allocator")
                .unwrap()
                .1;
            let start = offset + allocator;
            assert!(matches!(
                out.reference(start..start + 8).unwrap(),
                Complete(ReferenceInterpretation::Procedure(_))
            ));
            start
        });
        let mut mixed = out.project(first..first + 8).unwrap();
        drop(mixed.replace(4..8, &out, second + 4..second + 8).unwrap());
        assert!(matches!(mixed.reference(0..8).unwrap(), Mixed));
    });
}
