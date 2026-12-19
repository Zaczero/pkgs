//! Canonical ABI records and encoding for selected reflection graphs.
//! Reflection descriptors and auxiliary slices are ordinary symbolic allocations.

use jai_check::EmbeddedReflection;
use jai_semantic_model::{self as backend, TypeInfoData, TypeInfoId, TypeInfoMember, TypeInfoRead};
use jai_vm::{AggregateKey, AggregateValue, DataImageValue, DataImageValueKind, Value};

use crate::bridge::Bridge;
use crate::{AbiType, LowerError};
type Result<T> = std::result::Result<T, LowerError>;

pub(crate) struct Reflection {
    // Keep the generating store and its source/target index alive while data
    // image constants resolve to the descriptors produced beside it.
    pub(crate) infos: backend::TypeInfoGraph,
    pub(crate) retained: rustc_hash::FxHashMap<jai_vm::RetainedMetadata, TypeInfoId>,
    pub(crate) records: Vec<DataImageValue>,
    pub(crate) constant_storage: Vec<(String, backend::TypeId, backend::ConstId, u64)>,
}

impl Default for Reflection {
    fn default() -> Self {
        Self {
            infos: backend::TypeInfoStore::new().into_frozen(),
            retained: Default::default(),
            records: Vec::new(),
            constant_storage: Vec::new(),
        }
    }
}

/// Preload nested enums read by the backend's flag generator. They are type
/// namespace members of their owner records, not descriptor storage fields.
pub(crate) const NESTED_FLAG_SCHEMAS: [(&str, &str); 2] = [
    (
        backend::TYPE_INFO_STRUCT_MEMBER_RECORD_NAME,
        "Type_Info_Struct_Member.Flags",
    ),
    ("Type_Info_Procedure", "Type_Info_Procedure.Flags"),
];

/// Compiler messages can be allocated by the host rather than the guest body.
const MESSAGE_NAMES: &[&str] = &[
    "Message",
    "Message_File",
    "Message_Import",
    "Message_Failed_Import",
    "Message_Phase",
    "Message_Complete",
    "Message_Typechecked",
    "Message_Debug_Dump",
];

/// Canonical compiler-owned records; use the generated schema rather than
/// maintaining a second list of Code node names here.
const fn compiler_records()
-> [&'static str; MESSAGE_NAMES.len() + jai_codetree::code_tree_schema::NODE_TYPES.len()] {
    let nodes = jai_codetree::code_tree_schema::NODE_TYPES;
    let mut names = [""; MESSAGE_NAMES.len() + jai_codetree::code_tree_schema::NODE_TYPES.len()];
    let mut i = 0;
    while i < MESSAGE_NAMES.len() {
        names[i] = MESSAGE_NAMES[i];
        i += 1;
    }
    let mut j = 0;
    while j < nodes.len() {
        names[i + j] = nodes[j].name;
        j += 1;
    }
    names
}
pub const COMPILER_RECORD_NAMES: &[&str] = &compiler_records();

/// Preload records selected by reflection, including the nested flag enums.
/// The first entry is the mandatory Type_Info base.
pub fn reflection_descriptors() -> impl Iterator<Item = &'static str> {
    backend::TYPE_INFO_RECORD_NAMES
        .into_iter()
        .chain([
            backend::TYPE_INFO_STRUCT_MEMBER_RECORD_NAME,
            backend::TYPE_INFO_TAGGED_UNION_BINDING_RECORD_NAME,
        ])
        .chain(backend::TYPE_INFO_FLAG_ENUM_NAMES.iter().copied())
        .chain(NESTED_FLAG_SCHEMAS.into_iter().map(|(_, flags)| flags))
}

pub(crate) fn abi_roles() -> impl Iterator<Item = (AbiType, &'static str)> {
    [
        (AbiType::AnyStruct, "Any_Struct"),
        (AbiType::Context, "Context"),
        (AbiType::TypeInfo, "Type_Info"),
        (AbiType::CallerLocation, "Source_Code_Location"),
        (AbiType::Descriptor("Allocator"), "Allocator"),
    ]
    .into_iter()
    .chain(
        reflection_descriptors()
            .skip(1)
            .chain(COMPILER_RECORD_NAMES.iter().copied())
            .map(|name| (AbiType::Descriptor(name), name)),
    )
}

fn project_members(
    infos: &backend::TypeInfoGraph,
    embedded: &rustc_hash::FxHashMap<backend::AggregateMemberId, EmbeddedReflection>,
    info: &backend::TypeInfo,
    output: &mut Vec<TypeInfoMember>,
) -> Result<()> {
    let root = info.id;
    let mut pending = vec![(info, 0_i64, 0_usize)];
    while let Some((info, offset, index)) = pending.pop() {
        let TypeInfoData::Struct { members, .. } = &info.data else {
            return Err(missing_schema());
        };
        let Some(row) = members.get(index) else {
            continue;
        };
        // Flatten storage only. A child declaration has no instance offset and
        // its constant storage belongs to the child descriptor, not the parent.
        if row.offset_in_bytes < 0 && info.id != root {
            pending.push((info, offset, index + 1));
            continue;
        }
        let offset_in_bytes =
            offset
                .checked_add(row.offset_in_bytes)
                .ok_or(LowerError::InvalidInput(
                    "reflected embedded field offset overflows",
                ))?;
        pending.push((info, offset, index + 1));
        match row.identity.and_then(|id| embedded.get(&id)) {
            Some(EmbeddedReflection::Flatten(_)) => pending.push((
                infos.get(row.ty).ok_or_else(missing_schema)?,
                offset_in_bytes,
                0,
            )),
            embedded_kind => {
                let mut row = row.clone();
                row.offset_in_bytes = offset_in_bytes;
                if embedded_kind.is_some() {
                    row.name.clear();
                }
                output.push(row);
            },
        }
    }
    Ok(())
}

pub(crate) fn encode(
    bridge: &mut Bridge<'_, '_>,
    infos: backend::TypeInfoGraph,
    initializers: &rustc_hash::FxHashMap<TypeInfoId, Value>,
) -> Result<Reflection> {
    let mut out = Reflection {
        infos,
        retained: Default::default(),
        records: Vec::new(),
        constant_storage: Vec::new(),
    };
    let infos = &out.infos;
    if infos.iter().next().is_none() {
        return Ok(out);
    }
    let base = bridge.abi_type(AbiType::TypeInfo)?;
    let base = bridge.ty(base)?;
    for info in infos.iter() {
        let tag = info.kind.tag().ok_or(LowerError::InvalidInput(
            "cannot encode an error type in Type_Info",
        ))?;
        let record = info.kind.record_name();
        let ty = if record == "Type_Info" {
            base
        } else {
            let ty = bridge.abi_type(AbiType::Descriptor(record))?;
            bridge.ty(ty)?
        };
        bridge.complete_nominals()?;
        let symbol = info.id.image_symbol();
        let mut encoder = Encoder {
            bridge,
            parent: ty,
            root: &symbol,
            records: &mut out.records,
            constant_storage: &mut out.constant_storage,
        };
        let header = [("type", integer(tag)), ("runtime_size", integer(info.size))];
        let mut values = Vec::new();
        if ty == base {
            values.extend(header);
        } else {
            values.push(("info", record_value(base, header)));
        }
        use TypeInfoData as D;
        match &info.data {
            D::None | D::Float { .. } => {},
            D::Integer { signed, .. } => values.push(("signed", Value::Bool(*signed))),
            D::Pointer { pointee, .. } => values.push(("pointer_to", pointer(*pointee))),
            D::Array {
                element_type,
                count,
                array_kind,
            } => {
                let kind = match array_kind {
                    backend::TypeInfoArrayKind::Fixed => 0,
                    backend::TypeInfoArrayKind::View => 1,
                    backend::TypeInfoArrayKind::Resizable => 2,
                };
                values.extend([
                    ("element_type", pointer(*element_type)),
                    ("array_type", integer(kind)),
                    (
                        "array_count",
                        if let Some(count) = count {
                            integer(*count)
                        } else {
                            integer(-1_i64)
                        },
                    ),
                ]);
            },
            D::Procedure {
                argument_types,
                return_types,
                procedure_flags,
            } => values.extend([
                (
                    "argument_types",
                    encoder.slice(
                        "argument_types",
                        argument_types.iter().copied().map(pointer).collect(),
                    )?,
                ),
                (
                    "return_types",
                    encoder.slice(
                        "return_types",
                        return_types.iter().copied().map(pointer).collect(),
                    )?,
                ),
                ("procedure_flags", integer(*procedure_flags)),
            ]),
            D::Enum {
                names,
                values: members,
                internal_type,
                status_flags,
                enum_type_flags,
            } => values.extend([
                ("name", text(info.name.as_deref().unwrap_or(""))),
                ("internal_type", pointer(*internal_type)),
                (
                    "names",
                    encoder.slice("names", names.iter().map(|name| text(name)).collect())?,
                ),
                (
                    "values",
                    encoder.slice("values", members.iter().cloned().map(Value::from).collect())?,
                ),
                ("status_flags", integer(*status_flags)),
                ("enum_type_flags", integer(*enum_type_flags)),
            ]),
            D::Variant {
                variant_of,
                variant_flags,
            } => values.extend([
                ("name", text(info.name.as_deref().unwrap_or(""))),
                ("variant_of", pointer(*variant_of)),
                ("variant_flags", integer(*variant_flags)),
            ]),
            D::Struct {
                members,
                parameters,
                specified_parameters,
                polymorph_source_struct,
                status_flags,
                nontextual_flags,
                textual_flags,
                alignment,
                constant_storage_size,
                constant_storage,
                tagged_union_bindings,
                ..
            } => {
                let mut projected_members = Vec::new();
                let members = if members.iter().any(|row| {
                    row.identity
                        .is_some_and(|id| encoder.bridge.embedded_members.contains_key(&id))
                }) {
                    project_members(
                        infos,
                        &encoder.bridge.embedded_members,
                        info,
                        &mut projected_members,
                    )?;
                    projected_members.as_slice()
                } else {
                    members.as_slice()
                };
                values.extend([
                    ("name", text(info.name.as_deref().unwrap_or(""))),
                    ("members", encoder.members("members", members)?),
                    ("parameters", encoder.members("parameters", parameters)?),
                    (
                        "specified_parameters",
                        encoder.members("specified_parameters", specified_parameters)?,
                    ),
                    (
                        "polymorph_source_struct",
                        polymorph_source_struct.map_or(Value::Null, pointer),
                    ),
                    ("status_flags", integer(*status_flags)),
                    ("nontextual_flags", integer(*nontextual_flags)),
                    ("textual_flags", integer(*textual_flags)),
                    ("alignment", integer(*alignment)),
                    (
                        "initializer",
                        initializers.get(&info.id).cloned().unwrap_or(Value::Null),
                    ),
                    (
                        "constant_storage",
                        encoder.constant_storage(
                            infos,
                            *constant_storage_size,
                            constant_storage,
                        )?,
                    ),
                    ("notes", encoder.slice("notes", note_values(&info.notes)?)?),
                ]);
                let view = encoder
                    .bridge
                    .reflection_field_type(ty, "tagged_union_bindings")?;
                let element = encoder.bridge.reflection_element_type(view)?;
                let mut records = Vec::new();
                for (member, value) in tagged_union_bindings {
                    let index = members
                        .iter()
                        .position(|row| row.identity == Some(*member))
                        .ok_or_else(missing_schema)?;
                    let value = match encoder.bridge.reflection_constant(*value)? {
                        backend::ConstantValue::Integer(value) => Value::Integer(value),
                        backend::ConstantValue::Type(ty) => pointer(
                            infos
                                .record_of(ty, &info.source.target)
                                .ok_or_else(missing_schema)?,
                        ),
                        _ => {
                            return Err(LowerError::Unsupported {
                                operation: "reflection of non-integer tagged-union bindings",
                                span: None,
                            });
                        },
                    };
                    records.push(record_value(element, [
                        (
                            "member_index",
                            integer(u64::try_from(index).expect("member index")),
                        ),
                        ("constant_value", value),
                    ]));
                }
                values.push((
                    "tagged_union_bindings",
                    encoder.slice("tagged_union_bindings", records)?,
                ));
            },
        }
        out.records.push(DataImageValue {
            symbol,
            ty,
            value: record_value(ty, values),
            kind: DataImageValueKind::TypeInfo { base },
        });
    }
    Ok(out)
}

struct Encoder<'a, 'b, 'i> {
    bridge: &'a mut Bridge<'b, 'i>,
    records: &'a mut Vec<DataImageValue>,
    constant_storage: &'a mut Vec<(String, backend::TypeId, backend::ConstId, u64)>,
    root: &'a str,
    parent: backend::TypeId,
}
impl Encoder<'_, '_, '_> {
    fn slice(&mut self, field: &str, values: Vec<Value>) -> Result<Value> {
        let ty = self.bridge.reflection_field_type(self.parent, field)?;
        self.slice_for(ty, &format!("{}.{field}", self.root), values)
    }

    fn slice_for(
        &mut self,
        ty: backend::TypeId,
        symbol: &str,
        values: Vec<Value>,
    ) -> Result<Value> {
        let count = u64::try_from(values.len()).expect("values fit u64");
        let data = if count == 0 {
            Value::Null
        } else {
            let element = self.bridge.reflection_element_type(ty)?;
            let array = self.bridge.backend_array(element, count);
            let fields = values
                .into_iter()
                .enumerate()
                .map(|(index, value)| (AggregateKey::Index(index as u64), value))
                .collect();
            self.records.push(DataImageValue {
                symbol: symbol.into(),
                ty: array,
                value: Value::Aggregate(AggregateValue { ty: array, fields }),
                kind: DataImageValueKind::Plain,
            });
            Value::DataPointer {
                target: symbol.into(),
                addend: backend::ByteAddend::zero(),
            }
        };
        Ok(Value::ArrayDescriptor {
            ty,
            data: Box::new(data),
            count: count.into(),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
    }

    fn constant_storage(
        &mut self,
        infos: &backend::TypeInfoGraph,
        size: u64,
        entries: &[backend::TypeInfoConstantStorageEntry],
    ) -> Result<Value> {
        let ty = self
            .bridge
            .reflection_field_type(self.parent, "constant_storage")?;
        let data = if size == 0 {
            Value::Null
        } else {
            let symbol = format!("{}.constant_storage", self.root);
            let byte = self.bridge.reflection_element_type(ty)?;
            let array = self.bridge.backend_array(byte, size);
            let (constant, alignment) = self.bridge.reflection_storage(array, infos, entries)?;
            self.constant_storage
                .push((symbol.clone(), array, constant, alignment));
            Value::DataPointer {
                target: symbol,
                addend: backend::ByteAddend::zero(),
            }
        };
        Ok(Value::ArrayDescriptor {
            ty,
            data: Box::new(data),
            count: size.into(),
            capacity: None,
            allocator: None,
            backing_tail: None,
        })
    }

    fn members(&mut self, field: &str, members: &[TypeInfoMember]) -> Result<Value> {
        let ty = self.bridge.reflection_field_type(self.parent, field)?;
        let elem = self.bridge.reflection_element_type(ty)?;
        let notes_ty = self.bridge.reflection_field_type(elem, "notes")?;
        let mut values = Vec::with_capacity(members.len());
        for (i, item) in members.iter().enumerate() {
            let notes = self.slice_for(
                notes_ty,
                &format!("{}.{field}.{i}.notes", self.root),
                note_values(&item.notes)?,
            )?;
            values.push(record_value(elem, [
                ("name", text(&item.name)),
                ("type", pointer(item.ty)),
                ("offset_in_bytes", integer(item.offset_in_bytes)),
                ("flags", integer(item.flags)),
                ("notes", notes),
                (
                    "offset_into_constant_storage",
                    item.offset_into_constant_storage
                        .map_or_else(|| integer(-1_i64), integer),
                ),
            ]));
        }
        self.slice_for(ty, &format!("{}.{field}", self.root), values)
    }
}

fn integer(value: impl Into<i128>) -> Value {
    Value::Integer(value.into().into())
}

fn text(value: &str) -> Value {
    Value::String(value.as_bytes().into())
}

fn note_values(notes: &[String]) -> Result<Vec<Value>> {
    notes
        .iter()
        .map(|note| {
            let bytes = jai_parse::decode_note_text(note.as_bytes())
                .map_err(|_| LowerError::InvalidInput("invalid reflected note spelling"))?;
            Ok(Value::String(bytes))
        })
        .collect()
}
fn pointer(id: TypeInfoId) -> Value {
    Value::DataPointer {
        target: id.image_symbol(),
        addend: backend::ByteAddend::zero(),
    }
}
pub(crate) fn record_value<'a>(
    ty: backend::TypeId,
    fields: impl IntoIterator<Item = (&'a str, Value)>,
) -> Value {
    Value::Aggregate(AggregateValue {
        ty,
        fields: fields
            .into_iter()
            .map(|(name, value)| (AggregateKey::Member(name.into()), value))
            .collect(),
    })
}
fn missing_schema() -> LowerError {
    LowerError::InvalidInput("incomplete Preload reflection schema")
}
