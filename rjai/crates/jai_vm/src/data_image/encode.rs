//! Encoding of VM values into data-image bytes and relocations.

use std::collections::BTreeMap;

use jai_semantic_model::{AggregateKind, LayoutError, PrimitiveType, Type, TypeId};
use num_bigint::BigInt;
use num_traits::{One, ToPrimitive, Zero};

use super::{
    DataImageBuilder, DataImageError, DataImageRelocation, DataImageRelocationTarget,
    InlineArrayAllocation, RootValue,
};
use crate::{AggregateKey, Value};

impl<'a> DataImageBuilder<'a> {
    pub(super) fn encode_value(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
        ty: TypeId,
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
        inline_arrays: &BTreeMap<String, InlineArrayAllocation>,
    ) -> Result<(), DataImageError> {
        let actual_ty = match value {
            Value::Aggregate(aggregate) => aggregate.ty,
            _ => ty,
        };
        if let Value::Aggregate(aggregate) = value
            && actual_ty != ty
            && !self.same_underlying_type(actual_ty, ty)
        {
            return Err(DataImageError::TypeMismatch {
                path: path.into(),
                expected: ty,
                actual: aggregate.ty,
            });
        }
        let definition = self.types.get(ty).cloned().ok_or_else(|| {
            DataImageError::Layout(LayoutError::MissingType(ty).at_demand(
                self.types,
                self.aggregates,
                ty,
            ))
        })?;
        if let Value::Aggregate(aggregate) = value
            && let Some(view) =
                jai_semantic_model::descriptor_record_view(self.types, self.aggregates, ty)
                    .map_err(|error| invalid(path, error.to_string()))?
        {
            let fields = aggregate
                .fields
                .iter()
                .map(|(key, value)| {
                    let key = match key {
                        AggregateKey::Member(name) => {
                            jai_semantic_model::DescriptorFieldKey::Name(name)
                        },
                        AggregateKey::Positional(position) => {
                            jai_semantic_model::DescriptorFieldKey::Position(
                                usize::try_from(*position).map_err(|_| {
                                    invalid(path, "descriptor field index overflows")
                                })?,
                            )
                        },
                        AggregateKey::Index(_) => {
                            return Err(invalid(path, "descriptor field cannot be an array index"));
                        },
                    };
                    Ok((key, value))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let fields = view
                .resolve_field_values(
                    fields,
                    self.types,
                    self.aggregates,
                    &mut self.layouts,
                    &self.target,
                )
                .map_err(|error| invalid(path, error.to_string()))?;
            for (field, value) in fields {
                let field_type = self
                    .types
                    .find(&field.ty)
                    .ok_or_else(|| invalid(path, "descriptor field type was not admitted"))?;
                self.encode_value(
                    bytes,
                    offset + field.offset,
                    field_type,
                    value,
                    &format!("{path}.{}", field.name),
                    relocations,
                    inline_arrays,
                )?;
            }
            return Ok(());
        }
        match definition {
            Type::Distinct { underlying, .. } => self.encode_value(
                bytes,
                offset,
                underlying,
                value,
                path,
                relocations,
                inline_arrays,
            ),
            Type::Primitive(primitive) => {
                self.encode_primitive(bytes, offset, ty, primitive, value, path, relocations)
            },
            Type::FixedArray { element, length } => {
                if let Value::RawBytes {
                    bytes: raw,
                    relocations: raw_relocations,
                } = value
                {
                    if !matches!(
                        self.types.get(element),
                        Some(Type::Primitive(PrimitiveType::U8))
                    ) {
                        return Err(DataImageError::InvalidValue {
                            path: path.into(),
                            message: "raw bytes require a u8 fixed-array element type".into(),
                        });
                    }
                    let layout_id = self.layout_of(ty)?;
                    let layout = self.layout(layout_id)?.clone();
                    if raw.len() as u64 != layout.size {
                        return Err(DataImageError::InvalidValue {
                            path: path.into(),
                            message: format!(
                                "raw byte count {} does not match fixed-array size {}",
                                raw.len(),
                                layout.size
                            ),
                        });
                    }
                    bytes[offset as usize..(offset + layout.size) as usize].copy_from_slice(raw);
                    for relocation in raw_relocations {
                        let rebased = relocation
                            .offset
                            .checked_add(offset)
                            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
                        let end = rebased
                            .checked_add(self.target.pointer_size())
                            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
                        if end > offset + layout.size {
                            return Err(DataImageError::InvalidValue {
                                path: path.into(),
                                message: "raw-byte relocation is outside the value".into(),
                            });
                        }
                        relocations.push(DataImageRelocation {
                            offset: rebased,
                            target: relocation.target.clone(),
                            addend: relocation.addend,
                            callable: relocation.callable.clone(),
                            callable_signature: relocation.callable_signature,
                        });
                    }
                    return Ok(());
                }
                let Value::Aggregate(aggregate) = value else {
                    return Err(DataImageError::InvalidValue {
                        path: path.into(),
                        message: "fixed array requires an aggregate value".into(),
                    });
                };
                let element_layout_id = self.layout_of(element)?;
                let stride = self.layout(element_layout_id)?.size;
                let fields = aggregate
                    .resolve_array_fields(Some(length))
                    .map_err(|error| invalid(path, format!("array `{path}` {error}")))?;
                for index in 0..length {
                    let child = fields.get(&index);
                    if let Some(child) = child {
                        self.encode_value(
                            bytes,
                            offset
                                + index.checked_mul(stride).ok_or_else(|| {
                                    DataImageError::Overflow { path: path.into() }
                                })?,
                            element,
                            child,
                            &format!("{path}[{index}]"),
                            relocations,
                            inline_arrays,
                        )?;
                    }
                }
                Ok(())
            },
            Type::FixedArraySymbolic { length, .. } => Err(DataImageError::UnsupportedValue {
                path: path.into(),
                message: format!(
                    "symbolic fixed-array extent `{length}` has not been instantiated"
                ),
            }),
            Type::Aggregate { definition, .. } => self.encode_aggregate(
                bytes,
                offset,
                ty,
                definition,
                value,
                path,
                relocations,
                inline_arrays,
            ),
            Type::RecursiveAlias { .. } => self.encode_pointer(
                bytes,
                offset,
                ty,
                value,
                path,
                relocations,
                None,
                inline_arrays,
            ),
            Type::Pointer { pointee, .. } => self.encode_pointer(
                bytes,
                offset,
                pointee,
                value,
                path,
                relocations,
                None,
                inline_arrays,
            ),
            Type::ArrayView { element } => self.encode_array_descriptor(
                bytes,
                offset,
                ty,
                Descriptor::View { element },
                value,
                path,
                relocations,
                inline_arrays,
            ),
            Type::ResizableArray { element } => self.encode_array_descriptor(
                bytes,
                offset,
                ty,
                Descriptor::Resizable { element },
                value,
                path,
                relocations,
                inline_arrays,
            ),
            Type::Procedure { .. } => match value {
                Value::Null => Ok(()),
                Value::AbsolutePointer { address } => {
                    self.write_absolute_pointer(bytes, offset, address, path)
                },
                Value::FunctionRef {
                    symbol,
                    callable,
                    signature,
                } => {
                    relocations.push(DataImageRelocation {
                        offset,
                        target: DataImageRelocationTarget::Function(symbol.clone()),
                        addend: 0,
                        callable: Some(callable.as_ref().clone()),
                        callable_signature: *signature,
                    });
                    Ok(())
                },
                _ => Err(DataImageError::UnsupportedValue {
                    path: path.into(),
                    message: "procedure data requires a symbolic function pointer".into(),
                }),
            },
            Type::Null => Err(DataImageError::InvalidValue {
                path: path.into(),
                message: "null literal must be converted before entering a data image".into(),
            }),
            Type::Error
            | Type::Parameter { .. }
            | Type::Unknown { .. }
            | Type::DependentMember(_)
            | Type::UntypedInteger
            | Type::UntypedFloat => Err(DataImageError::InvalidValue {
                path: path.into(),
                message: "unresolved type cannot enter a data image".into(),
            }),
        }
    }

    /// `ty` is the interned `Type::Primitive(primitive)`.
    fn encode_primitive(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
        ty: TypeId,
        primitive: PrimitiveType,
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
    ) -> Result<(), DataImageError> {
        let layout_id = self.layout_of(ty)?;
        let layout = self.layout(layout_id)?.clone();
        let end = offset
            .checked_add(layout.size)
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?
            as usize;
        if end > bytes.len() {
            return Err(DataImageError::Overflow { path: path.into() });
        }
        let destination = &mut bytes[offset as usize..end];
        match primitive {
            PrimitiveType::Bool => match value {
                Value::Bool(value) => destination[0] = u8::from(*value),
                _ => return Err(invalid(path, "expected bool")),
            },
            PrimitiveType::F32 => {
                let bits = match value {
                    Value::Float32(bits) => *bits,
                    Value::Float(literal) => {
                        match literal
                            .bits_at_width(jai_semantic_model::FloatWidth::F32)
                            .map_err(|error| {
                                invalid(path, format!("invalid f32 literal: {error}"))
                            })? {
                            jai_semantic_model::FloatBits::F32(bits) => bits,
                            jai_semantic_model::FloatBits::F64(_) => {
                                return Err(invalid(path, "f32 conversion produced f64 bits"));
                            },
                        }
                    },
                    _ => return Err(invalid(path, "expected f32")),
                };
                destination[..4].copy_from_slice(&bits.to_le_bytes());
            },
            PrimitiveType::F64 => {
                let bits = match value {
                    Value::Float64(bits) => *bits,
                    Value::Float(literal) => {
                        match literal
                            .bits_at_width(jai_semantic_model::FloatWidth::F64)
                            .map_err(|error| {
                                invalid(path, format!("invalid f64 literal: {error}"))
                            })? {
                            jai_semantic_model::FloatBits::F64(bits) => bits,
                            jai_semantic_model::FloatBits::F32(_) => {
                                return Err(invalid(path, "f64 conversion produced f32 bits"));
                            },
                        }
                    },
                    _ => return Err(invalid(path, "expected f64")),
                };
                destination[..8].copy_from_slice(&bits.to_le_bytes());
            },
            PrimitiveType::U64 if matches!(value, Value::DataPointer { .. }) => {
                // Some ABI records carry a Type handle in an unsigned slot
                // (e.g. a tagged-union case). Validate the same relocation
                // and descriptor ownership as for a typed handle.
                self.encode_type_handle(offset, destination, value, path, relocations)?;
            },
            PrimitiveType::U8
            | PrimitiveType::U16
            | PrimitiveType::U32
            | PrimitiveType::U64
            | PrimitiveType::U128
            | PrimitiveType::S8
            | PrimitiveType::S16
            | PrimitiveType::S32
            | PrimitiveType::S64
            | PrimitiveType::S128 => {
                let Value::Integer(value) = value else {
                    return Err(invalid(path, "expected integer"));
                };
                write_integer(destination, value);
            },
            PrimitiveType::String => {
                self.encode_string(offset, destination, value, path, relocations)?
            },
            PrimitiveType::Type => {
                self.encode_type_handle(offset, destination, value, path, relocations)?
            },
            PrimitiveType::Any => self.encode_any(offset, destination, value, path, relocations)?,
            PrimitiveType::Void | PrimitiveType::Code | PrimitiveType::CodeNode => {
                return Err(DataImageError::UnsupportedValue {
                    path: path.into(),
                    message: "semantic handles are not target data".into(),
                });
            },
        }
        Ok(())
    }

    fn encode_any(
        &self,
        offset: u64,
        destination: &mut [u8],
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
    ) -> Result<(), DataImageError> {
        let Value::Any { type_info, .. } = value else {
            return Err(invalid(path, "expected Any"));
        };
        let type_info_symbol = type_info.id().image_symbol();
        let payload_symbol = format!("{path}.__payload");
        for (field, target) in [
            ("type", &type_info_symbol),
            ("value_pointer", &payload_symbol),
        ] {
            if !self.roots.contains_key(target.as_str())
                && !(self.discovering_dependencies && field == "type")
            {
                return Err(DataImageError::InvalidValue {
                    path: format!("{path}.{field}"),
                    message: format!("Any {field} target `{target}` is not a data-image root"),
                });
            }
        }
        let pointer_size = self.target.pointer_size();
        if destination.len() < (pointer_size * 2) as usize {
            return Err(invalid(path, "Any data does not fit its target layout"));
        }
        destination.fill(0);
        relocations.push(DataImageRelocation {
            offset,
            target: DataImageRelocationTarget::Allocation(type_info_symbol),
            addend: 0,
            callable: None,
            callable_signature: None,
        });
        relocations.push(DataImageRelocation {
            offset: offset
                .checked_add(pointer_size)
                .ok_or_else(|| DataImageError::Overflow { path: path.into() })?,
            target: DataImageRelocationTarget::Allocation(payload_symbol),
            addend: 0,
            callable: None,
            callable_signature: None,
        });
        Ok(())
    }

    fn encode_type_handle(
        &self,
        offset: u64,
        destination: &mut [u8],
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
    ) -> Result<(), DataImageError> {
        destination.fill(0);
        let target = match value {
            Value::Null => return Ok(()),
            Value::DataPointer { target, addend } if addend.checked_to_i64() == Some(0) => target,
            _ => return Err(invalid(path, "expected a Type_Info data pointer")),
        };
        if !self.reflection_root_bases.contains_key(target)
            && !self
                .ctfe_type_infos
                .as_ref()
                .is_some_and(|infos| infos.contains_key(target))
            && (!self.discovering_dependencies || self.roots.contains_key(target))
        {
            return Err(DataImageError::InvalidValue {
                path: path.into(),
                message: format!("type-info target `{target}` is not a registered Type_Info root"),
            });
        }
        relocations.push(DataImageRelocation {
            offset,
            target: DataImageRelocationTarget::Allocation(target.clone()),
            addend: 0,
            callable: None,
            callable_signature: None,
        });
        Ok(())
    }

    fn encode_string(
        &self,
        offset: u64,
        destination: &mut [u8],
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
    ) -> Result<(), DataImageError> {
        let Value::String(value) = value else {
            return Err(invalid(path, "expected string"));
        };
        destination.fill(0);
        if value.is_empty() {
            return Ok(());
        }
        let symbol = format!("{path}.__bytes");
        let backing_size = self
            .string_backing_sizes
            .get(&symbol)
            .copied()
            .ok_or_else(|| DataImageError::MissingValue { path: path.into() })?;
        let length = value.len() as u64;
        if length.checked_add(1) != Some(backing_size) {
            return Err(DataImageError::InvalidValue {
                path: path.into(),
                message: "string backing length changed during image construction".into(),
            });
        }
        let field = |name| {
            jai_semantic_model::descriptor_field_offset(&self.target, name)
                .expect("a string descriptor field")
        };
        relocations.push(DataImageRelocation {
            offset: offset + field("data"),
            target: DataImageRelocationTarget::Allocation(symbol),
            addend: 0,
            callable: None,
            callable_signature: None,
        });
        let count = field("count") as usize;
        write_integer(
            &mut destination[count..count + self.target.int_size() as usize],
            &BigInt::from(length),
        );
        Ok(())
    }

    fn encode_aggregate(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
        ty: TypeId,
        id: jai_semantic_model::AggregateId,
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
        inline_arrays: &BTreeMap<String, InlineArrayAllocation>,
    ) -> Result<(), DataImageError> {
        let definition = self
            .aggregates
            .get_finalized(id)
            .ok_or_else(|| {
                DataImageError::Layout(
                    LayoutError::MissingAggregate(format!("definition {} is not finalized", id.0))
                        .at_demand(self.types, self.aggregates, ty),
                )
            })?
            .clone();
        let kind = definition.key.kind;
        match kind {
            AggregateKind::Enum | AggregateKind::EnumFlags => {
                let underlying = definition
                    .underlying
                    .ok_or_else(|| invalid(path, "enum has no underlying type"))?;
                self.encode_value(
                    bytes,
                    offset,
                    underlying,
                    value,
                    path,
                    relocations,
                    inline_arrays,
                )
            },
            AggregateKind::Struct | AggregateKind::Union => {
                let Value::Aggregate(aggregate) = value else {
                    return Err(invalid(path, "aggregate requires an aggregate value"));
                };
                let fields = aggregate
                    .resolve_aggregate_fields(&definition)
                    .map_err(|error| invalid(path, error.to_string()))?;
                let layout_id = self.layout_of(ty)?;
                let layout = self.layout(layout_id)?.clone();
                for field in fields {
                    let layout_field = layout
                        .fields
                        .iter()
                        .find(|layout_field| layout_field.name == field.name)
                        .ok_or_else(|| {
                            invalid(path, "aggregate layout is missing a direct member")
                        })?;
                    self.encode_value(
                        bytes,
                        offset + layout_field.offset,
                        field.ty,
                        field.value,
                        &format!("{path}.{}", field.name),
                        relocations,
                        inline_arrays,
                    )?;
                }
                Ok(())
            },
            AggregateKind::Interface => Err(DataImageError::UnsupportedValue {
                path: path.into(),
                message: "interfaces have no static data representation".into(),
            }),
        }
    }

    fn encode_pointer(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
        pointee: TypeId,
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
        required_bytes: Option<u64>,
        inline_arrays: &BTreeMap<String, InlineArrayAllocation>,
    ) -> Result<(), DataImageError> {
        let destination_end = offset
            .checked_add(self.target.pointer_size())
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?
            as usize;
        if destination_end > bytes.len() {
            return Err(DataImageError::Overflow { path: path.into() });
        }
        if let Value::TypeInfo(info) = value {
            return self.encode_type_handle(
                offset,
                &mut bytes[offset as usize..destination_end],
                &Value::DataPointer {
                    target: info.id().image_symbol(),
                    addend: jai_semantic_model::ByteAddend::zero(),
                },
                path,
                relocations,
            );
        }
        if let Value::AbsolutePointer { address } = value {
            return self.write_absolute_pointer(bytes, offset, address, path);
        }
        let (target, addend) = match value {
            Value::Null => return Ok(()),
            Value::DataPointer { target, addend } => (target.clone(), addend.clone()),
            Value::FunctionRef {
                symbol,
                callable,
                signature,
            } if matches!(
                self.types.get(pointee),
                Some(Type::Primitive(PrimitiveType::Void))
            ) =>
            {
                relocations.push(DataImageRelocation {
                    offset,
                    target: DataImageRelocationTarget::Function(symbol.clone()),
                    addend: 0,
                    callable: Some(callable.as_ref().clone()),
                    callable_signature: *signature,
                });
                return Ok(());
            },
            _ => return Err(invalid(path, "expected a data-image pointer")),
        };
        let addend_i64 = addend
            .checked_to_i64()
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
        let allocation_bytes =
            self.allocation_extent_bytes(&target, inline_arrays, required_bytes.is_none())?;
        if let Some(required_bytes) = required_bytes {
            let start = u64::try_from(addend_i64)
                .map_err(|_| invalid(path, "array backing byte addend is negative"))?;
            let end = start
                .checked_add(required_bytes)
                .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
            if allocation_bytes.is_some_and(|extent| end > extent) {
                return Err(invalid(
                    path,
                    "array descriptor extent exceeds its backing allocation",
                ));
            }
        }
        relocations.push(DataImageRelocation {
            offset,
            target: DataImageRelocationTarget::Allocation(target),
            addend: addend_i64,
            callable: None,
            callable_signature: None,
        });
        Ok(())
    }

    fn allocation_extent_bytes(
        &mut self,
        target: &str,
        inline_arrays: &BTreeMap<String, InlineArrayAllocation>,
        unbounded_pointer: bool,
    ) -> Result<Option<u64>, DataImageError> {
        if let Some(extent) = self.compiler_extents.get(target) {
            return Ok(Some(*extent));
        }
        if let Some(allocation) = inline_arrays.get(target) {
            let layout_id = self.layout_of(allocation.element)?;
            let stride = self.layout(layout_id)?.size;
            let logical_size =
                stride
                    .checked_mul(allocation.count)
                    .ok_or_else(|| DataImageError::Overflow {
                        path: target.into(),
                    })?;
            let capacity_size =
                stride
                    .checked_mul(allocation.length)
                    .ok_or_else(|| DataImageError::Overflow {
                        path: target.into(),
                    })?;
            let retained_size = logical_size
                .checked_add(
                    allocation
                        .backing_tail
                        .as_ref()
                        .map_or(0, |tail| tail.len() as u64),
                )
                .ok_or_else(|| DataImageError::Overflow {
                    path: target.into(),
                })?;
            return Ok(Some(capacity_size.max(retained_size)));
        }
        if let Some(size) = self.string_backing_sizes.get(target) {
            return Ok(Some(*size));
        }
        let ty = match self.roots.get(target) {
            Some((_, RootValue::Value(Value::Machine { value, .. }))) => {
                return crate::machine::retained_machine_extent(value)
                    .map(Some)
                    .map_err(|fault| {
                        let source = fault.source_span();
                        DataImageError::InvalidValue {
                            path: target.into(),
                            message: fault.into_detail().message,
                        }
                        .at_source(source)
                    });
            },
            Some((_, RootValue::Argument(value))) => {
                return Ok(Some(value.0.representation().len() as u64));
            },
            Some((ty, _)) => *ty,
            None if self.discovering_dependencies
                || (self.open_allocation_fragment && unbounded_pointer) =>
            {
                return Ok(None);
            },
            None => {
                return Err(DataImageError::InvalidValue {
                    path: target.into(),
                    message: format!("pointer target `{target}` is not a data-image allocation"),
                });
            },
        };
        let layout_id = self.layout_of(ty)?;
        Ok(Some(self.layout(layout_id)?.size))
    }

    fn write_absolute_pointer(
        &self,
        bytes: &mut [u8],
        offset: u64,
        address: &BigInt,
        path: &str,
    ) -> Result<(), DataImageError> {
        if !jai_semantic_model::absolute_pointer_address_is_canonical(address, &self.target) {
            return Err(DataImageError::InvalidValue {
                path: path.into(),
                message: "absolute pointer address is outside the target pointer width".into(),
            });
        }
        let address = address
            .to_u64()
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
        let pointer_size = usize::try_from(self.target.pointer_size())
            .map_err(|_| DataImageError::Overflow { path: path.into() })?;
        if pointer_size > 8 {
            return Err(DataImageError::UnsupportedValue {
                path: path.into(),
                message: "absolute pointer exceeds the VM address width".into(),
            });
        }
        let end = offset
            .checked_add(self.target.pointer_size())
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?
            as usize;
        let start = offset as usize;
        let destination = bytes
            .get_mut(start..end)
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
        destination.copy_from_slice(&address.to_le_bytes()[..pointer_size]);
        Ok(())
    }

    fn encode_array_descriptor(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
        ty: TypeId,
        descriptor: Descriptor,
        value: &Value,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
        inline_arrays: &BTreeMap<String, InlineArrayAllocation>,
    ) -> Result<(), DataImageError> {
        let Value::ArrayDescriptor {
            ty: actual_ty,
            data,
            count,
            capacity,
            ..
        } = value
        else {
            return Err(invalid(
                path,
                "array descriptor requires an explicit data pointer and count",
            ));
        };
        if *actual_ty != ty && !self.same_underlying_type(*actual_ty, ty) {
            return Err(DataImageError::TypeMismatch {
                path: path.into(),
                expected: ty,
                actual: *actual_ty,
            });
        }
        let count = count.to_u64().ok_or_else(|| DataImageError::InvalidValue {
            path: path.into(),
            message: "array descriptor count is negative or out of range".into(),
        })?;
        let capacity = match (descriptor, capacity) {
            (Descriptor::View { .. }, None) => None,
            (Descriptor::View { .. }, Some(_)) => {
                return Err(invalid(path, "array view cannot carry a capacity"));
            },
            (Descriptor::Resizable { .. }, Some(capacity)) => Some(capacity.to_u64().ok_or_else(
                || DataImageError::InvalidValue {
                    path: path.into(),
                    message: "resizable array capacity is negative or out of range".into(),
                },
            )?),
            (Descriptor::Resizable { .. }, None) => {
                return Err(invalid(path, "resizable array requires a capacity"));
            },
        };
        if capacity.is_some_and(|capacity| count > capacity) {
            return Err(invalid(path, "array count exceeds capacity"));
        }
        if matches!(data.as_ref(), Value::Null)
            && (count != 0 || capacity.is_some_and(|capacity| capacity != 0))
        {
            return Err(invalid(
                path,
                "array descriptor with a nonzero extent has a null data pointer",
            ));
        }
        let (element, expected_size) = match descriptor {
            Descriptor::View { element } => (element, self.target.array_view_size()),
            Descriptor::Resizable { element } => (element, self.target.resizable_array_size()),
        };
        let end = offset
            .checked_add(expected_size)
            .ok_or_else(|| DataImageError::Overflow { path: path.into() })?
            as usize;
        if end > bytes.len() {
            return Err(DataImageError::Overflow { path: path.into() });
        }
        let target = self.target;
        let field = move |name| {
            jai_semantic_model::descriptor_field_offset(&target, name)
                .expect("an array descriptor field")
        };
        let data_offset = offset + field("data");
        let count_offset = offset + field("count");
        if !matches!(data.as_ref(), Value::Null) || count != 0 {
            let data = match data.as_ref() {
                Value::Aggregate(_) => Value::DataPointer {
                    target: format!("{path}.__data"),
                    addend: jai_semantic_model::ByteAddend::zero(),
                },
                data => data.clone(),
            };
            let element_layout_id = self.layout_of(element)?;
            let element_layout = self.layout(element_layout_id)?.size;
            let required_bytes = capacity
                .unwrap_or(count)
                .checked_mul(element_layout)
                .ok_or_else(|| DataImageError::Overflow {
                    path: format!("{path}.data"),
                })?;
            self.encode_pointer(
                bytes,
                data_offset,
                element,
                &data,
                &format!("{path}.data"),
                relocations,
                Some(required_bytes),
                inline_arrays,
            )?;
        }
        write_integer(
            &mut bytes[count_offset as usize..(count_offset + self.target.int_size()) as usize],
            &BigInt::from(count),
        );
        if let Some(capacity) = capacity {
            let allocated_offset = offset + field("allocated");
            write_integer(
                &mut bytes[allocated_offset as usize
                    ..(allocated_offset + self.target.int_size()) as usize],
                &BigInt::from(capacity),
            );
        }
        Ok(())
    }

    fn same_underlying_type(&self, left: TypeId, right: TypeId) -> bool {
        match (self.types.get(left), self.types.get(right)) {
            (Some(Type::Distinct { underlying, .. }), _) => {
                self.same_underlying_type(*underlying, right)
            },
            (_, Some(Type::Distinct { underlying, .. })) => {
                self.same_underlying_type(left, *underlying)
            },
            _ => left == right,
        }
    }
}

/// The two array kinds that live behind a descriptor; a fixed array is
/// stored inline and has none.
#[derive(Clone, Copy)]
enum Descriptor {
    /// `[] T`: data and count.
    View { element: TypeId },
    /// `[..] T`: data, count and the capacity allocated.
    Resizable { element: TypeId },
}

fn invalid(path: &str, message: impl Into<String>) -> DataImageError {
    DataImageError::InvalidValue {
        path: path.into(),
        message: message.into(),
    }
}

/// `value` in two's complement, as wide as `destination`.
fn write_integer(destination: &mut [u8], value: &BigInt) {
    if destination.len() <= 16
        && let Some(bytes) = value
            .to_i128()
            .map(i128::to_le_bytes)
            .or_else(|| value.to_u128().map(u128::to_le_bytes))
    {
        destination.copy_from_slice(&bytes[..destination.len()]);
        return;
    }
    let bits = destination.len() * 8;
    let modulus = BigInt::one() << bits;
    let mut normalized = value % &modulus;
    if normalized < BigInt::zero() {
        normalized += &modulus;
    }
    let (_, digits) = normalized.to_bytes_le();
    destination.fill(0);
    for (index, byte) in digits.into_iter().enumerate().take(destination.len()) {
        destination[index] = byte;
    }
}

#[test]
fn integer_bytes_truncate_and_sign_extend_across_native_width() {
    let mut bytes = [0; 17];
    write_integer(&mut bytes, &BigInt::from(-1));
    assert_eq!(bytes, [0xFF; 17]);
    write_integer(&mut bytes[..16], &BigInt::from(i128::MIN));
    assert_eq!(bytes[..16], i128::MIN.to_le_bytes());
    write_integer(&mut bytes[..16], &BigInt::from(u128::MAX));
    assert_eq!(bytes[..16], u128::MAX.to_le_bytes());
    write_integer(&mut bytes[..2], &BigInt::from(-65534));
    assert_eq!(bytes[..2], [2, 0]);
    write_integer(&mut bytes[..2], &((BigInt::one() << 130usize) + 3));
    assert_eq!(bytes[..2], [3, 0]);
}
