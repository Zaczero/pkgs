//! Selected member reads under the original value's memory and reference custody.

use jai_semantic_model::{LayoutStore, MemberPath, MemberStep};

use super::*;

impl OwnedReadProjection {
    /// Read an already-selected member path without reconstructing its source or
    /// copying its referent. Inline fields retain their original place; pointer
    /// steps read through the original storage authority. Descriptor contents
    /// retain the ordinary reflection-readiness requirement.
    ///
    /// A missing prerequisite leaves the original unchanged. This operation
    /// allocates no guest storage and executes no source expression.
    pub fn selected_place(
        &self,
        path: &MemberPath,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Self, Fault> {
        if path.root() != self.ty
            || self.image().universe_id() != Some(image.universe_id())
            || !self.image().target.same_semantics(image.target())
            || image.get_type(self.ty).is_none()
        {
            return Err(Fault::new(
                "selected member read has another root, universe or target",
            ));
        }
        let records = image.source_stores().image_records();
        let invalid = |error| Fault::new(format!("invalid selected member path: {error:?}"));
        let mut current = self.clone();
        let mut start = 0;
        let mut layouts = LayoutStore::new();
        for end in 0..=path.steps().len() {
            let dereference = path.steps().get(end).is_some_and(|step| {
                matches!(
                    step,
                    MemberStep::DereferenceBase | MemberStep::Dereference { .. }
                )
            });
            if end != path.steps().len() && !dereference {
                continue;
            }
            let prefix = path.prefix(start).expect("selected path prefix");
            let segment = path
                .prefix(end)
                .expect("selected path segment")
                .relative_to(&records, &prefix, None)
                .map_err(invalid)?;
            let ty = segment.target_type(&records, None).map_err(invalid)?;
            if image.get_type(ty).is_none() {
                return Err(Fault::new(
                    "selected member type is outside its qualified image",
                ));
            }
            if end != start {
                let range = layouts
                    .selected_member_range_image(&records, &segment, image.target())
                    .map_err(Fault::layout)?
                    .ok_or_else(|| Fault::new("inline member segment contains a pointer step"))?;
                current = match current.projected_place(range.clone(), ty, Arc::clone(&image))? {
                    Some(place) => place,
                    None => {
                        let value = current
                            .value
                            .project(range)
                            .map_err(memory::representation_fault)?;
                        current.with_normalized_representation(value, ty, Arc::clone(&image))?
                    },
                };
            }
            if dereference {
                let after = path.prefix(end + 1).expect("selected pointer step");
                let pointee = after.target_type(&records, None).map_err(invalid)?;
                current = current.pointed_place(pointee, Arc::clone(&image))?;
                start = end + 1;
            }
        }
        Ok(current)
    }

    fn pointed_place(
        &self,
        pointee: TypeId,
        image: Arc<jai_jir::FrozenSemanticImage>,
    ) -> Result<Self, Fault> {
        if image.get_type(pointee).is_none() {
            return Err(Fault::new(
                "selected pointee is outside its qualified image",
            ));
        }
        let width = image.target().pointer_size() as usize;
        let storage = match memory::interpreted_reference(&self.value, 0..width)
            .map_err(memory::representation_fault)?
        {
            ReferenceObservation::Complete(ReferenceInterpretation::Storage(reference)) => {
                reference.clone()
            },
            ReferenceObservation::Complete(ReferenceInterpretation::Reflection(reference)) => {
                reference.storage.clone()
            },
            ReferenceObservation::Complete(ReferenceInterpretation::Type(reference)) => {
                reference.storage.clone()
            },
            _ => {
                return Err(Fault::new(
                    "selected pointer read has no complete original storage authority",
                ));
            },
        };
        let mut layouts = LayoutStore::new();
        let layout = layouts
            .layout_of_image(
                &image.source_stores().image_records(),
                pointee,
                image.target(),
            )
            .map_err(Fault::layout)?;
        let layout = layouts.get(layout).expect("selected pointee layout");
        let value = self.memory.with_owner(|owner| {
            storage.validate_view_extent(owner, layout.size, layout.align)?;
            owner.read_reference(&storage, layout.size)
        })?;
        Ok(Self {
            value: Arc::new(value),
            memory: self.memory.clone(),
            image,
            ty: pointee,
            machine: self.machine,
            source: Arc::new(ProjectionSource::StoredElement {
                original: Arc::new(self.clone()),
                storage,
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{
        DescriptorFieldIdentity, PrimitiveType, SemanticStoreOwner, TargetSpec, Type,
    };

    use super::*;

    #[test]
    fn selected_pointer_read_keeps_the_original_backing_after_creator_retirement() {
        let owner = SemanticStoreOwner::new();
        let mut stores = owner.snapshot().builder();
        let scalar = stores.types.intern(Type::Primitive(PrimitiveType::S32));
        let count = stores.types.intern(Type::Primitive(PrimitiveType::S64));
        let array = stores.types.intern(Type::FixedArray {
            element: scalar,
            length: 2,
        });
        let view = stores.types.intern(Type::ArrayView { element: scalar });
        let pointer = stores.types.intern(Type::Pointer {
            pointee: scalar,
            typed: true,
        });
        let source = stores.finish();
        let records = source.image_records();
        let code = jai_codetree::CodeTreeStore::new();
        let image = Arc::new(
            jai_jir::FrozenSemanticImage::from_image_records_with_roots(
                &records,
                TargetSpec::linux_x86_64(),
                jai_semantic_model::MetadataOwnerId::from(code.owner()),
                [],
                [],
                jai_jir::FrozenSemanticRoots::from_type_ids([scalar, count, array, view, pointer])
                    .with_layout_types([scalar, array, view, pointer]),
                std::iter::empty::<&jai_jir::Function>(),
            )
            .unwrap(),
        );
        let mut machine = Machine::new().unwrap();
        let mut placement = crate::machine::ProducedValuePlacement::new(
            Arc::clone(&image),
            array,
            crate::machine::ProducedValueInput::Value(crate::Value::Aggregate(
                crate::AggregateValue {
                    ty: array,
                    fields: std::collections::BTreeMap::from([
                        (
                            crate::AggregateKey::Index(0),
                            crate::Value::Integer(37.into()),
                        ),
                        (
                            crate::AggregateKey::Index(1),
                            crate::Value::Integer(91.into()),
                        ),
                    ]),
                },
            )),
        )
        .unwrap();
        let backing = placement.advance(&mut machine).unwrap();
        let original_start = backing.source_range().start;
        let mut descriptor = crate::machine::ProducedValuePlacement::new(
            Arc::clone(&image),
            view,
            crate::machine::ProducedValueInput::Value(crate::Value::ArrayDescriptor {
                ty: view,
                data: Box::new(crate::Value::Machine {
                    ty: array,
                    value: crate::machine::MachineValue::from_projection(backing),
                }),
                count: 2.into(),
                capacity: None,
                allocator: None,
                backing_tail: None,
            }),
        )
        .unwrap();
        let read = descriptor.advance(&mut machine).unwrap();
        let count_value = crate::machine::ExecutionArgument::folded_scalar(
            &jai_semantic_model::ConstantValue::Integer(1.into()),
            crate::machine::ScalarRepresentation::Integer(
                jai_semantic_model::IntegerRepresentation {
                    bits: 64,
                    signed: true,
                },
            ),
        )
        .unwrap()
        .unwrap();
        let mut overlay = crate::machine::ProducedValuePlacement::new(
            Arc::clone(&image),
            view,
            crate::machine::ProducedValueInput::Fields {
                baseline: crate::machine::ProducedValueBaseline::Original(
                    crate::machine::ExecutionArgument::returned(
                        crate::machine::MachineValue::from_projection(read.clone()),
                    ),
                ),
                fields: vec![crate::machine::ProducedValueField {
                    offset: jai_semantic_model::descriptor_field_offset(image.target(), "count")
                        .unwrap(),
                    ty: count,
                    value: count_value,
                }],
            },
        )
        .unwrap();
        let overridden = overlay.advance(&mut machine).unwrap();
        assert_eq!(read.array_view_count().unwrap(), 2);
        assert_eq!(overridden.array_view_count().unwrap(), 1);
        let data_path = MemberPath::new(view)
            .then_descriptor_field(&records, DescriptorFieldIdentity::Data, pointer, None)
            .unwrap();
        let path = data_path.dereference_base_pointer(&records, None).unwrap();
        drop(descriptor);
        drop(overlay);
        drop(placement);
        drop(machine);
        let data = read.selected_place(&data_path, Arc::clone(&image)).unwrap();
        let default_element = overridden
            .array_view()
            .unwrap()
            .unwrap()
            .element(0)
            .unwrap()
            .unwrap();
        assert_eq!(
            default_element.source_range(),
            original_start..original_start + 4,
            "an explicit override shallow-copies the actual default referent"
        );
        let displaced = crate::machine::ExecutionArgument::returned(
            crate::machine::MachineValue::from_projection(data),
        )
        .offset_pointer(4)
        .unwrap();
        let second = displaced
            .selected_place(
                &MemberPath::new(pointer)
                    .dereference_base_pointer(&records, None)
                    .unwrap(),
                Arc::clone(&image),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            second.source_range(),
            original_start + 4..original_start + 8
        );
        let selected = read.selected_place(&path, image).unwrap();
        assert_eq!(selected.ty(), scalar);
        assert_eq!(selected.source_range(), original_start..original_start + 4);
        let value = crate::machine::ExecutionArgument::returned(
            crate::machine::MachineValue::from_projection(selected),
        )
        .scalar_constant(crate::machine::ScalarRepresentation::Integer(
            jai_semantic_model::IntegerRepresentation {
                bits: 32,
                signed: true,
            },
        ))
        .unwrap();
        assert_eq!(
            value,
            Some(jai_semantic_model::ConstantValue::Integer(37.into()))
        );
        let value = crate::machine::ExecutionArgument::returned(
            crate::machine::MachineValue::from_projection(second),
        )
        .scalar_constant(crate::machine::ScalarRepresentation::Integer(
            jai_semantic_model::IntegerRepresentation {
                bits: 32,
                signed: true,
            },
        ))
        .unwrap();
        assert_eq!(
            value,
            Some(jai_semantic_model::ConstantValue::Integer(91.into()))
        );
    }
}
