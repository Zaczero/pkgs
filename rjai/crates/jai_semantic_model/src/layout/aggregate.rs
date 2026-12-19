//! Struct, union and enum layout: member placement, overlay groups, member
//! projection and compiler-owned carrier storage.

use std::sync::Arc;

use jai_base::PlacementStep;

use super::{
    FieldLayout, LayoutError, LayoutFieldOrigin, LayoutFieldRole, LayoutOverlayGroup, LayoutStore,
    OverlayBacking, Shape, TargetSpec, align_up,
};
use crate::{
    AggregateKind, AggregateStore, FieldMemberRef, SemanticImageRecords, SemanticRecords, Type,
    TypeGraph, TypeId, TypeInterner,
};

fn member_type_id(
    graph: &TypeGraph<'_>,
    member: FieldMemberRef<'_>,
) -> Result<TypeId, LayoutError> {
    graph.field_type(member).ok_or_else(|| {
        LayoutError::UnsupportedType(format!(
            "aggregate member `{}` has a type pending per-instance completion",
            member.name()
        ))
    })
}

fn member_origin(member: FieldMemberRef<'_>) -> LayoutFieldOrigin {
    LayoutFieldOrigin::Member(member.identity())
}

fn field_records(
    definition: &crate::AggregateDef,
) -> Result<crate::FieldMembersRef<'_>, LayoutError> {
    definition.field_records().map_err(|error| {
        LayoutError::UnsupportedType(format!(
            "aggregate {} has no completed physical field product: {error}",
            definition.key.qualified_name
        ))
    })
}

impl LayoutStore {
    /// Lay out compiler-owned aggregate storage from semantic fields using the
    /// same target alignment rules as an ordinary struct.
    pub fn return_carrier_layout(
        &mut self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        fields: &[TypeId],
        target: &TargetSpec,
    ) -> Result<(u64, u64, Vec<u64>), LayoutError> {
        self.return_carrier_layout_graph(&TypeGraph::Stores { types, aggregates }, fields, target)
    }

    /// Lay out compiler-owned return storage from a semantic records view.
    pub fn return_carrier_layout_records(
        &mut self,
        records: &SemanticRecords<'_>,
        fields: &[TypeId],
        target: &TargetSpec,
    ) -> Result<(u64, u64, Vec<u64>), LayoutError> {
        self.return_carrier_layout_graph(&TypeGraph::Records(records), fields, target)
    }

    fn return_carrier_layout_graph(
        &mut self,
        graph: &TypeGraph<'_>,
        fields: &[TypeId],
        target: &TargetSpec,
    ) -> Result<(u64, u64, Vec<u64>), LayoutError> {
        self.compute_return_carrier_layout(graph, fields, target)
            .map_err(|error| match fields.first() {
                Some(ty) => graph.at_demand(error, *ty),
                None => LayoutError::Demand {
                    failure: Box::new(error.clone().into_failure()),
                    error: Box::new(error),
                },
            })
    }

    fn compute_return_carrier_layout(
        &mut self,
        graph: &TypeGraph<'_>,
        fields: &[TypeId],
        target: &TargetSpec,
    ) -> Result<(u64, u64, Vec<u64>), LayoutError> {
        let mut size = 0u64;
        let mut align = 1u64;
        let mut offsets = Vec::with_capacity(fields.len());
        for ty in fields {
            let id = self.layout_of_graph(graph, *ty, target)?;
            let layout = self.get(id).ok_or_else(|| {
                LayoutError::UnsupportedType("published aggregate field layout disappeared".into())
            })?;
            size = align_up(size, layout.align)?;
            offsets.push(size);
            size = size
                .checked_add(layout.size)
                .ok_or_else(|| LayoutError::Overflow("aggregate carrier".into()))?;
            align = align.max(layout.align);
        }
        Ok((align_up(size, align)?, align, offsets))
    }

    /// Resolve a semantic member path to its byte displacement within the
    /// owner member and return that member's full extent.
    pub fn member_path_layout(
        &mut self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        owner_type: TypeId,
        members: &[PlacementStep],
        target: &TargetSpec,
    ) -> Result<(u64, u64), LayoutError> {
        let graph = TypeGraph::Stores { types, aggregates };
        let owner_layout = self.layout_of_graph(&graph, owner_type, target)?;
        self.member_path_in_layout(&graph, owner_type, owner_layout, members)
            .map_err(|error| graph.at_demand(error, owner_type))
    }

    pub fn member_path_layout_records(
        &mut self,
        records: &crate::SemanticRecords<'_>,
        owner_type: TypeId,
        members: &[PlacementStep],
        target: &TargetSpec,
    ) -> Result<(u64, u64), LayoutError> {
        let graph = TypeGraph::Records(records);
        let owner_layout = self.layout_of_graph(&graph, owner_type, target)?;
        self.member_path_in_layout(&graph, owner_type, owner_layout, members)
            .map_err(|error| graph.at_demand(error, owner_type))
    }

    pub fn member_path_layout_source_body(
        &mut self,
        source: &crate::SourceBodyRecords<'_>,
        owner_type: TypeId,
        members: &[PlacementStep],
        target: &TargetSpec,
    ) -> Result<(u64, u64), LayoutError> {
        let graph = TypeGraph::SourceBody(source);
        let owner_layout = self.layout_of_graph(&graph, owner_type, target)?;
        self.member_path_in_layout(&graph, owner_type, owner_layout, members)
            .map_err(|error| graph.at_demand(error, owner_type))
    }

    fn member_path_in_layout(
        &self,
        graph: &TypeGraph<'_>,
        owner_type: TypeId,
        owner_layout: super::LayoutId,
        members: &[PlacementStep],
    ) -> Result<(u64, u64), LayoutError> {
        let mut layout = self.get(owner_layout).ok_or_else(|| {
            LayoutError::UnsupportedType("member owner layout disappeared".into())
        })?;
        let owner_size = layout.size;
        let mut aggregate_type = owner_type;
        let mut offset = 0u64;
        let mut previous_member = None;
        for (index, step) in members.iter().enumerate() {
            let ordinal = match step {
                PlacementStep::Field(ordinal) => ordinal,
                PlacementStep::FixedElement(element_index) => {
                    let mut record = graph
                        .type_record(aggregate_type)
                        .ok_or(LayoutError::MissingType(aggregate_type))?;
                    while let Type::Distinct { underlying, .. } = record.as_ref() {
                        record = graph
                            .type_record(*underlying)
                            .ok_or(LayoutError::MissingType(*underlying))?;
                    }
                    let Type::FixedArray { element, length } = record.as_ref() else {
                        return Err(LayoutError::UnsupportedType(
                            "indexed placement requires a fixed array".into(),
                        ));
                    };
                    if element_index >= length {
                        return Err(LayoutError::UnsupportedType(
                            "placement index exceeds its array extent".into(),
                        ));
                    }
                    // Resolving the owning array also resolved its element for this target.
                    layout = self
                        .completed_layout(*element)
                        .ok_or(LayoutError::MissingType(*element))?;
                    offset = element_index
                        .checked_mul(layout.size)
                        .and_then(|delta| offset.checked_add(delta))
                        .ok_or_else(|| LayoutError::Overflow("placement path".into()))?;
                    aggregate_type = *element;
                    continue;
                },
            };
            let aggregate_id = aggregate_definition_id(graph, aggregate_type).map_err(|error| {
                match previous_member {
                    Some((aggregate, ordinal)) => error.in_member(aggregate, ordinal),
                    None => error,
                }
            })?;
            let definition = graph
                .aggregate_layout_record(aggregate_id)
                .ok_or_else(|| {
                    LayoutError::MissingAggregate(format!(
                        "definition {} is not finalized",
                        aggregate_id.0
                    ))
                })
                .map_err(|error| error.in_member(aggregate_id, *ordinal as usize))?;
            let member = field_records(&definition)?
                .get(*ordinal as usize)
                .ok_or_else(|| {
                    LayoutError::UnsupportedType(format!(
                        "placement path has unknown member ordinal {ordinal}"
                    ))
                })?;
            let field = layout
                .fields
                .iter()
                .find(|field| field.name == member.name())
                .ok_or_else(|| {
                    LayoutError::UnsupportedType(format!(
                        "placement path member `{}` has no layout field",
                        member.name()
                    ))
                })
                .map_err(|error| error.in_member(aggregate_id, *ordinal as usize))?;
            offset = offset
                .checked_add(field.offset)
                .ok_or_else(|| LayoutError::Overflow("placement path".into()))
                .map_err(|error| error.in_member(aggregate_id, *ordinal as usize))?;
            aggregate_type = graph
                .field_type(member)
                .ok_or_else(|| {
                    LayoutError::UnsupportedType(format!(
                        "placement path member `{}` has no completed type",
                        member.name()
                    ))
                })
                .map_err(|error| error.in_member(aggregate_id, *ordinal as usize))?;
            previous_member = Some((aggregate_id, *ordinal as usize));
            if index + 1 < members.len() {
                layout = self
                    .get(field.layout)
                    .ok_or_else(|| {
                        LayoutError::UnsupportedType("placement path layout disappeared".into())
                    })
                    .map_err(|error| error.in_member(aggregate_id, *ordinal as usize))?;
            }
        }
        Ok((offset, owner_size))
    }

    /// Called only after placement has resolved the anchor and checked its path.
    fn member_role(
        &self,
        graph: &TypeGraph<'_>,
        fields: &[FieldLayout],
        placement: &crate::AggregateMemberPlacement,
    ) -> LayoutFieldRole {
        let Some(path) = placement.resolved_path() else {
            return LayoutFieldRole::Physical {
                overlay_group: None,
            };
        };
        let anchor = &fields[path.owner as usize];
        let overlay_group = Arc::new(LayoutOverlayGroup {
            anchor: anchor.name.clone(),
            offset: anchor.offset,
            size: 0,
        });
        if !placement.is_overlay() {
            return LayoutFieldRole::Physical {
                overlay_group: Some(overlay_group),
            };
        }
        let backing = if path.members.is_empty()
            && self
                .type_of(anchor.layout)
                .and_then(|ty| graph.type_record(ty))
                .is_some_and(|ty| matches!(&*ty, Type::Primitive(crate::PrimitiveType::Void)))
        {
            OverlayBacking::Marker
        } else {
            OverlayBacking::Typed
        };
        LayoutFieldRole::OverlayAlias {
            overlay_group,
            backing,
        }
    }

    fn placement_offset(
        &self,
        graph: &TypeGraph<'_>,
        definition: &crate::AggregateDef,
        fields: &[FieldLayout],
        member: FieldMemberRef<'_>,
        path: &crate::AggregateMemberPath,
        placed_size: u64,
    ) -> Result<u64, LayoutError> {
        let owner = field_records(definition)?.get(path.owner as usize);
        let owner_name = owner.map_or("<unknown>", |member| member.name());
        let owner_field = fields.get(path.owner as usize).ok_or_else(|| {
            LayoutError::UnsupportedType(format!(
                "member {} places relative to unknown anchor {owner_name}",
                member.name()
            ))
        })?;
        let owner = owner.ok_or_else(|| {
            LayoutError::UnsupportedType(format!(
                "member {} places relative to unknown anchor {owner_name}",
                member.name()
            ))
        })?;
        let (relative_offset, owner_size) = self.member_path_in_layout(
            graph,
            member_type_id(graph, owner)?,
            owner_field.layout,
            &path.members,
        )?;
        let offset = owner_field
            .offset
            .checked_add(relative_offset)
            .ok_or_else(|| {
                LayoutError::Overflow(format!("struct {}", definition.key.qualified_name))
            })?;
        if !path.members.is_empty()
            && relative_offset
                .checked_add(placed_size)
                .is_none_or(|end| end > owner_size)
        {
            return Err(LayoutError::PlacementOutOfBounds(Box::new(
                super::PlacementExtentError {
                    member: member.name().to_owned(),
                    owner: owner_name.into(),
                    offset,
                    size: placed_size,
                    owner_size,
                },
            )));
        }
        Ok(offset)
    }

    /// Compute a struct member without requiring unrelated trailing members to
    /// have a runtime layout. This is used while semantic headers are still
    /// being assembled; the complete aggregate layout remains strict.
    ///
    /// Finalized unions cannot be queried as a prefix: payload offset depends
    /// on every alternative's alignment. Reuse the strict `layout_of` overlay
    /// and select the named field.
    pub fn member_layout_of(
        &mut self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        ty: TypeId,
        name: &str,
        target: &TargetSpec,
    ) -> Result<FieldLayout, LayoutError> {
        let graph = TypeGraph::Stores { types, aggregates };
        self.compute_member_layout(&graph, ty, name, target)
            .map_err(|error| graph.at_demand(error.in_type(ty), ty))
    }

    pub fn member_layout_of_records(
        &mut self,
        records: &SemanticRecords<'_>,
        ty: TypeId,
        name: &str,
        target: &TargetSpec,
    ) -> Result<FieldLayout, LayoutError> {
        let graph = TypeGraph::Records(records);
        self.compute_member_layout(&graph, ty, name, target)
            .map_err(|error| graph.at_demand(error.in_type(ty), ty))
    }

    pub fn member_layout_of_image_records(
        &mut self,
        records: &SemanticImageRecords<'_>,
        ty: TypeId,
        name: &str,
        target: &TargetSpec,
    ) -> Result<FieldLayout, LayoutError> {
        let graph = TypeGraph::Image(records);
        self.compute_member_layout(&graph, ty, name, target)
            .map_err(|error| graph.at_demand(error.in_type(ty), ty))
    }

    fn compute_member_layout(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        name: &str,
        target: &TargetSpec,
    ) -> Result<FieldLayout, LayoutError> {
        let type_record = graph.type_record(ty).ok_or(LayoutError::MissingType(ty))?;
        if let Some(view) = crate::descriptor_records::descriptor_record_view_graph(graph, ty)
            .map_err(|error| LayoutError::UnsupportedType(error.to_string()))?
        {
            let field = view
                .fields_graph(graph, self, target)
                .map_err(|error| match error {
                    crate::DescriptorRecordError::Layout(error) => error,
                    error => LayoutError::UnsupportedType(error.to_string()),
                })?
                .into_iter()
                .find(|field| field.name == name)
                .ok_or_else(|| {
                    LayoutError::UnsupportedType(format!("descriptor has no member `{name}`"))
                })?;
            let field_type = graph.find_type(&field.ty).ok_or_else(|| {
                LayoutError::UnsupportedType(format!(
                    "descriptor member `{name}` has no admitted type"
                ))
            })?;
            let layout = self.layout_of_graph(graph, field_type, target)?;
            return Ok(FieldLayout {
                name: field.name,
                offset: field.offset,
                layout,
                role: LayoutFieldRole::Physical {
                    overlay_group: None,
                },
                origin: match field.identity {
                    crate::DescriptorFieldIdentity::Member(member) => {
                        LayoutFieldOrigin::Member(member)
                    },
                    _ => LayoutFieldOrigin::CompilerOwned,
                },
            });
        }
        let Type::Aggregate {
            definition: aggregate_id,
            ..
        } = type_record.as_ref()
        else {
            return Err(LayoutError::UnsupportedType(
                "member layout requires a struct".into(),
            ));
        };
        let aggregate_id = *aggregate_id;
        let definition = graph.aggregate_layout_record(aggregate_id).ok_or_else(|| {
            LayoutError::MissingAggregate(format!("definition {} is not finalized", aggregate_id.0))
        })?;
        if definition.key.kind == AggregateKind::Union {
            let aggregate_name = definition.key.qualified_name.clone();
            let layout_id = self.layout_of_graph(graph, ty, target)?;
            return self
                .get(layout_id)
                .and_then(|layout| {
                    layout
                        .fields
                        .iter()
                        .find(|field| field.name == name)
                        .cloned()
                })
                .ok_or_else(|| {
                    LayoutError::UnsupportedType(format!(
                        "union {aggregate_name} has no member {name}"
                    ))
                });
        }
        if definition.key.kind != AggregateKind::Struct {
            return Err(LayoutError::UnsupportedType(
                "member layout requires a struct".into(),
            ));
        }
        self.begin_observation(graph, target);
        // A later alias can change an earlier member's overlay group in the
        // complete layout. Replay those prefixes to preserve partial observation.
        if let Some(layout) = self.completed_layout(ty)
            && let Some(field) = layout.fields.iter().find(|field| field.name == name)
            && field.role.overlay_group().is_none()
        {
            return Ok(field.clone());
        }
        let mut stack = super::store::LayoutPath::default();
        let (mut fields, _) = self.place_struct_fields(
            graph,
            aggregate_id,
            &definition,
            target,
            &mut stack,
            Some(name),
        )?;
        fields
            .pop()
            .filter(|field| field.name == name)
            .ok_or_else(|| {
                LayoutError::UnsupportedType(format!(
                    "struct {} has no member {name}",
                    definition.key.qualified_name
                ))
            })
    }

    /// A named lookup stops at its member, without resolving any later fields.
    /// Both that prefix and the final record advance the same physical cursor.
    /// #place rewinds this cursor for subsequent fields; #overlay leaves it alone.
    fn place_struct_fields(
        &mut self,
        graph: &TypeGraph<'_>,
        id: crate::AggregateId,
        definition: &crate::AggregateDef,
        target: &TargetSpec,
        stack: &mut super::store::LayoutPath,
        through: Option<&str>,
    ) -> Result<(Vec<FieldLayout>, jai_base::RecordExtent), LayoutError> {
        let mut extent = jai_base::RecordExtent::default();
        let mut fields: Vec<FieldLayout> = Vec::new();
        let member_records = field_records(definition)?;
        for (ordinal, member) in member_records.iter().enumerate() {
            let member_name = member.name();
            let member_type =
                member_type_id(graph, member).map_err(|error| error.in_member(id, ordinal))?;
            let child_id = self
                .resolve(graph, member_type, target, stack)
                .map_err(|error| error.in_member(id, ordinal))?;
            let child = self.get(child_id).expect("resolved member layout");
            let member_layout = member.layout();
            if member_layout.placement.is_unresolved_authored() {
                return Err(
                    LayoutError::UnresolvedPlacement(member_name.to_owned()).in_member(id, ordinal)
                );
            }
            let placement = member_layout.placement.resolved_path();
            let member_align = definition
                .alignment_rules()
                .member(child.align, member_layout.alignment);
            if member_align == 0 || !member_align.is_power_of_two() {
                return Err(LayoutError::InvalidAlignment(member_align).in_member(id, ordinal));
            }
            let field_offset = if let Some(placement) = placement {
                self.placement_offset(graph, definition, &fields, member, placement, child.size)
                    .map_err(|error| error.in_member(id, ordinal))?
            } else {
                align_up(extent.cursor(), member_align)
                    .map_err(|error| error.in_member(id, ordinal))?
            };
            if !definition.no_padding && field_offset % member_align != 0 {
                return Err(LayoutError::MisalignedPlacement {
                    member: member_name.to_owned(),
                    offset: field_offset,
                    alignment: member_align,
                }
                .in_member(id, ordinal));
            }
            let end = field_offset
                .checked_add(child.size)
                .ok_or_else(|| {
                    LayoutError::Overflow(format!("struct {}", definition.key.qualified_name))
                })
                .map_err(|error| error.in_member(id, ordinal))?;
            if let Some(extent) = definition.context_extent {
                let needed = end;
                if needed > extent.bytes() {
                    return Err(LayoutError::ContextExtentExceeded {
                        needed,
                        reserved: extent.bytes(),
                    }
                    .in_member(id, ordinal));
                }
            }
            let role = self.member_role(graph, &fields, &member_layout.placement);
            match &role {
                LayoutFieldRole::Physical { .. } => extent.field(end, member_align),
                LayoutFieldRole::OverlayAlias {
                    backing: OverlayBacking::Marker,
                    ..
                } => extent.marker_view(end, member_align),
                LayoutFieldRole::OverlayAlias {
                    backing: OverlayBacking::Typed,
                    ..
                } => extent.typed_alias(end),
            }
            fields.push(FieldLayout {
                name: member_name.to_owned(),
                origin: member_origin(member),
                offset: field_offset,
                layout: child_id,
                role,
            });
            if through == Some(member_name) {
                break;
            }
        }
        Ok((fields, extent))
    }

    /// Complete only full records: a later alias can change an earlier field's group.
    fn complete_overlay_groups(&self, fields: &mut [FieldLayout]) {
        struct Group {
            placement: Arc<LayoutOverlayGroup>,
            alias_end: Option<u64>,
        }
        impl Group {
            fn key(&self) -> (u64, &str) {
                (self.placement.offset, &self.placement.anchor)
            }

            fn find(groups: &[Self], offset: u64, name: &str) -> Option<usize> {
                groups
                    .binary_search_by(|group| group.key().cmp(&(offset, name)))
                    .ok()
            }
        }

        // Placement already checked every field end. Aliases of the same anchor
        // cover from the anchor (even for nested paths) to the furthest alias end.
        let end = |offset: u64, layout| offset + self.get(layout).expect("placed field").size;
        let mut groups = Vec::new();
        for field in fields.iter() {
            if let Some(group) = field.role.shared_group() {
                groups.push(Group {
                    placement: group.clone(),
                    alias_end: matches!(field.role, LayoutFieldRole::OverlayAlias { .. })
                        .then(|| end(field.offset, field.layout)),
                });
            }
        }
        if groups.is_empty() {
            return;
        }
        groups.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
        groups.dedup_by(|next, kept| {
            if next.key() != kept.key() {
                return false;
            }
            kept.alias_end = kept.alias_end.max(next.alias_end);
            true
        });

        // Sweep by byte offset and keep the two furthest distinct groups.
        // Exactly one covers the field iff only the longest reaches its end.
        let mut pending = groups.iter().peekable();
        let mut longest: Option<(u64, &Arc<LayoutOverlayGroup>)> = None;
        let mut second = None;
        let infer = |field: &mut FieldLayout| {
            let LayoutFieldRole::Physical { overlay_group } = &mut field.role else {
                return;
            };
            if let Some(index) = Group::find(&groups, field.offset, &field.name) {
                let direct = &groups[index];
                // An alias anchor overrides relative placement, a physical anchor does not.
                if direct.alias_end.is_some() || overlay_group.is_none() {
                    *overlay_group = Some(direct.placement.clone());
                }
                return;
            }
            if overlay_group.is_some() {
                return;
            }
            while let Some(group) = pending.next_if(|group| group.placement.offset <= field.offset)
            {
                let Some(limit) = group.alias_end else {
                    continue;
                };
                if longest.is_none_or(|(best, _)| limit > best) {
                    second = longest.map(|(best, _)| best);
                    longest = Some((limit, &group.placement));
                } else {
                    second = second.max(Some(limit));
                }
            }
            if let Some((limit, group)) = longest {
                let field_end = end(field.offset, field.layout);
                if field_end <= limit && second.is_none_or(|other| other < field_end) {
                    *overlay_group = Some(group.clone());
                }
            }
        };
        // A #place rewind can put later physical fields before the last
        // swept alias. Sort references only when this sweep would go backwards.
        if groups.iter().any(|group| group.alias_end.is_some())
            && !fields
                .iter()
                .filter(|field| {
                    matches!(field.role, LayoutFieldRole::Physical {
                        overlay_group: None
                    })
                })
                .is_sorted_by_key(|field| field.offset)
        {
            let mut ordered: Vec<_> = fields.iter_mut().collect();
            ordered.sort_unstable_by_key(|field| field.offset);
            ordered.into_iter().for_each(infer);
        } else {
            fields.iter_mut().for_each(infer);
        }

        // Size by final membership, not alias coverage. Publish one Arc per key.
        let lookup = |groups: &[Group], group: &LayoutOverlayGroup| {
            Group::find(groups, group.offset, &group.anchor).expect("placed group")
        };
        for field in fields.iter() {
            if let Some(group) = field.role.overlay_group() {
                let index = lookup(&groups, group);
                let complete = Arc::make_mut(&mut groups[index].placement);
                complete.size = complete
                    .size
                    .max(end(field.offset, field.layout).saturating_sub(group.offset));
            }
        }
        for field in fields {
            let group = match &mut field.role {
                LayoutFieldRole::Physical { overlay_group } => overlay_group.as_mut(),
                LayoutFieldRole::OverlayAlias { overlay_group, .. } => Some(overlay_group),
            };
            if let Some(group) = group {
                *group = groups[lookup(&groups, group)].placement.clone();
            }
        }
    }

    pub(super) fn aggregate_layout(
        &mut self,
        graph: &TypeGraph<'_>,
        id: crate::AggregateId,
        target: &TargetSpec,
        stack: &mut super::store::LayoutPath,
    ) -> Result<Shape, LayoutError> {
        let definition = graph.aggregate_layout_record(id).ok_or_else(|| {
            LayoutError::MissingAggregate(format!(
                "definition {} has no admitted layout Shape; selected nominal: {:?}",
                id.0,
                graph.aggregate_identity(id)
            ))
        })?;
        let kind = definition.key.kind;
        let name = definition.key.qualified_name.clone();
        match kind {
            AggregateKind::Struct => {
                let (mut fields, extent) =
                    self.place_struct_fields(graph, id, &definition, target, stack, None)?;
                let aggregate_align = extent.alignment(definition.alignment_rules());
                let size = if let Some(extent) = definition.context_extent {
                    // Capacity limits field placement; value size must also be a
                    // multiple of alignment so arrays and enclosing values align.
                    align_up(extent.bytes(), aggregate_align)?
                } else {
                    align_up(extent.unpadded_size(), aggregate_align)?
                };
                if extent.alias_overflow(size).is_some() {
                    // Error path only: recover the first offending member in
                    // declaration order without retaining a second alias list.
                    for field in fields.iter().filter(|f| f.role.is_typed_alias()) {
                        let child = self.get(field.layout).expect("placed field");
                        if field.offset + child.size > size {
                            return Err(LayoutError::OverlayOutOfBounds {
                                member: field.name.clone(),
                                offset: field.offset,
                                size: child.size,
                                storage_size: size,
                            });
                        }
                    }
                    unreachable!("alias extent comes from a placed field");
                }
                self.complete_overlay_groups(&mut fields);
                Ok(Shape {
                    size,
                    align: aggregate_align,
                    fields,
                })
            },
            AggregateKind::Union => {
                let (tag_size, mut align, mut fields) = if let Some(tag) = &definition.union_tag {
                    let tag_id = self.resolve(graph, tag.ty, target, stack)?;
                    let tag_shape = self.get(tag_id).expect("resolved tag layout");
                    (
                        tag_shape.size,
                        definition.alignment_rules().member(tag_shape.align, None),
                        vec![FieldLayout {
                            name: tag.name.clone(),
                            origin: LayoutFieldOrigin::UnionTag(id),
                            offset: 0,
                            layout: tag_id,
                            role: LayoutFieldRole::Physical {
                                overlay_group: None,
                            },
                        }],
                    )
                } else {
                    (0, 0, Vec::new())
                };
                let mut payload_align = 1;
                let mut payload_size = 0;
                let mut payloads = Vec::new();
                let member_records = field_records(&definition)?;
                for (ordinal, member) in member_records.iter().enumerate() {
                    let member_type = member_type_id(graph, member)
                        .map_err(|error| error.in_member(id, ordinal))?;
                    let child_id = self
                        .resolve(graph, member_type, target, stack)
                        .map_err(|error| error.in_member(id, ordinal))?;
                    let child = self.get(child_id).expect("resolved member layout");
                    let member_align = definition
                        .alignment_rules()
                        .member(child.align, member.layout().alignment);
                    if !member_align.is_power_of_two() {
                        return Err(
                            LayoutError::InvalidAlignment(member_align).in_member(id, ordinal)
                        );
                    }
                    payload_align = payload_align.max(member_align);
                    payload_size = payload_size.max(child.size);
                    payloads.push((member.name().to_owned(), member_origin(member), child_id));
                }
                let payload_offset = align_up(tag_size, payload_align)?;
                let size = payload_offset
                    .checked_add(payload_size)
                    .ok_or_else(|| LayoutError::Overflow(format!("union {name}")))?;
                align = definition
                    .alignment_rules()
                    .record(align.max(payload_align));
                fields.extend(
                    payloads
                        .into_iter()
                        .map(|(name, origin, layout)| FieldLayout {
                            name,
                            origin,
                            offset: payload_offset,
                            layout,
                            role: LayoutFieldRole::Physical {
                                overlay_group: None,
                            },
                        }),
                );
                Ok(Shape {
                    size: align_up(size, align)?,
                    align,
                    fields,
                })
            },
            AggregateKind::Enum | AggregateKind::EnumFlags => {
                let underlying = definition.underlying.ok_or_else(|| {
                    LayoutError::UnsupportedType(format!("enum {name} has no underlying type"))
                })?;
                self.inherit_shape(graph, underlying, target, stack)
            },
            AggregateKind::Interface => Err(LayoutError::UnsupportedType(format!(
                "interface {name} has no runtime layout"
            ))),
        }
    }
}

fn aggregate_definition_id(
    graph: &TypeGraph<'_>,
    mut ty: TypeId,
) -> Result<crate::AggregateId, LayoutError> {
    loop {
        let record = graph.type_record(ty).ok_or(LayoutError::MissingType(ty))?;
        match record.as_ref() {
            Type::Distinct { underlying, .. } => ty = *underlying,
            Type::Aggregate { definition, .. } => return Ok(*definition),
            _ => {
                return Err(LayoutError::UnsupportedType(
                    "placement path crosses a non-aggregate member".into(),
                ));
            },
        }
    }
}
