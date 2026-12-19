//! Builders for place projections.

use std::borrow::Cow;

use super::*;

/// One member projection for [`FunctionBuilder::append_project_member`]:
/// a physical field at `byte_offset` unless the setters say otherwise.
#[derive(Clone, Debug)]
pub struct MemberProjection {
    field: Cow<'static, str>,
    member: Option<ProjectedMemberId>,
    ty: TypeId,
    union_tag: Option<ConstId>,
    byte_offset: u64,
    byte_size: u64,
    role: LayoutFieldRole,
}

impl MemberProjection {
    pub fn new(field: impl Into<Cow<'static, str>>, ty: TypeId, byte_offset: u64) -> Self {
        Self {
            field: field.into(),
            member: None,
            ty,
            union_tag: None,
            byte_offset,
            byte_size: 0,
            role: LayoutFieldRole::Physical {
                overlay_group: None,
            },
        }
    }

    pub fn union_tag(self, union_tag: Option<ConstId>) -> Self {
        Self { union_tag, ..self }
    }

    pub fn layout(self, byte_size: u64, role: LayoutFieldRole) -> Self {
        Self {
            byte_size,
            role,
            ..self
        }
    }

    pub fn member(self, member: Option<ProjectedMemberId>) -> Self {
        Self { member, ..self }
    }
}

/// A step within one allocation. Dereferencing a pointer starts a new
/// allocation path instead, and only an index can request a bounds check.
enum Subplace {
    Member(MemberProjection),
    Tag {
        field: Cow<'static, str>,
        ty: TypeId,
        byte_offset: u64,
        byte_size: u64,
    },
    Index {
        index: ValueId,
        ty: TypeId,
        element_size: u64,
        bounds_check: bool,
    },
}

/// A base aligned to 2^k stays aligned to at most gcd(2^k, offset).
/// In particular a packed field may have less alignment than its own type.
fn alignment_at(base: u32, offset: u64) -> u32 {
    1 << base.trailing_zeros().min(offset.trailing_zeros())
}

impl FunctionBuilder {
    pub fn append_project_member(
        &mut self,
        block: BlockId,
        base: PlaceId,
        projection: MemberProjection,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        self.append_subplace(block, base, Subplace::Member(projection), source)
    }

    pub fn append_project_union_member(
        &mut self,
        block: BlockId,
        base: PlaceId,
        field: impl Into<Cow<'static, str>>,
        ty: TypeId,
        union_tag: Option<ConstId>,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        self.append_project_member(
            block,
            base,
            MemberProjection::new(field, ty, 0).union_tag(union_tag),
            source,
        )
    }
    pub fn append_project_tag(
        &mut self,
        block: BlockId,
        base: PlaceId,
        field: impl Into<Cow<'static, str>>,
        ty: TypeId,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        self.append_project_tag_at(block, base, field, ty, 0, source)
    }
    pub fn append_project_tag_at(
        &mut self,
        block: BlockId,
        base: PlaceId,
        field: impl Into<Cow<'static, str>>,
        ty: TypeId,
        byte_offset: u64,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        self.append_project_tag_at_with_size(block, base, field, ty, byte_offset, 0, source)
    }
    pub fn append_project_tag_at_with_size(
        &mut self,
        block: BlockId,
        base: PlaceId,
        field: impl Into<Cow<'static, str>>,
        ty: TypeId,
        byte_offset: u64,
        byte_size: u64,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        self.append_subplace(
            block,
            base,
            Subplace::Tag {
                field: field.into(),
                ty,
                byte_offset,
                byte_size,
            },
            source,
        )
    }

    /// `element_size` is the exact target stride in bytes. Zero-sized elements
    /// share an address but still have distinct indices and an array bound.
    pub fn append_project_index_at(
        &mut self,
        block: BlockId,
        base: PlaceId,
        index: ValueId,
        ty: TypeId,
        element_size: u64,
        bounds_check: bool,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        self.append_subplace(
            block,
            base,
            Subplace::Index {
                index,
                ty,
                element_size,
                bounds_check,
            },
            source,
        )
    }

    fn append_subplace(
        &mut self,
        block: BlockId,
        base: PlaceId,
        step: Subplace,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        let result = self.next_place_id();
        let parent = self.place(base)?;
        let field = |ty, offset, step| {
            (
                InstructionKind::ProjectMember { result, base },
                ty,
                alignment_at(parent.alignment, offset),
                alignment_at(parent.declared_alignment, offset),
                step,
            )
        };
        let (kind, ty, alignment, declared_alignment, step) = match step {
            Subplace::Member(m) => field(m.ty, m.byte_offset, Projection::Member {
                field: m.field,
                member: m.member,
                ty: m.ty,
                union_tag: m.union_tag,
                byte_offset: m.byte_offset,
                byte_size: m.byte_size,
                role: m.role,
            }),
            Subplace::Tag {
                field: name,
                ty,
                byte_offset,
                byte_size,
            } => field(ty, byte_offset, Projection::Tag {
                field: name,
                ty,
                byte_offset,
                byte_size,
            }),
            // A view indexes its data pointer, which can be less aligned than
            // the descriptor itself.
            Subplace::Index {
                index,
                ty,
                element_size,
                bounds_check,
            } => (
                InstructionKind::ProjectIndex {
                    result,
                    base,
                    index,
                    bounds_check,
                },
                ty,
                1,
                1,
                Projection::Index {
                    index,
                    ty,
                    element_size,
                },
            ),
        };
        // The instruction only names the new place; it cannot change the
        // place table. Copy the owned path only after the append succeeds.
        self.append_instruction(block, kind, None, source)?;
        let parent = &self.function.places[base.0 as usize];
        let mut projections = Vec::with_capacity(parent.projections.len() + 1);
        projections.extend_from_slice(&parent.projections);
        projections.push(step);
        self.function.places.push(Place {
            id: result,
            storage_root: parent.storage_root,
            ty,
            declared_alignment,
            alignment,
            declaration_name: None,
            address_space: parent.address_space,
            initialization: PlaceInitialization::Tracked,
            root: parent.root.clone(),
            projections,
        });
        Ok(result)
    }

    pub fn append_project_dereference(
        &mut self,
        block: BlockId,
        pointer: ValueId,
        ty: TypeId,
        alignment: u32,
        source: Option<DebugSourcePosition>,
    ) -> Result<PlaceId, BuildError> {
        let result = self.next_place_id();
        self.append_instruction(
            block,
            InstructionKind::ProjectDereference { result, pointer },
            None,
            source,
        )?;
        Ok(self.add_place(
            ty,
            alignment.max(1),
            AddressSpace::Generic,
            PlaceRoot::Pointer { value: pointer },
            vec![Projection::Dereference { ty }],
        ))
    }
}
