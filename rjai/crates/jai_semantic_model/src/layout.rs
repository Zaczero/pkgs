use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{TypeGraph, TypeId};

mod aggregate;
mod compute;
mod custody;
mod failure;
mod fingerprint;
mod selected_path;
mod store;
mod target;
#[cfg(test)]
mod tests;

pub use compute::{DESCRIPTOR_FIELDS, descriptor_field_offset};
pub use failure::{LayoutFailure, LayoutFailureCause, render_layout_failure};
pub use store::LayoutStore;
pub use target::{
    FloatFormat, FrozenTarget, LayoutParams, ObjectFormat, Target, TargetAbi, TargetCpu,
    TargetDelivery, TargetOs, TargetSpec, Triple, TripleEnv, VmTarget,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LayoutId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LayoutOverlayGroup {
    pub anchor: String,
    pub offset: u64,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OverlayBacking {
    /// A view on typed storage contributes no storage of its own.
    Typed,
    /// A direct view on a void marker supplies its own size and alignment.
    Marker,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LayoutFieldRole {
    Physical {
        overlay_group: Option<Arc<LayoutOverlayGroup>>,
    },
    OverlayAlias {
        overlay_group: Arc<LayoutOverlayGroup>,
        backing: OverlayBacking,
    },
}

impl LayoutFieldRole {
    pub fn overlay_group(&self) -> Option<&LayoutOverlayGroup> {
        self.shared_group().map(Arc::as_ref)
    }

    fn shared_group(&self) -> Option<&Arc<LayoutOverlayGroup>> {
        match self {
            Self::Physical { overlay_group } => overlay_group.as_ref(),
            Self::OverlayAlias { overlay_group, .. } => Some(overlay_group),
        }
    }

    pub fn is_typed_alias(&self) -> bool {
        matches!(self, Self::OverlayAlias {
            backing: OverlayBacking::Typed,
            ..
        })
    }
}

/// Declaration represented by a field, independent of its storage spelling.
/// An overlay alias retains its own identity rather than its anchor's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LayoutFieldOrigin {
    CompilerOwned,
    Member(crate::AggregateMemberId),
    UnionTag(crate::AggregateId),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldLayout {
    pub name: String,
    pub origin: LayoutFieldOrigin,
    pub offset: u64,
    pub layout: LayoutId,
    pub role: LayoutFieldRole,
}

/// Identity of the value represented by a layout node. Semantic fields retain
/// their exact source `TypeId`; descriptor fields use compiler-owned physical
/// leaves instead of borrowing arbitrary entries from the type interner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PhysicalAggregateKind {
    Allocator,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LayoutIdentity {
    Semantic(TypeId),
    Pointer,
    TargetInteger,
    PhysicalAggregate(PhysicalAggregateKind),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    pub id: LayoutId,
    pub size: u64,
    pub align: u64,
    pub fields: Vec<FieldLayout>,
    pub identity: LayoutIdentity,
    pub target: TargetSpec,
}

impl Layout {
    /// Clean lowering assigns physical ordinals, including the union tag.
    /// Composed declarations may instead have sparse source ordinals.
    pub(crate) fn field_for_member(
        &self,
        member: crate::FieldMemberRef<'_>,
    ) -> Option<&FieldLayout> {
        let id = member.identity();
        self.fields
            .get(id.ordinal as usize)
            .filter(|field| field.origin == LayoutFieldOrigin::Member(id))
            .or_else(|| self.fields.iter().find(|field| field.name == member.name()))
    }

    /// Physical extent for one addressable value, separate from its ABI size.
    pub fn allocation_size(&self) -> u64 {
        self.size.max(1)
    }

    /// Fields contributing storage, including overlapping alternatives. This is
    /// not an initialization order: a view is never an implicit initializer.
    pub fn storage_fields(&self) -> impl Iterator<Item = &FieldLayout> {
        self.fields
            .iter()
            .filter(|field| !field.role.is_typed_alias())
    }

    pub fn physical_fields(&self) -> impl Iterator<Item = &FieldLayout> {
        self.fields
            .iter()
            .filter(|field| matches!(&field.role, LayoutFieldRole::Physical { .. }))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LayoutError {
    /// The source-facing failure is boxed for the same reason as
    /// `PlacementOutOfBounds`: recursive layout and reflection frames carry
    /// this error in every `Result`.
    Demand {
        failure: Box<LayoutFailure>,
        error: Box<LayoutError>,
    },
    MissingType(TypeId),
    MissingAggregate(String),
    UnsupportedType(String),
    RecursiveType(TypeId),
    ErrorType(TypeId),
    TypeNestingLimit,
    InType {
        ty: TypeId,
        error: Box<LayoutError>,
    },
    InMember {
        aggregate: crate::AggregateId,
        ordinal: usize,
        error: Box<LayoutError>,
    },
    Overflow(String),
    UnresolvedPlacement(String),
    InvalidAlignment(u64),
    MisalignedPlacement {
        member: String,
        offset: u64,
        alignment: u64,
    },
    UnauthorizedOverlap {
        member: String,
        other: String,
    },
    OverlayOutOfBounds {
        member: String,
        offset: u64,
        size: u64,
        storage_size: u64,
    },
    /// Keep the exceptional placement payload out of recursive layout and
    /// reflection stack frames.
    PlacementOutOfBounds(Box<PlacementExtentError>),
    ContextExtentExceeded {
        needed: u64,
        reserved: u64,
    },
}

// Recursive layout and Type_Info generation stop at a remaining-stack guard, so
// growing this error lowers the nesting depth they accept in unoptimized builds.
const _: () = assert!(std::mem::size_of::<LayoutError>() <= 56);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementExtentError {
    pub member: String,
    pub owner: String,
    pub offset: u64,
    pub size: u64,
    pub owner_size: u64,
}
impl LayoutError {
    pub fn at_demand(
        self,
        types: &crate::TypeInterner,
        aggregates: &crate::AggregateStore,
        demanded: TypeId,
    ) -> Self {
        self.at_demand_graph(&TypeGraph::Stores { types, aggregates }, demanded)
    }

    pub(crate) fn at_demand_graph(self, graph: &TypeGraph<'_>, demanded: TypeId) -> Self {
        if matches!(self, Self::Demand { .. }) {
            return self;
        }
        let failure = self.failure_graph(graph, demanded);
        Self::Demand {
            failure: Box::new(failure),
            error: Box::new(self),
        }
    }

    pub fn into_failure(self) -> LayoutFailure {
        match self {
            Self::Demand { failure, .. } => *failure,
            raw => LayoutFailure {
                cause: LayoutFailureCause::Internal {
                    error: Box::new(raw),
                    name: "the requested type".into(),
                },
                source: None,
            },
        }
    }

    pub fn root_cause(&self) -> &Self {
        match self {
            Self::Demand { error, .. }
            | Self::InType { error, .. }
            | Self::InMember { error, .. } => error.root_cause(),
            _ => self,
        }
    }

    pub fn source_failure(&self) -> Option<&LayoutFailure> {
        match self {
            Self::Demand { failure, .. } => Some(failure.as_ref()),
            _ => None,
        }
    }

    pub fn message(&self) -> String {
        match self.source_failure() {
            Some(failure) => render_layout_failure(&failure.cause),
            None => failure::internal_layout_message("the requested type"),
        }
    }

    pub(super) fn in_type(self, ty: TypeId) -> Self {
        Self::InType {
            ty,
            error: Box::new(self),
        }
    }

    pub(super) fn in_member(self, aggregate: crate::AggregateId, ordinal: usize) -> Self {
        Self::InMember {
            aggregate,
            ordinal,
            error: Box::new(self),
        }
    }
}

#[derive(Clone, Debug)]
struct Shape {
    size: u64,
    align: u64,
    fields: Vec<FieldLayout>,
}

fn align_up(value: u64, align: u64) -> Result<u64, LayoutError> {
    jai_base::checked_align_up(value, align).ok_or_else(|| {
        if align.is_power_of_two() {
            LayoutError::Overflow("alignment".into())
        } else {
            LayoutError::InvalidAlignment(align)
        }
    })
}
