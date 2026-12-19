use jai_base::{SourceAnchor, TextRange};

use super::LayoutError;
use crate::presentation::type_to_string_graph;
use crate::{AggregateId, AggregateStore, TypeGraph, TypeId, TypeInterner};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LayoutFailure {
    pub cause: LayoutFailureCause,
    pub source: Option<SourceAnchor>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LayoutFailureCause {
    Recursive {
        aggregate: String,
        member: Option<String>,
        contained: String,
    },
    ArrayTooLarge {
        path: String,
    },
    SizeOverflow {
        path: String,
    },
    InvalidAlignment {
        path: String,
        alignment: u64,
    },
    MisalignedPlacement {
        member: String,
        offset: u64,
        alignment: u64,
    },
    UnresolvedPlacement {
        member: String,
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
    PlacementOutOfBounds {
        member: String,
        owner: String,
        offset: u64,
        size: u64,
        owner_size: u64,
    },
    ContextExtentExceeded {
        member: String,
        needed: u64,
        reserved: u64,
    },
    UnresolvedType {
        name: String,
    },
    Interface {
        name: String,
    },
    TypeNestingLimit {
        name: String,
    },
    SourceError {
        name: String,
        ty: TypeId,
    },
    Internal {
        name: String,
        /// The error observed in the layout graph, before the display name was resolved.
        error: Box<LayoutError>,
    },
}

impl LayoutError {
    /// Resolve source names while the demand's semantic universe is available.
    pub fn failure(
        &self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        demanded: TypeId,
    ) -> LayoutFailure {
        self.failure_graph(&TypeGraph::Stores { types, aggregates }, demanded)
    }

    pub(crate) fn failure_graph(&self, graph: &TypeGraph<'_>, demanded: TypeId) -> LayoutFailure {
        let mut error = self;
        let mut ty = demanded;
        let mut member_context: Option<(AggregateId, usize, TypeId)> = None;
        loop {
            match error {
                Self::InType {
                    ty: current,
                    error: nested,
                } => {
                    ty = *current;
                    error = nested;
                },
                Self::InMember {
                    aggregate,
                    ordinal,
                    error: nested,
                } => {
                    member_context = Some((*aggregate, *ordinal, ty));
                    error = nested;
                },
                Self::Demand { failure, .. } => return failure.as_ref().clone(),
                _ => break,
            }
        }
        let type_name =
            |id| type_to_string_graph(graph, id).unwrap_or_else(|| "an unresolved type".into());
        let member_name = match error {
            Self::MisalignedPlacement { member, .. }
            | Self::UnauthorizedOverlap { member, .. }
            | Self::OverlayOutOfBounds { member, .. }
            | Self::UnresolvedPlacement(member) => Some(member.as_str()),
            Self::PlacementOutOfBounds(error) => Some(error.member.as_str()),
            _ => None,
        };
        if let Some(name) = member_name
            && let Some(crate::Type::Aggregate { definition, .. }) =
                graph.type_record(ty).as_deref()
            && let Some(definition_data) = graph.aggregate_record(*definition)
            && let Some(ordinal) = definition_data
                .field_records()
                .ok()
                .and_then(|fields| fields.iter().position(|member| member.name() == name))
        {
            member_context = Some((*definition, ordinal, ty));
        }
        let member = member_context.and_then(|(aggregate, ordinal, owner)| {
            let definition = graph.aggregate_record(aggregate)?;
            let member = definition.field_records().ok()?.get(ordinal)?;
            let source = match member.source() {
                crate::AggregateMemberSourceSite::Source(source) => Some(SourceAnchor {
                    file: source.file,
                    span: member.identity().range,
                }),
                crate::AggregateMemberSourceSite::TokenSource {
                    file: Some(file), ..
                } => Some(SourceAnchor {
                    file,
                    span: member.identity().range,
                }),
                crate::AggregateMemberSourceSite::TokenSource { file: None, .. } => None,
                crate::AggregateMemberSourceSite::CompilerOwned { .. } => None,
            };
            Some((
                type_name(owner),
                member.name().to_owned(),
                source.map(|source| SourceAnchor {
                    span: member.layout().placement.authored_layout().map_or(
                        source.span,
                        |layout| {
                            TextRange::new(
                                layout.range.start.min(source.span.start) as usize,
                                layout.range.end.max(source.span.end) as usize,
                            )
                        },
                    ),
                    ..source
                }),
            ))
        });
        let path = member.as_ref().map_or_else(
            || type_name(ty),
            |(aggregate, member, _)| format!("{aggregate}.{member}"),
        );
        let cause = match error {
            Self::RecursiveType(contained) => LayoutFailureCause::Recursive {
                aggregate: member
                    .as_ref()
                    .map_or_else(|| type_name(demanded), |(aggregate, ..)| aggregate.clone()),
                member: member.as_ref().map(|(_, member, _)| member.clone()),
                contained: type_name(*contained),
            },
            Self::Overflow(_)
                if matches!(
                    graph.type_record(ty).as_deref(),
                    Some(crate::Type::FixedArray { .. })
                ) =>
            {
                LayoutFailureCause::ArrayTooLarge { path }
            },
            Self::Overflow(_) => LayoutFailureCause::SizeOverflow { path },
            Self::InvalidAlignment(alignment) => LayoutFailureCause::InvalidAlignment {
                path,
                alignment: *alignment,
            },
            Self::MisalignedPlacement {
                member,
                offset,
                alignment,
            } => LayoutFailureCause::MisalignedPlacement {
                member: member.clone(),
                offset: *offset,
                alignment: *alignment,
            },
            Self::UnresolvedPlacement(member) => LayoutFailureCause::UnresolvedPlacement {
                member: member.clone(),
            },
            Self::UnauthorizedOverlap { member, other } => {
                LayoutFailureCause::UnauthorizedOverlap {
                    member: member.clone(),
                    other: other.clone(),
                }
            },
            Self::OverlayOutOfBounds {
                member,
                offset,
                size,
                storage_size,
            } => LayoutFailureCause::OverlayOutOfBounds {
                member: member.clone(),
                offset: *offset,
                size: *size,
                storage_size: *storage_size,
            },
            Self::PlacementOutOfBounds(error) => LayoutFailureCause::PlacementOutOfBounds {
                member: error.member.clone(),
                owner: error.owner.clone(),
                offset: error.offset,
                size: error.size,
                owner_size: error.owner_size,
            },
            Self::ContextExtentExceeded { needed, reserved } => {
                LayoutFailureCause::ContextExtentExceeded {
                    member: member
                        .as_ref()
                        .map_or_else(|| type_name(ty), |(_, member, _)| member.clone()),
                    needed: *needed,
                    reserved: *reserved,
                }
            },
            Self::ErrorType(ty) => LayoutFailureCause::SourceError {
                ty: *ty,
                name: type_name(demanded),
            },
            Self::UnsupportedType(_) => match graph.type_record(ty).as_deref() {
                Some(
                    crate::Type::Parameter { .. }
                    | crate::Type::Unknown { .. }
                    | crate::Type::DependentMember(_)
                    | crate::Type::FixedArraySymbolic { .. }
                    | crate::Type::UntypedInteger
                    | crate::Type::UntypedFloat,
                ) => LayoutFailureCause::UnresolvedType {
                    name: type_name(ty),
                },
                Some(crate::Type::Aggregate { definition, .. })
                    if graph
                        .aggregate_record(*definition)
                        .is_some_and(|definition| {
                            definition.key.kind == crate::AggregateKind::Interface
                        }) =>
                {
                    LayoutFailureCause::Interface {
                        name: type_name(ty),
                    }
                },
                _ => LayoutFailureCause::Internal {
                    error: Box::new(error.clone()),
                    name: type_name(demanded),
                },
            },
            Self::TypeNestingLimit => LayoutFailureCause::TypeNestingLimit {
                name: type_name(demanded),
            },
            Self::MissingType(_) | Self::MissingAggregate(_) => LayoutFailureCause::Internal {
                error: Box::new(error.clone()),
                name: type_name(demanded),
            },
            Self::Demand { .. } | Self::InType { .. } | Self::InMember { .. } => unreachable!(),
        };
        LayoutFailure {
            cause,
            source: member.and_then(|(_, _, source)| source),
        }
    }
}

pub(super) fn internal_layout_message(name: &str) -> String {
    format!("Internal compiler error while computing the layout of '{name}'.")
}

pub fn render_layout_failure(cause: &LayoutFailureCause) -> String {
    match cause {
        LayoutFailureCause::Recursive {
            aggregate,
            member: Some(member),
            contained,
        } => format!(
            "The size of '{aggregate}' cannot be computed because member '{member}' contains '{contained}' by value."
        ),
        LayoutFailureCause::Recursive {
            aggregate,
            member: None,
            contained,
        } => format!(
            "The size of '{aggregate}' cannot be computed because it contains '{contained}' by value."
        ),
        LayoutFailureCause::ArrayTooLarge { path } => {
            format!("The array in '{path}' is too large for this target's address space.")
        },
        LayoutFailureCause::SizeOverflow { path } => {
            format!("The size of '{path}' is too large for this target's address space.")
        },
        LayoutFailureCause::InvalidAlignment { path, alignment } => format!(
            "The alignment of '{path}' is {alignment}; alignment must be a nonzero power of two."
        ),
        LayoutFailureCause::MisalignedPlacement {
            member,
            offset,
            alignment,
        } => format!(
            "Member '{member}' is placed at byte {offset}, but requires alignment to {alignment} bytes."
        ),
        LayoutFailureCause::UnresolvedPlacement { member } => format!(
            "The source placement for member '{member}' has not been resolved before layout."
        ),
        LayoutFailureCause::UnauthorizedOverlap { member, other } => {
            format!("Member '{member}' overlaps member '{other}' without an explicit overlay.")
        },
        LayoutFailureCause::OverlayOutOfBounds {
            member,
            offset: 0,
            size,
            storage_size,
        } => format!(
            "Member '{member}' occupies {size} bytes, but the storage it overlays contains only {storage_size} byte{}.",
            if *storage_size == 1 { "" } else { "s" }
        ),
        LayoutFailureCause::OverlayOutOfBounds {
            member,
            offset,
            size,
            storage_size,
        } => format!(
            "Member '{member}' occupies {size} bytes starting at byte {offset}, but the storage it overlays contains only {storage_size} bytes."
        ),
        LayoutFailureCause::PlacementOutOfBounds {
            member,
            owner,
            offset,
            size,
            owner_size,
        } => format!(
            "Member '{member}' occupies {size} bytes starting at byte {offset} of anchor owner '{owner}', which extends only {owner_size} bytes."
        ),
        LayoutFailureCause::UnresolvedType { name } => {
            format!("The layout of '{name}' cannot be computed because its type is unresolved.")
        },
        LayoutFailureCause::ContextExtentExceeded {
            member,
            needed,
            reserved,
        } => format!(
            "Context member '{member}' requires {needed} bytes, but Context reserves {reserved} bytes. Increase -context_size to at least {needed}."
        ),
        LayoutFailureCause::Interface { name } => {
            format!("Interface '{name}' has no runtime storage layout.")
        },
        LayoutFailureCause::TypeNestingLimit { name } => {
            format!("The type nesting in '{name}' exceeds the compiler's layout limit.")
        },
        LayoutFailureCause::SourceError { name, .. }
        | LayoutFailureCause::Internal { name, .. } => internal_layout_message(name),
    }
}

impl LayoutFailure {
    pub fn diagnostic(&self, fallback: Option<SourceAnchor>) -> jai_base::Diagnostic {
        let source = self.source.or(fallback);
        let mut diagnostic = match source {
            Some(source) => jai_base::Diagnostic::in_file(
                source.file,
                jai_base::Severity::Error,
                source.span,
                render_layout_failure(&self.cause),
            ),
            None => jai_base::Diagnostic::new(
                jai_base::Severity::Error,
                jai_base::TextRange::new(0, 0),
                render_layout_failure(&self.cause),
            ),
        }
        .with_identity(self.cause.identity())
        .with_arguments(self.cause.arguments());
        if let (Some(source), Some(demand)) = (self.source, fallback)
            && source != demand
        {
            diagnostic.notes.push(jai_base::Diagnostic::in_file(
                demand.file,
                jai_base::Severity::Note,
                demand.span,
                "The layout is required here.",
            ));
        }
        diagnostic
    }
}

impl LayoutFailureCause {
    pub fn identity(&self) -> jai_base::DiagnosticIdentity {
        jai_base::DiagnosticIdentity::from_kind(self.identity_kind())
    }

    pub fn identity_kind(&self) -> jai_base::DiagnosticIdentityKind {
        use jai_base::DiagnosticIdentityKind as Kind;
        match self {
            Self::Recursive { .. } => Kind::SemaLayoutRecursive,
            Self::ArrayTooLarge { .. } => Kind::SemaLayoutArrayTooLarge,
            Self::SizeOverflow { .. } => Kind::SemaLayoutSizeOverflow,
            Self::InvalidAlignment { .. } => Kind::SemaLayoutInvalidAlignment,
            Self::MisalignedPlacement { .. } => Kind::SemaLayoutMisalignedPlacement,
            Self::UnresolvedPlacement { .. } => Kind::SemaLayoutSourceError,
            Self::UnauthorizedOverlap { .. } => Kind::SemaLayoutUnauthorizedOverlap,
            Self::OverlayOutOfBounds { .. } => Kind::SemaLayoutOverlayOutOfBounds,
            Self::PlacementOutOfBounds { .. } => Kind::SemaLayoutPlacementOutOfBounds,
            Self::ContextExtentExceeded { .. } => Kind::SemaLayoutContextExtentExceeded,
            Self::UnresolvedType { .. } => Kind::SemaLayoutUnresolvedType,
            Self::Interface { .. } => Kind::SemaLayoutInterface,
            Self::TypeNestingLimit { .. } => Kind::SemaLayoutTypeNestingLimit,
            Self::SourceError { .. } => Kind::SemaLayoutSourceError,
            Self::Internal { .. } => Kind::SemaLayoutInternal,
        }
    }

    pub fn arguments(&self) -> Vec<jai_base::DiagnosticArgument> {
        use jai_base::DiagnosticArgument as Argument;
        match self {
            Self::Recursive {
                aggregate,
                member,
                contained,
            } => {
                let mut arguments = vec![
                    Argument::type_display(aggregate.clone()),
                    Argument::type_display(contained.clone()),
                ];
                if let Some(member) = member {
                    arguments.push(Argument::name(member.clone()));
                }
                arguments
            },
            Self::ArrayTooLarge { path } | Self::SizeOverflow { path } => {
                vec![Argument::name(path.clone())]
            },
            Self::InvalidAlignment { path, alignment } => {
                vec![Argument::name(path.clone()), Argument::count(*alignment)]
            },
            Self::MisalignedPlacement {
                member,
                offset,
                alignment,
            } => vec![
                Argument::name(member.clone()),
                Argument::count(*offset),
                Argument::count(*alignment),
            ],
            Self::UnresolvedPlacement { member } => vec![Argument::name(member.clone())],
            Self::UnauthorizedOverlap { member, other } => vec![
                Argument::name(member.clone()),
                Argument::name(other.clone()),
            ],
            Self::OverlayOutOfBounds {
                member,
                offset,
                size,
                storage_size,
            } => vec![
                Argument::name(member.clone()),
                Argument::count(*offset),
                Argument::count(*size),
                Argument::count(*storage_size),
            ],
            Self::PlacementOutOfBounds {
                member,
                owner,
                offset,
                size,
                owner_size,
            } => vec![
                Argument::name(member.clone()),
                Argument::name(owner.clone()),
                Argument::count(*offset),
                Argument::count(*size),
                Argument::count(*owner_size),
            ],
            Self::UnresolvedType { name }
            | Self::Interface { name }
            | Self::TypeNestingLimit { name }
            | Self::SourceError { name, .. }
            | Self::Internal { name, .. } => vec![Argument::type_display(name.clone())],
            Self::ContextExtentExceeded {
                member,
                needed,
                reserved,
            } => vec![
                Argument::name(member.clone()),
                Argument::count(*needed),
                Argument::count(*reserved),
            ],
        }
    }
}
