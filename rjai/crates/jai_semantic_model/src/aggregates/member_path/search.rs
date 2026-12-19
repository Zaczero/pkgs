use super::*;

pub struct MemberPathSearch {
    root: TypeId,
    name: String,
    origin: MemberAccessOrigin,
    frames: Vec<SearchFrame>,
    visiting: BTreeSet<AggregateId>,
    completed: Option<Result<Option<Vec<MemberStep>>, MemberSelectionError>>,
}

/// A pending authored field of the exact candidate view held by a path search.
pub struct PendingSelectedField {
    namespace: crate::SelectedMemberNamespace,
    original_view: Arc<AggregateDef>,
    member: AggregateMemberId,
}

impl PendingSelectedField {
    pub fn namespace(&self) -> &crate::SelectedMemberNamespace {
        &self.namespace
    }

    pub fn selects_namespace(&self, namespace: &crate::SelectedMemberNamespace) -> bool {
        self.namespace.same_read(namespace)
    }

    pub fn member(&self) -> AggregateMemberId {
        self.member
    }
}

struct SearchFrame {
    root: TypeId,
    stage: SearchStage,
}

enum SearchStage {
    Root {
        ty: TypeId,
        visited: BTreeSet<TypeId>,
    },
    Namespace {
        ty: TypeId,
        aggregate: AggregateId,
    },
    Select(SelectedNamespace),
    UnionTag(SelectedNamespace),
    UnionTagReady(SelectedNamespace),
    Direct {
        namespace: SelectedNamespace,
        ordinal: usize,
        identity: AggregateMemberId,
    },
    DirectReady {
        namespace: SelectedNamespace,
        identity: AggregateMemberId,
    },
    Promoted {
        namespace: SelectedNamespace,
        remaining: std::collections::VecDeque<(usize, AggregateMemberId)>,
        candidates: Vec<Vec<MemberStep>>,
        cycle: bool,
    },
    PromotedType {
        namespace: SelectedNamespace,
        ordinal: usize,
        identity: AggregateMemberId,
        remaining: std::collections::VecDeque<(usize, AggregateMemberId)>,
        candidates: Vec<Vec<MemberStep>>,
        cycle: bool,
    },
    PromotedResolved {
        namespace: SelectedNamespace,
        ty: TypeId,
        identity: AggregateMemberId,
        remaining: std::collections::VecDeque<(usize, AggregateMemberId)>,
        candidates: Vec<Vec<MemberStep>>,
        cycle: bool,
    },
    Child {
        namespace: SelectedNamespace,
        prefix: Vec<MemberStep>,
        remaining: std::collections::VecDeque<(usize, AggregateMemberId)>,
        candidates: Vec<Vec<MemberStep>>,
        cycle: bool,
    },
}

#[derive(Clone)]
enum SelectedNamespace {
    Shared(Arc<AggregateDef>),
    Source(crate::SourceMemberNamespaceRead),
    Builder {
        aggregate: AggregateId,
        key: crate::AggregateInstanceKey,
    },
}

impl SelectedNamespace {
    fn select(
        view: &impl AggregateView,
        record: AggregateRecord<'_>,
    ) -> Result<Self, MemberSelectionError> {
        Ok(match record {
            AggregateRecord::Shared(record) => Self::Shared(record),
            AggregateRecord::SourceNamespace(namespace) => Self::Source(namespace),
            AggregateRecord::Borrowed(definition) => Self::Builder {
                aggregate: definition.id,
                key: view
                    .builder_key(definition.id)
                    .ok_or(MemberSelectionError::InvalidPath)?,
            },
        })
    }

    fn read<'a>(
        &'a self,
        view: &'a impl AggregateView,
    ) -> Result<AggregateRecord<'a>, MemberSelectionError> {
        match self {
            Self::Shared(record) => Ok(AggregateRecord::Shared(Arc::clone(record))),
            Self::Source(namespace) => Ok(AggregateRecord::SourceNamespace(namespace.clone())),
            Self::Builder { aggregate, key } => {
                let record = view
                    .aggregate_record(*aggregate)
                    .ok_or(MemberSelectionError::InvalidPath)?;
                if view.builder_key(*aggregate) != Some(*key) {
                    return Err(MemberSelectionError::InvalidPath);
                }
                Ok(record)
            },
        }
    }
}

enum SearchAction {
    Continue,
    Child(TypeId),
    Finish(Result<Option<Vec<MemberStep>>, MemberSelectionError>),
}

impl MemberPathSearch {
    pub fn new(root: TypeId, name: String, origin: MemberAccessOrigin) -> Self {
        Self {
            root,
            name,
            origin,
            frames: vec![SearchFrame::new(root)],
            visiting: BTreeSet::new(),
            completed: None,
        }
    }

    pub fn drive(
        &mut self,
        records: &impl MemberPathRecords,
        builder: Option<&AggregateInstanceBuilder>,
    ) -> Result<Option<MemberPath>, MemberSelectionError> {
        if let Some(builder) = builder
            && !records.owns_builder(builder)
        {
            return Err(MemberSelectionError::InvalidPath);
        }
        self.drive_view(&MemberPathView { records, builder })?;
        let result = self
            .completed
            .as_ref()
            .expect("completed member path search")
            .clone()?;
        Ok(result.map(|steps| MemberPath {
            root: self.root,
            steps: steps.into_boxed_slice(),
        }))
    }

    /// Run the owner callback before reading each actual candidate namespace,
    /// including promoted candidates and namespaces that contain no match.
    /// A refusal leaves the search at the unread namespace.
    pub fn drive_with_namespace_access<E>(
        &mut self,
        records: &impl MemberPathRecords,
        before: impl FnMut(TypeId, AggregateId) -> Result<(), E>,
    ) -> Result<Result<Option<MemberPath>, MemberSelectionError>, E> {
        let view = MemberPathView {
            records,
            builder: None,
        };
        Ok(self.drive_view_with(&view, before)?.map(|()| {
            self.completed
                .as_ref()
                .expect("completed member path search")
                .as_ref()
                .expect("successful member path search")
                .as_ref()
                .map(|steps| MemberPath {
                    root: self.root,
                    steps: steps.clone().into_boxed_slice(),
                })
        }))
    }

    pub fn into_result(self) -> Result<Option<MemberPath>, MemberSelectionError> {
        self.completed
            .expect("member path search has completed")
            .map(|result| {
                result.map(|steps| MemberPath {
                    root: self.root,
                    steps: steps.into_boxed_slice(),
                })
            })
    }

    pub fn complete_namespace(
        &mut self,
        namespace: &crate::SourceMemberNamespaceRead,
    ) -> Result<(), MemberSelectionError> {
        let frame = self
            .frames
            .last_mut()
            .ok_or(MemberSelectionError::InvalidPath)?;
        let SearchStage::Namespace { aggregate: id, .. } = &frame.stage else {
            return Err(MemberSelectionError::InvalidPath);
        };
        let id = *id;
        if id != namespace.aggregate_id() {
            return Err(MemberSelectionError::InvalidPath);
        }
        if !self.visiting.insert(id) {
            return Err(MemberSelectionError::Cycle);
        }
        frame.stage = SearchStage::Select(SelectedNamespace::Source(namespace.clone()));
        Ok(())
    }

    pub fn complete_member(
        &mut self,
        member: &crate::ResolvedSourceMember,
    ) -> Result<(), MemberSelectionError> {
        let frame = self
            .frames
            .last_mut()
            .ok_or(MemberSelectionError::InvalidPath)?;
        let (namespace, identity) = match &frame.stage {
            SearchStage::Direct {
                namespace: SelectedNamespace::Source(namespace),
                identity,
                ..
            }
            | SearchStage::PromotedType {
                namespace: SelectedNamespace::Source(namespace),
                identity,
                ..
            } => (namespace, *identity),
            _ => return Err(MemberSelectionError::InvalidPath),
        };
        if namespace != member.namespace() || identity != member.member() {
            return Err(MemberSelectionError::InvalidPath);
        }
        let stage = std::mem::replace(&mut frame.stage, SearchStage::Root {
            ty: frame.root,
            visited: BTreeSet::new(),
        });
        frame.stage = match stage {
            SearchStage::Direct {
                namespace,
                identity,
                ..
            } => SearchStage::DirectReady {
                namespace,
                identity,
            },
            SearchStage::PromotedType {
                namespace,
                identity,
                remaining,
                candidates,
                cycle,
                ..
            } => SearchStage::PromotedResolved {
                namespace,
                ty: member.ty(),
                identity,
                remaining,
                candidates,
                cycle,
            },
            _ => unreachable!("qualified pending source member stage"),
        };
        Ok(())
    }

    /// Retain the actual candidate and field that just yielded `PendingMember`.
    /// Neither an instance view nor an explicit/composed offer can mint this request.
    pub fn pending_selected_field(
        &self,
        records: &SemanticRecords<'_>,
        aggregate: AggregateId,
        member: AggregateMemberId,
    ) -> Result<Option<PendingSelectedField>, crate::SemanticInputError> {
        let Some(
            SearchStage::Direct {
                namespace: SelectedNamespace::Shared(view),
                identity,
                ..
            }
            | SearchStage::PromotedType {
                namespace: SelectedNamespace::Shared(view),
                identity,
                ..
            },
        ) = self.frames.last().map(|frame| &frame.stage)
        else {
            return Ok(None);
        };
        if view.id != aggregate || *identity != member {
            return Ok(None);
        }
        Ok(records
            .selected_source_field_namespace(view)?
            .map(|namespace| PendingSelectedField {
                namespace,
                original_view: Arc::clone(view),
                member,
            }))
    }

    /// Continue the selected branch after its original field Header was admitted.
    /// Do not restart name selection or change to a later physical view.
    pub fn complete_selected_field(
        &mut self,
        records: &SemanticRecords<'_>,
        pending: &PendingSelectedField,
    ) -> Result<(), MemberSelectionError> {
        let Some(
            SearchStage::Direct {
                namespace: SelectedNamespace::Shared(view),
                ordinal,
                identity,
                ..
            }
            | SearchStage::PromotedType {
                namespace: SelectedNamespace::Shared(view),
                ordinal,
                identity,
                ..
            },
        ) = self.frames.last_mut().map(|frame| &mut frame.stage)
        else {
            return Err(MemberSelectionError::InvalidPath);
        };
        if !Arc::ptr_eq(view, &pending.original_view) || *identity != pending.member {
            return Err(MemberSelectionError::InvalidPath);
        }
        let refined = records
            .refined_source_field_view(&pending.namespace, pending.member)
            .map_err(MemberSelectionError::SemanticInput)?;
        let field = field_ordinal(&refined, pending.member)?;
        ordinary_member_type(
            &MemberPathView {
                records,
                builder: None,
            },
            &refined,
            field,
        )?;
        *view = refined;
        *ordinal = field;
        Ok(())
    }

    pub fn complete_content(
        &mut self,
        definition: &Arc<AggregateDef>,
    ) -> Result<(), MemberSelectionError> {
        let frame = self
            .frames
            .last_mut()
            .ok_or(MemberSelectionError::InvalidPath)?;
        let SearchStage::UnionTag(SelectedNamespace::Source(namespace)) = &frame.stage else {
            return Err(MemberSelectionError::InvalidPath);
        };
        if namespace.aggregate_id() != definition.id
            || namespace.source() != definition.source.ok_or(MemberSelectionError::InvalidPath)?
            || namespace.definition().source_body_fingerprint != definition.source_body_fingerprint
        {
            return Err(MemberSelectionError::InvalidPath);
        }
        frame.stage = SearchStage::UnionTagReady(SelectedNamespace::Shared(Arc::clone(definition)));
        Ok(())
    }

    pub(super) fn drive_view(
        &mut self,
        view: &impl AggregateView,
    ) -> Result<(), MemberSelectionError> {
        self.drive_view_with(view, |_, _| Ok::<_, std::convert::Infallible>(()))
            .unwrap_or_else(|never| match never {})
    }

    fn drive_view_with<E>(
        &mut self,
        view: &impl AggregateView,
        mut before: impl FnMut(TypeId, AggregateId) -> Result<(), E>,
    ) -> Result<Result<(), MemberSelectionError>, E> {
        if let Some(completed) = &self.completed {
            return Ok(completed.as_ref().map(|_| ()).map_err(Clone::clone));
        }
        loop {
            let frame = self
                .frames
                .last_mut()
                .expect("unfinished member path search");
            if let SearchStage::Namespace { ty, aggregate } = &frame.stage {
                before(*ty, *aggregate)?;
            }
            let action = match frame.step(view, &self.name, self.origin, &mut self.visiting) {
                Ok(action) => action,
                Err(error) => return Ok(Err(error)),
            };
            match action {
                SearchAction::Continue => {},
                SearchAction::Child(root) => self.frames.push(SearchFrame::new(root)),
                SearchAction::Finish(result) => {
                    let frame = self.frames.pop().expect("completed member path frame");
                    if let Some(id) = frame.aggregate_id() {
                        self.visiting.remove(&id);
                    }
                    if let Some(parent) = self.frames.last_mut() {
                        if let Err(error) = parent.accept_child(result) {
                            self.completed = Some(Err(error.clone()));
                            return Ok(Err(error));
                        }
                    } else {
                        self.completed = Some(result);
                        return Ok(self
                            .completed
                            .as_ref()
                            .expect("completed member path search")
                            .as_ref()
                            .map(|_| ())
                            .map_err(Clone::clone));
                    }
                },
            }
        }
    }
}

impl SearchFrame {
    fn new(root: TypeId) -> Self {
        Self {
            root,
            stage: SearchStage::Root {
                ty: root,
                visited: BTreeSet::new(),
            },
        }
    }

    fn aggregate_id(&self) -> Option<AggregateId> {
        let namespace = match &self.stage {
            SearchStage::Select(namespace)
            | SearchStage::UnionTag(namespace)
            | SearchStage::UnionTagReady(namespace)
            | SearchStage::Direct { namespace, .. }
            | SearchStage::DirectReady { namespace, .. }
            | SearchStage::Promoted { namespace, .. }
            | SearchStage::PromotedType { namespace, .. }
            | SearchStage::PromotedResolved { namespace, .. }
            | SearchStage::Child { namespace, .. } => namespace,
            SearchStage::Root { .. } | SearchStage::Namespace { .. } => return None,
        };
        Some(match namespace {
            SelectedNamespace::Shared(record) => record.id,
            SelectedNamespace::Source(namespace) => namespace.aggregate_id(),
            SelectedNamespace::Builder { aggregate, .. } => *aggregate,
        })
    }

    fn step(
        &mut self,
        view: &impl AggregateView,
        name: &str,
        origin: MemberAccessOrigin,
        visiting: &mut BTreeSet<AggregateId>,
    ) -> Result<SearchAction, MemberSelectionError> {
        match &mut self.stage {
            SearchStage::Root { ty, visited } => {
                let record = view
                    .type_record(*ty)
                    .ok_or(MemberSelectionError::MissingType(*ty))?;
                if !visited.insert(*ty) {
                    return Ok(SearchAction::Finish(Err(MemberSelectionError::Cycle)));
                }
                match record.as_ref() {
                    Type::Distinct { underlying, .. } => *ty = *underlying,
                    Type::Aggregate { definition, .. } => {
                        self.stage = SearchStage::Namespace {
                            ty: *ty,
                            aggregate: *definition,
                        };
                    },
                    _ => return Ok(SearchAction::Finish(Ok(None))),
                }
            },
            SearchStage::Namespace { aggregate: id, .. } => {
                let record = view
                    .member_namespace(*id)?
                    .ok_or(MemberSelectionError::PendingAggregate(*id))?;
                if !is_storage_aggregate(&record) {
                    return Ok(SearchAction::Finish(Ok(None)));
                }
                if !visiting.insert(*id) {
                    return Ok(SearchAction::Finish(Err(MemberSelectionError::Cycle)));
                }
                self.stage = SearchStage::Select(SelectedNamespace::select(view, record)?);
            },
            SearchStage::Select(namespace) => {
                let record = namespace.read(view)?;
                let fields = field_records(&record)?;
                let direct = fields
                    .iter()
                    .enumerate()
                    .filter(|(_, member)| {
                        member.name() == name && member.access().is_accessible_from(origin)
                    })
                    .map(|(ordinal, member)| (ordinal, member.identity()))
                    .collect::<Vec<_>>();
                let selected = match direct.as_slice() {
                    [selected] => Some(*selected),
                    [] => None,
                    _ => return Ok(SearchAction::Finish(Err(MemberSelectionError::Ambiguous))),
                };
                let union_tag = selected.is_none()
                    && record
                        .union_tag
                        .as_ref()
                        .is_some_and(|tag| tag.name == name);
                let promoted = if selected.is_none() {
                    fields
                        .iter()
                        .enumerate()
                        .filter(|(_, member)| {
                            member.exposure().promotes(name)
                                && member.access().is_accessible_from(origin)
                        })
                        .map(|(ordinal, member)| (ordinal, member.identity()))
                        .collect()
                } else {
                    std::collections::VecDeque::new()
                };
                drop(record);
                let SearchStage::Select(namespace) =
                    std::mem::replace(&mut self.stage, SearchStage::Root {
                        ty: self.root,
                        visited: BTreeSet::new(),
                    })
                else {
                    unreachable!("selected namespace stage");
                };
                self.stage = match selected {
                    Some((ordinal, identity)) => SearchStage::Direct {
                        namespace,
                        ordinal,
                        identity,
                    },
                    None if union_tag => SearchStage::UnionTag(namespace),
                    None => SearchStage::Promoted {
                        namespace,
                        remaining: promoted,
                        candidates: Vec::new(),
                        cycle: false,
                    },
                };
            },
            SearchStage::UnionTag(namespace) => {
                view.union_tag_type(&namespace.read(view)?)?;
                return Ok(SearchAction::Finish(Ok(Some(vec![MemberStep::UnionTag]))));
            },
            SearchStage::UnionTagReady(_) => {
                return Ok(SearchAction::Finish(Ok(Some(vec![MemberStep::UnionTag]))));
            },
            SearchStage::Direct {
                namespace,
                ordinal,
                identity,
            } => {
                view.member_type(&namespace.read(view)?, *ordinal)?;
                return Ok(SearchAction::Finish(Ok(Some(vec![MemberStep::Member(
                    *identity,
                )]))));
            },
            SearchStage::DirectReady { identity, .. } => {
                return Ok(SearchAction::Finish(Ok(Some(vec![MemberStep::Member(
                    *identity,
                )]))));
            },
            SearchStage::Promoted {
                remaining,
                candidates,
                cycle,
                ..
            } => {
                let Some((ordinal, identity)) = remaining.pop_front() else {
                    let result = if candidates.len() > 1 {
                        Err(MemberSelectionError::Ambiguous)
                    } else if *cycle {
                        Err(MemberSelectionError::Cycle)
                    } else {
                        Ok(candidates.pop())
                    };
                    return Ok(SearchAction::Finish(result));
                };
                let SearchStage::Promoted {
                    namespace,
                    remaining,
                    candidates,
                    cycle,
                } = std::mem::replace(&mut self.stage, SearchStage::Root {
                    ty: self.root,
                    visited: BTreeSet::new(),
                })
                else {
                    unreachable!("promoted member stage");
                };
                self.stage = SearchStage::PromotedType {
                    namespace,
                    ordinal,
                    identity,
                    remaining,
                    candidates,
                    cycle,
                };
            },
            SearchStage::PromotedType {
                namespace, ordinal, ..
            } => {
                let ty = view.member_type(&namespace.read(view)?, *ordinal)?;
                let SearchStage::PromotedType {
                    namespace,
                    identity,
                    remaining,
                    candidates,
                    cycle,
                    ..
                } = std::mem::replace(&mut self.stage, SearchStage::Root {
                    ty: self.root,
                    visited: BTreeSet::new(),
                })
                else {
                    unreachable!("resolved promoted member stage");
                };
                self.stage = SearchStage::PromotedResolved {
                    namespace,
                    ty,
                    identity,
                    remaining,
                    candidates,
                    cycle,
                };
            },
            SearchStage::PromotedResolved { ty, identity, .. } => {
                let ty = *ty;
                let (ty, dereference) = match view.type_record(ty).as_deref() {
                    Some(Type::Pointer { pointee, .. }) => (*pointee, true),
                    Some(_) => (ty, false),
                    None => return Err(MemberSelectionError::MissingType(ty)),
                };
                let mut prefix = vec![MemberStep::Member(*identity)];
                if dereference {
                    prefix.push(MemberStep::Dereference { edge: *identity });
                }
                let SearchStage::PromotedResolved {
                    namespace,
                    remaining,
                    candidates,
                    cycle,
                    ..
                } = std::mem::replace(&mut self.stage, SearchStage::Root {
                    ty: self.root,
                    visited: BTreeSet::new(),
                })
                else {
                    unreachable!("promoted member type stage");
                };
                self.stage = SearchStage::Child {
                    namespace,
                    prefix,
                    remaining,
                    candidates,
                    cycle,
                };
                return Ok(SearchAction::Child(ty));
            },
            SearchStage::Child { .. } => unreachable!("active child owns the top search frame"),
        }
        Ok(SearchAction::Continue)
    }

    fn accept_child(
        &mut self,
        result: Result<Option<Vec<MemberStep>>, MemberSelectionError>,
    ) -> Result<(), MemberSelectionError> {
        let SearchStage::Child {
            prefix,
            candidates,
            cycle,
            ..
        } = &mut self.stage
        else {
            unreachable!("member path result has a retained parent");
        };
        match result {
            Ok(Some(path)) => {
                prefix.extend(path);
                candidates.push(std::mem::take(prefix));
            },
            Ok(None) => {},
            Err(MemberSelectionError::Cycle) => *cycle = true,
            Err(error) => return Err(error),
        }
        let SearchStage::Child {
            namespace,
            remaining,
            candidates,
            cycle,
            ..
        } = std::mem::replace(&mut self.stage, SearchStage::Root {
            ty: self.root,
            visited: BTreeSet::new(),
        })
        else {
            unreachable!("completed promoted child stage");
        };
        self.stage = SearchStage::Promoted {
            namespace,
            remaining,
            candidates,
            cycle,
        };
        Ok(())
    }
}
