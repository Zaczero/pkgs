use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkspaceSourceIndex(pub usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceSourceKind {
    File,
    String,
}

#[derive(Clone, Debug)]
pub struct WorkspaceSource {
    /// Prepared acquisition data or the actual issuing Compiler request.
    /// Engine publication accepts only its own issued Compiler input.
    pub input: jai_base::SourceAdmissionInput,
    pub kind: WorkspaceSourceKind,
    pub destination: jai_base::WorkspaceSourceDestination,
    pub name: Vec<u8>,
    pub bytes: Vec<u8>,
    pub origin: Option<jai_base::SourceOrigin>,
    /// Exact instance or private template whose job published this string.
    /// `None` is reserved for host/API sources published before a semantic
    /// graph exists; reentrant publication retains its real source domain.
    pub owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitInstanceFingerprint>>,
}

impl WorkspaceSource {
    pub fn input(&self) -> jai_base::SourceAdmissionInput {
        self.input
    }
}

/// Source state equality does not grant or compare publication authority.
impl PartialEq for WorkspaceSource {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.destination == other.destination
            && self.name == other.name
            && self.bytes == other.bytes
            && self.origin == other.origin
            && self.owner == other.owner
    }
}

impl Eq for WorkspaceSource {}

#[derive(Debug)]
pub(in crate::workspace) struct PreparedSource {
    pub(super) workspace: WorkspaceHandle,
    pub(super) source: Option<WorkspaceSource>,
    pub(super) message: Option<WorkspaceMessageDraft>,
    pub(super) reads: WorkspaceReadSet,
}

pub(super) struct AdmittedSourceInput<'store, 'draft> {
    slots: AdmittedMessageSlots<'store>,
    workspace: WorkspaceHandle,
    source_index: WorkspaceSourceIndex,
    next_state: Option<WorkspaceState>,
    revisions: WorkspaceRevisionPlan,
    commit_count: u64,
    prepared: &'draft mut PreparedSource,
}

impl PreparedSource {
    pub(super) fn publish(
        mut self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    pub(super) fn admit<'store, 'draft>(
        &'draft mut self,
        store: &'store mut WorkspaceStore,
    ) -> Result<AdmittedSourceInput<'store, 'draft>, WorkspaceError> {
        self.reads.validate(store)?;
        let source = self
            .source
            .as_ref()
            .ok_or(WorkspaceError::PreparationConsumed)?;
        if !source.input.compiler().is_some_and(|input| {
            input.belongs_to(
                store.identity(),
                self.workspace.slot,
                self.workspace.generation,
            )
        }) {
            return Err(WorkspaceError::InvalidMessage(
                "source input belongs to another store or workspace".into(),
            ));
        }
        self.message
            .as_ref()
            .ok_or(WorkspaceError::PreparationConsumed)?;
        if source.name.iter().all(u8::is_ascii_whitespace) {
            return Err(WorkspaceError::EmptyName);
        }
        let phase = store.phase(self.workspace)?;
        if !store.accepts_source_admission(self.workspace)? {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::SourcesOpen,
            });
        }
        let source_index = WorkspaceSourceIndex(store.record(self.workspace)?.sources.len());
        let mut owners = vec![
            WorkspaceRevisionOwner::Sources(self.workspace),
            WorkspaceRevisionOwner::Messages(self.workspace),
        ];
        if source.destination != jai_base::WorkspaceSourceDestination::Program {
            owners.push(WorkspaceRevisionOwner::OptionsAdmission(self.workspace));
        }
        let next_state = if phase == WorkspacePhase::Created {
            let state = store.state(self.workspace)?;
            owners.push(WorkspaceRevisionOwner::Lifecycle(self.workspace));
            Some(WorkspaceState::pre_phase(
                WorkspacePhase::SourcesOpen,
                state.target().cloned(),
            ))
        } else {
            None
        };
        let commit_count = 1 + u64::from(next_state.is_some());
        store.preflight_commits(commit_count)?;
        store
            .record_mut(self.workspace)?
            .sources
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let revisions = store.plan_revision_updates(owners)?;
        let retained = store.record(self.workspace)?.terminal_message_reservation;
        let slots = store.admit_message_slots(self.workspace, 1, retained)?;
        Ok(AdmittedSourceInput {
            slots,
            workspace: self.workspace,
            source_index,
            next_state,
            revisions,
            commit_count,
            prepared: self,
        })
    }
}

impl AdmittedSourceInput<'_, '_> {
    pub(super) fn apply(self) -> AppliedWorkspaceOperation {
        let AdmittedSourceInput {
            slots,
            workspace,
            source_index,
            next_state,
            revisions,
            commit_count,
            prepared,
        } = self;
        let message = prepared
            .message
            .take()
            .expect("admitted source retains its prepared message");
        let source = prepared
            .source
            .take()
            .expect("admitted source retains its prepared source");
        let message_sequence = slots
            .first_sequence()
            .expect("accepted workspace input publishes one FILE message");
        let store = slots.publish(std::iter::once(message));
        let kind = source.kind;
        let owner = source.owner;
        let record = store.records[workspace.slot as usize]
            .as_mut()
            .expect("accepted workspace input retains its workspace");
        record.sources.push(source);
        let opens_workspace = next_state.is_some();
        if let Some(state) = next_state {
            record.state = state;
        }
        let revisions = revisions.apply(store);
        for _ in 0..commit_count {
            store.commit();
        }
        if opens_workspace {
            store.record_phase_milestone(workspace);
        }
        let source_revision = revisions
            .iter()
            .find(|stamp| stamp.owner() == WorkspaceRevisionOwner::Sources(workspace))
            .expect("accepted workspace input advances its source revision")
            .clone();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
            receipt: OperationCommitReceiptKind::AcceptedWorkspaceInput(
                AcceptedWorkspaceInputReceipt {
                    workspace,
                    source_index,
                    kind,
                    owner,
                    source_revision,
                    revisions,
                    message_sequence,
                },
            ),
        }
    }
}
