//! Message interception: intercept handles and skip flags, nested cursors, and
//! TYPECHECKED payload filtering.

use std::collections::BTreeSet;

use jai_comptime_protocol::{CompilerInterceptFlags, TypecheckedInterest};

use crate::workspace::operation::{
    AppliedWorkspaceOperation, CompilerOperationReply, OperationCommitReceiptKind,
};
use crate::workspace::publication::{
    WorkspaceAuthority, WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::{
    CompilerIntrinsicResponse, WorkspaceError, WorkspaceHandle, WorkspaceMessage,
    WorkspaceMessagePayload, WorkspacePhase, WorkspaceRevisionStamp, WorkspaceStore,
};

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct InterceptHandle {
    pub workspace: WorkspaceHandle,
    pub slot: u32,
}

/// An opaque intercept and exact committed cursor revision issued by a
/// successful begin-intercept or message-delivery reply.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CompilerMessageCursor {
    authority: WorkspaceAuthority,
    intercept: InterceptHandle,
    cursor_revision: WorkspaceRevisionStamp,
}

impl CompilerMessageCursor {
    pub fn intercept(&self) -> InterceptHandle {
        self.intercept
    }

    pub fn cursor_revision(&self) -> &WorkspaceRevisionStamp {
        &self.cursor_revision
    }

    fn issued(
        authority: WorkspaceAuthority,
        intercept: InterceptHandle,
        cursor_revision: WorkspaceRevisionStamp,
    ) -> Self {
        debug_assert_eq!(
            cursor_revision.owner(),
            WorkspaceRevisionOwner::Intercept(intercept)
        );
        Self {
            authority,
            intercept,
            cursor_revision,
        }
    }
}
/// Result of polling the active intercept without collapsing empty states.
///
/// - `Message` — a queued message was consumed (cursor advanced).
/// - `Pending` — intercept is open but the cursor is at the end; a coordinator
///   may pump more work and publish further messages.
/// - `Closed` — no active intercept (or it has ended); `compiler_wait_for_message`
///   returns a null `*Message`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActiveMessageWait {
    Message(WorkspaceMessage),
    Pending,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedMessageWait {
    authority: WorkspaceAuthority,
    intercept: InterceptHandle,
    cursor_revision: WorkspaceRevisionStamp,
    messages: WorkspaceRevisionStamp,
}

impl PreparedMessageWait {
    pub fn intercept(&self) -> InterceptHandle {
        self.intercept
    }

    pub fn message_revision(&self) -> &WorkspaceRevisionStamp {
        &self.messages
    }

    pub fn cursor_revision(&self) -> &WorkspaceRevisionStamp {
        &self.cursor_revision
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedMessageDelivery {
    authority: WorkspaceAuthority,
    intercept: InterceptHandle,
    cursor_revision: WorkspaceRevisionStamp,
    phase_revision: WorkspaceRevisionStamp,
    sequence: u64,
    next_cursor: usize,
    projection_flags: CompilerInterceptFlags,
    message: WorkspaceMessage,
    phase: WorkspacePhase,
    public_workspace: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedMessageCommit {
    authority: WorkspaceAuthority,
    intercept: InterceptHandle,
    cursor_revision: WorkspaceRevisionStamp,
    phase_revision: WorkspaceRevisionStamp,
    sequence: u64,
    next_cursor: usize,
    projection_flags: CompilerInterceptFlags,
    phase: WorkspacePhase,
    public_workspace: i64,
}

impl PreparedMessageDelivery {
    pub fn intercept(&self) -> InterceptHandle {
        self.intercept
    }

    pub fn cursor_revision(&self) -> &WorkspaceRevisionStamp {
        &self.cursor_revision
    }

    pub fn message(&self) -> &WorkspaceMessage {
        &self.message
    }

    pub fn phase(&self) -> WorkspacePhase {
        self.phase
    }

    pub fn public_workspace(&self) -> i64 {
        self.public_workspace
    }

    pub fn into_parts(self) -> (PreparedMessageCommit, WorkspaceMessage) {
        (
            PreparedMessageCommit {
                authority: self.authority,
                intercept: self.intercept,
                cursor_revision: self.cursor_revision,
                phase_revision: self.phase_revision,
                sequence: self.sequence,
                next_cursor: self.next_cursor,
                projection_flags: self.projection_flags,
                phase: self.phase,
                public_workspace: self.public_workspace,
            },
            self.message,
        )
    }
}

impl PreparedMessageCommit {
    pub fn message_identity(&self, sequence: u64) -> WorkspaceMessageIdentity {
        WorkspaceMessageIdentity {
            authority: self.authority.clone(),
            workspace: self.intercept.workspace,
            sequence,
            projection_flags: self.projection_flags,
        }
    }

    pub fn intercept(&self) -> InterceptHandle {
        self.intercept
    }

    pub fn cursor_revision(&self) -> &WorkspaceRevisionStamp {
        &self.cursor_revision
    }

    pub fn phase_revision(&self) -> &WorkspaceRevisionStamp {
        &self.phase_revision
    }

    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    pub fn phase(&self) -> WorkspacePhase {
        self.phase
    }

    pub fn public_workspace(&self) -> i64 {
        self.public_workspace
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PreparedActiveMessageWait {
    Message(Box<PreparedMessageDelivery>),
    Pending(PreparedMessageWait),
    Closed(PreparedMessageRead),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedMessageRead {
    pub(super) reads: WorkspaceReadSet,
}

impl PreparedMessageRead {
    pub fn validate(&self, store: &WorkspaceStore) -> Result<(), WorkspaceError> {
        self.reads.validate(store)
    }
}

pub struct AdmittedMessageDelivery<'a> {
    store: &'a mut WorkspaceStore,
    intercept: InterceptHandle,
    next_cursor: usize,
    next_revision: u64,
}

impl AdmittedMessageDelivery<'_> {
    pub fn next_cursor(&self) -> CompilerMessageCursor {
        let authority = self.store.authority.clone();
        let intercept = self.intercept;
        CompilerMessageCursor::issued(
            authority.clone(),
            intercept,
            WorkspaceRevisionStamp::new(
                authority,
                WorkspaceRevisionOwner::Intercept(intercept),
                self.next_revision,
            ),
        )
    }

    pub fn commit(self) {
        let _ = self.commit_with_cursor();
    }

    pub fn commit_with_cursor(self) -> CompilerMessageCursor {
        let cursor = self.next_cursor();
        self.store
            .intercept_mut(self.intercept)
            .expect("admitted intercept")
            .cursor = self.next_cursor;
        self.store.set_revision(
            WorkspaceRevisionOwner::Intercept(self.intercept),
            self.next_revision,
        );
        self.store.commit();
        cursor
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WorkspaceMessageIdentity {
    authority: WorkspaceAuthority,
    workspace: WorkspaceHandle,
    sequence: u64,
    projection_flags: CompilerInterceptFlags,
}

impl WorkspaceMessageIdentity {
    pub fn source_destination(
        &self,
        store: &WorkspaceStore,
        workspace: WorkspaceHandle,
    ) -> Result<jai_base::WorkspaceSourceDestination, WorkspaceError> {
        if self.authority != store.authority || self.workspace != workspace {
            return Err(WorkspaceError::InvalidMessage(
                "add_build_string target belongs to another workspace or store".into(),
            ));
        }
        let message = store
            .messages(workspace)?
            .iter()
            .find(|message| message.sequence == self.sequence)
            .ok_or_else(|| {
                WorkspaceError::InvalidMessage(
                    "add_build_string target is no longer available".into(),
                )
            })?;
        message.source_destination()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct InterceptRecord {
    pub(super) workspace: WorkspaceHandle,
    cursor: usize,
    flags: CompilerInterceptFlags,
    pub(super) active: bool,
    pub(super) previous: Option<InterceptHandle>,
    pub(super) revision: u64,
}

impl InterceptRecord {
    fn next_public_message<'a>(
        &self,
        messages: &'a [WorkspaceMessage],
    ) -> Option<(usize, &'a WorkspaceMessage)> {
        // Report observations remain private and do not consume a public intercept position.
        messages
            .iter()
            .enumerate()
            .skip(self.cursor)
            .find(|(_, message)| !matches!(message.kind(), crate::WorkspaceMessageKind::Report(_)))
    }
}

#[derive(Debug)]
pub(super) enum PreparedInterceptOperation {
    Begin(PreparedBeginIntercept),
    End(PreparedEndIntercept),
}

#[derive(Debug)]
pub(super) struct PreparedBeginIntercept {
    workspace: WorkspaceHandle,
    flags: CompilerInterceptFlags,
}

#[derive(Debug)]
pub(super) struct PreparedEndIntercept {
    intercept: InterceptHandle,
    reads: WorkspaceReadSet,
}

struct AdmittedBeginIntercept<'a> {
    store: &'a mut WorkspaceStore,
    handle: InterceptHandle,
    cursor: usize,
    previous: Option<InterceptHandle>,
    flags: CompilerInterceptFlags,
    revisions: WorkspaceRevisionPlan,
}

struct AdmittedEndIntercept<'a> {
    store: &'a mut WorkspaceStore,
    intercept: InterceptHandle,
    changes_active: bool,
    active_after: Option<InterceptHandle>,
    revisions: WorkspaceRevisionPlan,
}

fn filter_intercept_message(
    mut message: WorkspaceMessage,
    flags: CompilerInterceptFlags,
) -> WorkspaceMessage {
    let Some(WorkspaceMessagePayload::Typechecked {
        declarations,
        all,
        procedure_headers,
        code_tree,
        procedure_bodies,
        structs,
        ..
    }) = message.payload_mut()
    else {
        return message;
    };
    let interest = flags.typechecked_interest();
    if interest.is_empty() {
        declarations.clear();
        all.clear();
        procedure_headers.clear();
        *code_tree = None;
        procedure_bodies.clear();
        structs.clear();
    } else {
        if !interest.contains(TypecheckedInterest::PROCEDURE_HEADERS) {
            procedure_headers.clear();
        }
        if !interest.contains(TypecheckedInterest::DECLARATIONS) {
            declarations.clear();
        }
        if !interest.contains(TypecheckedInterest::PROCEDURE_BODIES) {
            procedure_bodies.clear();
        }
        if !interest.contains(TypecheckedInterest::STRUCTS) {
            structs.clear();
        }
        if !interest.contains(TypecheckedInterest::UNNOTED) {
            declarations.retain(|entry| !entry.notes.is_empty());
            procedure_bodies.retain(|entry| !entry.notes.is_empty());
            structs.retain(|entry| !entry.notes.is_empty());
            procedure_headers.retain(|header| !header.notes.is_empty());
            let all_nodes = all.iter().copied().collect::<BTreeSet<_>>();
            let roots = all
                .iter()
                .copied()
                .filter(|id| {
                    code_tree
                        .as_ref()
                        .and_then(|image| image.primary().nodes.get(*id as usize))
                        .is_some_and(|node| {
                            node.child_edges.iter().any(|edge| {
                                matches!(
                                    edge.role,
                                    jai_codetree::CodeChildRole::DeclarationNote(_)
                                        | jai_codetree::CodeChildRole::ProcedureHeaderNote(_)
                                        | jai_codetree::CodeChildRole::StructNote(_)
                                        | jai_codetree::CodeChildRole::EnumNote(_)
                                )
                            })
                        })
                })
                .collect::<Vec<_>>();
            let mut included = BTreeSet::new();
            let mut pending = roots;
            while let Some(id) = pending.pop() {
                if !all_nodes.contains(&id) || !included.insert(id) {
                    continue;
                }
                if let Some(node) = code_tree
                    .as_ref()
                    .and_then(|image| image.primary().nodes.get(id as usize))
                {
                    pending.extend(node.children().map(|child| child.0));
                }
            }
            all.retain(|id| included.contains(id));
        }
    }
    message
}

impl WorkspaceStore {
    pub fn begin_intercept(
        &mut self,
        workspace: WorkspaceHandle,
    ) -> Result<InterceptHandle, WorkspaceError> {
        self.begin_intercept_with_flags(workspace, 0)
    }

    pub fn begin_intercept_with_flags(
        &mut self,
        workspace: WorkspaceHandle,
        flags: u64,
    ) -> Result<InterceptHandle, WorkspaceError> {
        let applied = self
            .prepare_begin_intercept(workspace, flags)?
            .publish(self)?;
        let CompilerOperationReply::Intrinsic(crate::CompilerIntrinsicResponse::Intercept(handle)) =
            applied.reply
        else {
            unreachable!("intercept admission owns its typed reply");
        };
        Ok(handle)
    }

    pub fn begin_intercept_with_cursor(
        &mut self,
        workspace: WorkspaceHandle,
        flags: u64,
    ) -> Result<(InterceptHandle, CompilerMessageCursor), WorkspaceError> {
        let handle = self.begin_intercept_with_flags(workspace, flags)?;
        let cursor = self.compiler_message_cursor(handle)?;
        Ok((handle, cursor))
    }

    fn compiler_message_cursor(
        &self,
        intercept: InterceptHandle,
    ) -> Result<CompilerMessageCursor, WorkspaceError> {
        self.intercept(intercept)?;
        let cursor_revision = self.revision_stamp(WorkspaceRevisionOwner::Intercept(intercept))?;
        Ok(CompilerMessageCursor::issued(
            self.authority.clone(),
            intercept,
            cursor_revision,
        ))
    }

    pub fn validate_compiler_message_cursor(
        &self,
        cursor: &CompilerMessageCursor,
    ) -> Result<(), WorkspaceError> {
        self.validate_authority(&cursor.authority)?;
        if cursor.cursor_revision.owner() != WorkspaceRevisionOwner::Intercept(cursor.intercept) {
            return Err(WorkspaceError::InvalidIntercept(cursor.intercept));
        }
        self.validate_revision_stamp(&cursor.cursor_revision)?;
        self.intercept(cursor.intercept)?;
        Ok(())
    }

    pub fn resolve_compiler_message_cursor(
        &self,
        cursor: &CompilerMessageCursor,
    ) -> Result<crate::CompilerMessageObservation, WorkspaceError> {
        self.validate_compiler_message_cursor(cursor)?;
        match self.prepare_message_wait(cursor.intercept)? {
            PreparedActiveMessageWait::Message(delivery) => {
                let (commit, message) = delivery.into_parts();
                let data = crate::compiler_message_data(
                    message,
                    commit.phase(),
                    commit.public_workspace(),
                )
                .map_err(WorkspaceError::InvalidMessage)?;
                Ok(crate::CompilerMessageObservation::Selected {
                    commit,
                    message: Box::new(data),
                })
            },
            PreparedActiveMessageWait::Pending(wait) => {
                Ok(crate::CompilerMessageObservation::Pending(wait))
            },
            PreparedActiveMessageWait::Closed(read) => {
                Ok(crate::CompilerMessageObservation::Closed(read))
            },
        }
    }

    /// The parts of a TYPECHECKED message that some open interception of
    /// `workspace` will receive. Messages are only observable from an
    /// interception's cursor onward, so producers skip building the rest.
    pub fn typechecked_interest(&self, workspace: WorkspaceHandle) -> TypecheckedInterest {
        self.intercepts
            .iter()
            .filter(|record| record.active && record.workspace == workspace)
            .map(|record| record.flags.typechecked_interest())
            .collect()
    }

    pub fn active_intercept(&self) -> Option<InterceptHandle> {
        self.active_intercept
    }

    /// Inspect the active intercept without consuming its message cursor.
    /// Callers may build and validate a reply from `Message` before committing
    /// the returned delivery.
    pub fn prepare_active_message_wait(&self) -> Result<PreparedActiveMessageWait, WorkspaceError> {
        let Some(intercept) = self.active_intercept else {
            return Ok(PreparedActiveMessageWait::Closed(PreparedMessageRead {
                reads: self.capture_read_set([])?,
            }));
        };
        self.prepare_message_wait(intercept)
    }

    pub fn prepare_message_wait(
        &self,
        intercept: InterceptHandle,
    ) -> Result<PreparedActiveMessageWait, WorkspaceError> {
        let record = self.intercept(intercept)?;
        let workspace = self.record(record.workspace)?;
        let eligible = record.next_public_message(&workspace.messages);
        if !record.active
            || eligible.is_none()
                && matches!(
                    workspace.state.phase(),
                    WorkspacePhase::Complete | WorkspacePhase::Failed | WorkspacePhase::Cancelled
                )
        {
            return Ok(PreparedActiveMessageWait::Closed(PreparedMessageRead {
                reads: self.capture_read_set([])?,
            }));
        }
        let Some((position, message)) = eligible else {
            return Ok(PreparedActiveMessageWait::Pending(PreparedMessageWait {
                authority: self.authority.clone(),
                intercept,
                cursor_revision: self
                    .revision_stamp(WorkspaceRevisionOwner::Intercept(intercept))?,
                messages: self
                    .revision_stamp(WorkspaceRevisionOwner::Messages(record.workspace))?,
            }));
        };
        let phase = self.phase(record.workspace)?;
        let public_workspace = self.public_handle(record.workspace)?;
        let projection_flags = if message.kind() == crate::WorkspaceMessageKind::Typechecked {
            record.flags
        } else {
            CompilerInterceptFlags::NONE
        };
        Ok(PreparedActiveMessageWait::Message(Box::new(
            PreparedMessageDelivery {
                authority: self.authority.clone(),
                intercept,
                cursor_revision: self
                    .revision_stamp(WorkspaceRevisionOwner::Intercept(intercept))?,
                phase_revision: self
                    .revision_stamp(WorkspaceRevisionOwner::Lifecycle(record.workspace))?,
                sequence: message.sequence,
                next_cursor: position + 1,
                projection_flags,
                message: filter_intercept_message(message.clone(), record.flags),
                phase,
                public_workspace,
            },
        )))
    }

    /// Consume exactly the message previously prepared, after its caller has
    /// successfully formed the reply that will resume the original Run.
    pub fn commit_message_delivery(
        &mut self,
        delivery: PreparedMessageCommit,
    ) -> Result<(), WorkspaceError> {
        self.admit_message_delivery(&delivery)?.commit();
        Ok(())
    }

    pub fn admit_message_delivery(
        &mut self,
        delivery: &PreparedMessageCommit,
    ) -> Result<AdmittedMessageDelivery<'_>, WorkspaceError> {
        self.validate_authority(&delivery.authority)?;
        self.validate_revision_stamp(&delivery.cursor_revision)?;
        self.validate_revision_stamp(&delivery.phase_revision)?;
        let record = self.intercept(delivery.intercept)?;
        if !record.active
            || delivery.next_cursor <= record.cursor
            || self
                .record(record.workspace)?
                .messages
                .get(delivery.next_cursor - 1)
                .is_none_or(|message| message.sequence != delivery.sequence)
        {
            return Err(WorkspaceError::InvalidMessage(
                "prepared message no longer occupies its intercept cursor".into(),
            ));
        }
        let next_revision =
            self.next_revision(WorkspaceRevisionOwner::Intercept(delivery.intercept))?;
        self.committed_generation
            .checked_add(1)
            .ok_or(WorkspaceError::SequenceExhausted)?;
        Ok(AdmittedMessageDelivery {
            store: self,
            intercept: delivery.intercept,
            next_cursor: delivery.next_cursor,
            next_revision,
        })
    }

    pub fn validate_message_wait(&self, wait: &PreparedMessageWait) -> Result<(), WorkspaceError> {
        self.validate_message_wait_owner(wait)?;
        self.validate_revision_stamp(&wait.messages)
    }

    pub(super) fn validate_message_wait_owner(
        &self,
        wait: &PreparedMessageWait,
    ) -> Result<(), WorkspaceError> {
        self.validate_authority(&wait.authority)?;
        self.validate_revision_stamp(&wait.cursor_revision)?;
        Ok(())
    }

    pub fn wait_active_message(&mut self) -> Result<Option<WorkspaceMessage>, WorkspaceError> {
        match self.wait_active_message_status()? {
            ActiveMessageWait::Message(message) => Ok(Some(message)),
            ActiveMessageWait::Pending | ActiveMessageWait::Closed => Ok(None),
        }
    }

    /// Distinguish a queued intercept message from "not ready yet" vs "no intercept".
    ///
    /// `wait_active_message` collapses Pending and Closed to `None`, which is right for
    /// drivers that treat empty as "pump or error". The VM needs the three-way form so it
    /// can resume Closed as a null `*Message` while still suspending on Pending for the
    /// coordinator pump.
    pub fn wait_active_message_status(&mut self) -> Result<ActiveMessageWait, WorkspaceError> {
        let Some(intercept) = self.active_intercept else {
            return Ok(ActiveMessageWait::Closed);
        };
        if !self.intercept(intercept)?.active {
            return Ok(ActiveMessageWait::Closed);
        }
        Ok(match self.wait_message(intercept)? {
            Some(message) => ActiveMessageWait::Message(message),
            None => ActiveMessageWait::Pending,
        })
    }

    pub fn wait_message(
        &mut self,
        intercept: InterceptHandle,
    ) -> Result<Option<WorkspaceMessage>, WorkspaceError> {
        match self.prepare_message_wait(intercept)? {
            PreparedActiveMessageWait::Message(delivery) => {
                let (commit, message) = (*delivery).into_parts();
                self.commit_message_delivery(commit)?;
                Ok(Some(message))
            },
            PreparedActiveMessageWait::Pending(_) | PreparedActiveMessageWait::Closed(_) => {
                Ok(None)
            },
        }
    }

    pub fn end_intercept(&mut self, intercept: InterceptHandle) -> Result<(), WorkspaceError> {
        self.prepare_end_intercept(intercept)?.publish(self)?;
        Ok(())
    }

    pub(super) fn prepare_begin_intercept(
        &self,
        workspace: WorkspaceHandle,
        flags: u64,
    ) -> Result<PreparedBeginIntercept, WorkspaceError> {
        self.validate_live(workspace)?;
        self.next_revision(WorkspaceRevisionOwner::Intercepts)?;
        self.next_revision(WorkspaceRevisionOwner::ActiveIntercept)?;
        Ok(PreparedBeginIntercept {
            workspace,
            flags: CompilerInterceptFlags::from_bits_retain(flags),
        })
    }

    pub(super) fn prepare_end_intercept(
        &self,
        intercept: InterceptHandle,
    ) -> Result<PreparedEndIntercept, WorkspaceError> {
        self.intercept(intercept)?;
        self.next_revision(WorkspaceRevisionOwner::Intercept(intercept))?;
        self.next_revision(WorkspaceRevisionOwner::Intercepts)?;
        if self.active_intercept() == Some(intercept) {
            self.next_revision(WorkspaceRevisionOwner::ActiveIntercept)?;
        }
        Ok(PreparedEndIntercept {
            intercept,
            reads: self.capture_read_set([WorkspaceRevisionOwner::Intercept(intercept)])?,
        })
    }

    fn previous_active_intercept(
        &self,
        mut previous: Option<InterceptHandle>,
    ) -> Option<InterceptHandle> {
        while let Some(handle) = previous {
            let record = self
                .intercepts
                .get(handle.slot as usize)
                .filter(|record| record.workspace == handle.workspace)?;
            if record.active && self.is_live(record.workspace) {
                return Some(handle);
            }
            previous = record.previous;
        }
        None
    }

    pub(super) fn intercept(
        &self,
        handle: InterceptHandle,
    ) -> Result<&InterceptRecord, WorkspaceError> {
        self.validate_live(handle.workspace)?;
        self.intercepts
            .get(handle.slot as usize)
            .filter(|record| record.workspace == handle.workspace)
            .ok_or(WorkspaceError::InvalidIntercept(handle))
    }

    pub(super) fn intercept_mut(
        &mut self,
        handle: InterceptHandle,
    ) -> Result<&mut InterceptRecord, WorkspaceError> {
        self.validate_live(handle.workspace)?;
        self.intercepts
            .get_mut(handle.slot as usize)
            .filter(|record| record.workspace == handle.workspace)
            .ok_or(WorkspaceError::InvalidIntercept(handle))
    }
}

impl PreparedInterceptOperation {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        match self {
            Self::Begin(prepared) => prepared.publish(store),
            Self::End(prepared) => prepared.publish(store),
        }
    }
}

impl PreparedBeginIntercept {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn admit<'a>(
        self,
        store: &'a mut WorkspaceStore,
    ) -> Result<AdmittedBeginIntercept<'a>, WorkspaceError> {
        store.validate_live(self.workspace)?;
        store.preflight_commits(1)?;
        let slot =
            u32::try_from(store.intercepts.len()).map_err(|_| WorkspaceError::SequenceExhausted)?;
        store
            .intercepts
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let cursor = store.record(self.workspace)?.messages.len();
        let previous = store.active_intercept;
        let handle = InterceptHandle {
            workspace: self.workspace,
            slot,
        };
        let revisions = store.plan_revision_updates([
            WorkspaceRevisionOwner::Intercepts,
            WorkspaceRevisionOwner::ActiveIntercept,
        ])?;
        Ok(AdmittedBeginIntercept {
            store,
            handle,
            cursor,
            previous,
            flags: self.flags,
            revisions,
        })
    }
}

impl AdmittedBeginIntercept<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let AdmittedBeginIntercept {
            store,
            handle,
            cursor,
            previous,
            flags,
            revisions,
        } = self;
        store.intercepts.push(InterceptRecord {
            workspace: handle.workspace,
            cursor,
            flags,
            active: true,
            previous,
            revision: 0,
        });
        store.active_intercept = Some(handle);
        let revisions = revisions.apply(store);
        store.commit();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Intercept(handle)),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}

impl PreparedEndIntercept {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        Ok(self.admit(store)?.apply())
    }

    fn admit<'a>(
        self,
        store: &'a mut WorkspaceStore,
    ) -> Result<AdmittedEndIntercept<'a>, WorkspaceError> {
        self.reads.validate(store)?;
        store.preflight_commits(1)?;
        let previous = store.intercept(self.intercept)?.previous;
        let changes_active = store.active_intercept == Some(self.intercept);
        let active_after = if changes_active {
            store.previous_active_intercept(previous)
        } else {
            store.active_intercept
        };
        let mut owners = vec![
            WorkspaceRevisionOwner::Intercept(self.intercept),
            WorkspaceRevisionOwner::Intercepts,
        ];
        if active_after != store.active_intercept {
            owners.push(WorkspaceRevisionOwner::ActiveIntercept);
        }
        let revisions = store.plan_revision_updates(owners)?;
        Ok(AdmittedEndIntercept {
            store,
            intercept: self.intercept,
            changes_active,
            active_after,
            revisions,
        })
    }
}

impl AdmittedEndIntercept<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let AdmittedEndIntercept {
            store,
            intercept,
            changes_active,
            active_after,
            revisions,
        } = self;
        store
            .intercept_mut(intercept)
            .expect("admitted intercept remains live")
            .active = false;
        if changes_active {
            store.active_intercept = active_after;
        }
        let revisions = revisions.apply(store);
        store.commit();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}

#[cfg(test)]
mod cursor_tests;
