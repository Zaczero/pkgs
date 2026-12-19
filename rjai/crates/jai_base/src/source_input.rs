//! Identity of an actual Compiler source request, independent of graph order.

use crate::TicketSource;

static NEXT_SOURCE_INPUT: TicketSource = TicketSource::new();

/// One prepared Compiler request in its original store and workspace.
///
/// This is inert identity, not source-publication authority or lexical priority.
/// The engine validates the original published input before binding a graph
/// admission to it. A preloaded source does not acquire a Compiler identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompilerSourceInput {
    store: u64,
    workspace_slot: u32,
    workspace_generation: u64,
    request: u64,
}

impl CompilerSourceInput {
    /// Issue a request identity before preparing its source publication.
    /// Refusal retains the same identity; publication assigns its engine index.
    pub fn issue(store: u64, workspace_slot: u32, workspace_generation: u64) -> Self {
        let request = NEXT_SOURCE_INPUT
            .try_issue()
            .expect("Compiler source input identity space is exhausted")
            .get();
        Self {
            store,
            workspace_slot,
            workspace_generation,
            request,
        }
    }

    /// Whether this request was issued in the supplied actual input owner.
    pub fn belongs_to(self, store: u64, workspace_slot: u32, workspace_generation: u64) -> bool {
        self.store == store
            && self.workspace_slot == workspace_slot
            && self.workspace_generation == workspace_generation
    }
}

/// The input that caused a graph admission. Graph position is kept separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SourceAdmissionInput {
    /// An original prepared source, with no invented Compiler add operation.
    Prepared,
    /// The actual captured engine source request that this admission answers.
    Compiler(CompilerSourceInput),
}

impl SourceAdmissionInput {
    pub fn compiler(self) -> Option<CompilerSourceInput> {
        match self {
            Self::Prepared => None,
            Self::Compiler(input) => Some(input),
        }
    }
}
