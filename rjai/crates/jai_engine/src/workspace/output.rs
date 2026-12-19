//! Immutable terminal output publication, retained independently of workspace lifetime.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::*;
use crate::{CustomLinkState, LinkPlanManifest, OutputType};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedOutput {
    pub path: PathBuf,
    pub kind: OutputType,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceCompletion {
    pub(super) target: Option<jai_semantic_model::FrozenTarget>,
    pub(super) manifest: Option<LinkPlanManifest>,
    pub(super) custom_link: CustomLinkState,
    pub(super) output: Option<PublishedOutput>,
}

impl WorkspaceCompletion {
    pub fn target(&self) -> Option<&jai_semantic_model::FrozenTarget> {
        self.target.as_ref()
    }

    pub fn output(&self) -> Option<&PublishedOutput> {
        self.output.as_ref()
    }

    pub fn executable_name(&self) -> Vec<u8> {
        self.output
            .as_ref()
            .and_then(|output| output.path.file_name())
            .map(|name| jai_base::path_to_bytes(Path::new(name)))
            .unwrap_or_default()
    }
}

impl WorkspaceStore {
    pub fn completion(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<Option<Arc<WorkspaceCompletion>>, WorkspaceError> {
        Ok(match &self.record(handle)?.state {
            WorkspaceState::Complete { completion } => Some(Arc::clone(completion)),
            _ => None,
        })
    }
}
