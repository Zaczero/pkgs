use std::path::{Path, PathBuf};

use crate::{FileIdentity, ProviderError};

pub(crate) struct SourceDirectory {
    path: PathBuf,
}

impl SourceDirectory {
    pub(crate) fn open(path: &Path) -> Result<Self, ProviderError> {
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported on this host: {}",
            path.display()
        )))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn read_regular_file(&self, relative: &Path) -> Result<Vec<u8>, ProviderError> {
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported on this host: {}",
            self.path.join(relative).display()
        )))
    }

    pub(crate) fn list_regular_files(
        &self,
        relative: &Path,
    ) -> Result<Vec<PathBuf>, ProviderError> {
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported on this host: {}",
            self.path.join(relative).display()
        )))
    }
}

#[derive(Debug)]
pub(crate) struct OwnedProviderFiles {
    root: PathBuf,
}

impl OwnedProviderFiles {
    pub(crate) fn create(parent: &Path) -> Result<Self, ProviderError> {
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported under {}",
            parent.display()
        )))
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn path(&self, relative: &Path) -> PathBuf {
        self.root.join(relative)
    }

    pub(crate) fn read_regular_file(&self, relative: &Path) -> Result<Vec<u8>, ProviderError> {
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported on this host: {}",
            self.root.join(relative).display()
        )))
    }

    pub(crate) fn capture_file<T>(
        &mut self,
        source: &SourceDirectory,
        identity: &FileIdentity,
        validate: impl FnOnce(&[u8]) -> Result<T, ProviderError>,
    ) -> Result<T, ProviderError> {
        let _ = (source, identity, validate);
        Err(ProviderError::new(
            "bundled provider file capture is unsupported on this host",
        ))
    }

    pub(crate) fn capture_bytes(
        &mut self,
        relative: &Path,
        bytes: &[u8],
    ) -> Result<(), ProviderError> {
        let _ = bytes;
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported on this host: {}",
            relative.display()
        )))
    }

    pub(crate) fn require_regular_file(&self, relative: &Path) -> Result<PathBuf, ProviderError> {
        Err(ProviderError::new(format!(
            "bundled provider file capture is unsupported on this host: {}",
            relative.display()
        )))
    }

    pub(crate) fn cleanup(&mut self) -> Vec<crate::ProviderCleanupFailure> {
        Vec::new()
    }

    pub(crate) fn preserve(&self) {}
}
