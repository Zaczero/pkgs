//! Verify and publish captured bytes independently of the host filesystem.

use super::*;

impl OwnedProviderFiles {
    pub(crate) fn capture_file<T>(
        &mut self,
        source: &SourceDirectory,
        identity: &FileIdentity,
        validate: impl FnOnce(&[u8]) -> Result<T, ProviderError>,
    ) -> Result<T, ProviderError> {
        let bytes = source.read_regular_file(&identity.relative_path)?;
        let actual = *blake3::hash(&bytes).as_bytes();
        if actual != identity.blake3 {
            return Err(ProviderError::content_mismatch(
                source.path.join(&identity.relative_path),
                identity.blake3,
                actual,
            ));
        }
        let validated = validate(&bytes)?;
        self.capture_verified_bytes(&identity.relative_path, &bytes, actual)?;
        Ok(validated)
    }

    pub(crate) fn capture_bytes(
        &mut self,
        relative: &Path,
        bytes: &[u8],
    ) -> Result<(), ProviderError> {
        let identity = *blake3::hash(bytes).as_bytes();
        self.capture_verified_bytes(relative, bytes, identity)
    }

    fn capture_verified_bytes(
        &mut self,
        relative: &Path,
        bytes: &[u8],
        identity: [u8; 32],
    ) -> Result<(), ProviderError> {
        super::super::validate_relative(relative)?;
        if let Some(previous) = self.file_ids.get(relative) {
            if previous != &identity {
                return Err(ProviderError::content_mismatch(
                    self.path(relative),
                    *previous,
                    identity,
                ));
            }
            return Ok(());
        }
        self.write_file(relative, bytes)?;
        self.file_ids.insert(relative.to_owned(), identity);
        Ok(())
    }
}
