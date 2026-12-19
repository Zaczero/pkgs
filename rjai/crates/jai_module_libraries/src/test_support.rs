use std::path::{Path, PathBuf};

pub(crate) struct TestDirectory(pub(crate) PathBuf);

impl TestDirectory {
    pub(crate) fn new() -> Self {
        let path = tempfile::Builder::new()
            .prefix("jai-module-library-resolution-")
            .tempdir()
            .unwrap_or_else(|error| panic!("create module-library test directory: {error}"))
            .keep();
        Self(path.canonicalize().expect("physical test directory"))
    }

    pub(crate) fn path(&self, relative: impl AsRef<Path>) -> PathBuf {
        self.0.join(relative)
    }

    pub(crate) fn file(&self, name: &str) -> PathBuf {
        self.file_at(&self.path(name))
    }

    pub(crate) fn file_at(&self, path: &Path) -> PathBuf {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, []).unwrap();
        path.to_owned()
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
