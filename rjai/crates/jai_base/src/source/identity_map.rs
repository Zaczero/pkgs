use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum VfsLayer {
    Physical,
    Overlay,
    Generated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VfsFile {
    pub source: Vec<u8>,
    pub kind: SourceKind,
    pub origin: Option<SourceOrigin>,
}

#[derive(Clone, Debug, Default)]
pub struct Vfs {
    files: BTreeMap<(VfsLayer, String), VfsFile>,
    remaps: Vec<(String, String)>,
}

impl Vfs {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, layer: VfsLayer, path: impl AsRef<Path>, file: VfsFile) {
        self.files
            .insert((layer, normalize_path(path.as_ref())), file);
    }

    pub fn insert_physical(&mut self, path: impl AsRef<Path>, source: impl Into<Vec<u8>>) {
        self.insert(VfsLayer::Physical, path, VfsFile {
            source: source.into(),
            kind: SourceKind::Physical,
            origin: None,
        });
    }

    pub fn insert_overlay(&mut self, path: impl AsRef<Path>, source: impl Into<Vec<u8>>) {
        self.insert(VfsLayer::Overlay, path, VfsFile {
            source: source.into(),
            kind: SourceKind::Physical,
            origin: None,
        });
    }

    pub fn insert_generated(&mut self, generated: GeneratedSource) {
        let path = normalize_path_string(&generated.path);
        self.files.insert((VfsLayer::Generated, path), VfsFile {
            source: generated.source,
            kind: SourceKind::Generated,
            origin: Some(generated.origin),
        });
    }

    /// Map a virtual prefix to a backing prefix. The longest matching prefix wins, making
    /// nested workspace overlays deterministic regardless of insertion order.
    pub fn remap(&mut self, virtual_prefix: impl AsRef<Path>, backing_prefix: impl AsRef<Path>) {
        self.remaps.push((
            normalize_path(virtual_prefix.as_ref()),
            normalize_path(backing_prefix.as_ref()),
        ));
        self.remaps.sort_by(|left, right| {
            right
                .0
                .len()
                .cmp(&left.0.len())
                .then_with(|| left.cmp(right))
        });
    }

    pub fn resolve_path(&self, path: impl AsRef<Path>) -> String {
        let path = normalize_path(path.as_ref());
        self.remaps
            .iter()
            .find_map(|(from, to)| {
                let suffix = Path::new(&path).strip_prefix(from).ok()?;
                if suffix.as_os_str().is_empty() {
                    return Some(to.clone());
                }
                let joined = Path::new(to).join(suffix);
                Some(normalize_path_string(
                    joined.to_str().expect("UTF-8 path keys"),
                ))
            })
            .unwrap_or(path)
    }

    pub fn get(&self, path: impl AsRef<Path>) -> Option<&VfsFile> {
        let path = self.resolve_path(path);
        [VfsLayer::Generated, VfsLayer::Overlay, VfsLayer::Physical]
            .iter()
            .find_map(|layer| self.files.get(&(*layer, path.clone())))
    }

    pub fn contains(&self, path: impl AsRef<Path>) -> bool {
        self.get(path).is_some()
    }
}
