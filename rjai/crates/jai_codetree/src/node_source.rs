//! Syntax provenance and occurrence presentation, independent of editable metadata.

use std::sync::{Arc, OnceLock};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{CodeChildRole, CodeNodeId, CodeSource, CodeTree, CodeTreeError, PublishedCodeTree};

/// An authored flat syntax role. A selector is a token selected by a member
/// node, not an expression node or another use of the member's base type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthoredSyntax {
    Node(jai_parse::NodeId),
    Selector(jai_parse::TokenId),
    /// A macro's unwritten binder has no token. Its identity is the loop
    /// occurrence and slot, even if an explicit binder has the same spelling.
    ImplicitIterator {
        owner: jai_parse::NodeId,
        slot: crate::MacroIteratorSlot,
    },
}

/// A syntax occurrence and the exact flat parser product that issued it. Equal
/// source bytes or equal numeric node IDs do not identify a parser product.
#[derive(Clone, Copy)]
pub struct AuthoredSyntaxOccurrence<'a> {
    parsed: &'a jai_parse::OwnedParsed,
    syntax: AuthoredSyntax,
}

impl<'a> AuthoredSyntaxOccurrence<'a> {
    pub fn parsed(self) -> &'a jai_parse::OwnedParsed {
        self.parsed
    }

    pub fn syntax(self) -> AuthoredSyntax {
        self.syntax
    }
}

impl std::fmt::Debug for AuthoredSyntaxOccurrence<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthoredSyntaxOccurrence")
            .field("syntax", &self.syntax)
            .finish_non_exhaustive()
    }
}

impl PartialEq for AuthoredSyntaxOccurrence<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.syntax == other.syntax && std::ptr::eq(self.parsed, other.parsed)
    }
}

impl Eq for AuthoredSyntaxOccurrence<'_> {}

/// The owning tree's local flat parser provenance. Clones share a single
/// retained parser product. Serialized and synthetic trees start empty.
#[derive(Clone, Default)]
pub struct FlatOccurrences(Option<Arc<FlatOccurrenceData>>);

#[derive(Clone)]
struct FlatOccurrenceData {
    parsed: Arc<jai_parse::OwnedParsed>,
    backing: CodeSourceText,
    ids: Vec<Option<AuthoredSyntax>>,
}

const _: () = assert!(size_of::<Option<AuthoredSyntax>>() <= 8);

impl FlatOccurrences {
    pub(crate) fn new(
        parsed: &Arc<jai_parse::OwnedParsed>,
        backing: &CodeSourceText,
        ids: Vec<Option<AuthoredSyntax>>,
    ) -> Self {
        if ids.is_empty() {
            return Self::default();
        }
        Self(Some(Arc::new(FlatOccurrenceData {
            parsed: Arc::clone(parsed),
            backing: backing.clone(),
            ids,
        })))
    }

    pub(crate) fn occurrence(
        &self,
        backing: &CodeSourceText,
        node: CodeNodeId,
    ) -> Option<AuthoredSyntaxOccurrence<'_>> {
        let data = self.0.as_deref()?;
        if !Arc::ptr_eq(&data.backing.0, &backing.0) {
            return None;
        }
        Some(AuthoredSyntaxOccurrence {
            parsed: &data.parsed,
            syntax: *data.ids.get(node.0 as usize)?.as_ref()?,
        })
    }

    pub(crate) fn clear(&mut self, node: CodeNodeId) {
        if let Some(data) = &mut self.0
            && data.ids.get(node.0 as usize).is_some_and(Option::is_some)
        {
            Arc::make_mut(data).ids[node.0 as usize] = None;
        }
    }

    pub(crate) fn remap(&self, remap: &std::collections::BTreeMap<CodeNodeId, CodeNodeId>) -> Self {
        let Some(data) = self.0.as_deref() else {
            return Self::default();
        };
        let mut ids = Vec::new();
        for (old, new) in remap {
            if let Some(&Some(id)) = data.ids.get(old.0 as usize) {
                let slot = new.0 as usize;
                if ids.len() <= slot {
                    ids.resize(slot + 1, None);
                }
                ids[slot] = Some(id);
            }
        }
        Self::new(&data.parsed, &data.backing, ids)
    }
}

impl std::fmt::Debug for FlatOccurrences {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlatOccurrences")
            .field("slots", &self.0.as_ref().map_or(0, |data| data.ids.len()))
            .finish()
    }
}

impl PartialEq for FlatOccurrences {
    fn eq(&self, other: &Self) -> bool {
        match (self.0.as_deref(), other.0.as_deref()) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                Arc::ptr_eq(&left.parsed, &right.parsed) && left.ids == right.ids
            },
            _ => false,
        }
    }
}

impl Eq for FlatOccurrences {}

/// The source relationship of one syntax identity. Fresh records are explicitly
/// unbound until insertion admission gives them a destination relationship.
#[derive(Clone, Debug)]
pub enum CodeSyntaxSource {
    /// Parser-issued syntax in the containing tree's source backing.
    Authored {
        location: CodeSource,
        context: crate::CodeSyntaxContextId,
    },
    /// Exact immutable source retained when syntax crosses graph boundaries.
    Preserved(CodeNodeSource),
    /// Diagnostic/source backing received without a process-local issuing pin.
    /// This carries no captured lexical or semantic authority.
    Transferred {
        tree: Arc<CodeTree>,
        node: CodeNodeId,
    },
    /// Coordinates in the containing transferred buffer. The source owner
    /// must re-admit this syntax before it has a lexical relationship.
    TransferredLocal(CodeSource),
    /// Detached presentation received from a transfer, without lexical authority.
    TransferredPresentation(Arc<TransferredPresentation>),
    Unbound,
}

/// Immutable Code source text. Clones share both the bytes and their lazily
/// derived line index; replacing text creates a different backing.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CodeSourceText(Arc<SourceText>);

#[derive(Default, Serialize, Deserialize)]
#[serde(transparent)]
struct SourceText {
    bytes: Arc<[u8]>,
    #[serde(skip)]
    lines: OnceLock<jai_base::LineIndex>,
}

impl std::fmt::Debug for SourceText {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.bytes, formatter)
    }
}

impl PartialEq for SourceText {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for SourceText {}

impl From<Vec<u8>> for CodeSourceText {
    fn from(bytes: Vec<u8>) -> Self {
        Self::from(Arc::<[u8]>::from(bytes))
    }
}

impl From<Arc<[u8]>> for CodeSourceText {
    fn from(bytes: Arc<[u8]>) -> Self {
        Self(Arc::new(SourceText {
            bytes,
            lines: OnceLock::new(),
        }))
    }
}

impl std::ops::Deref for CodeSourceText {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl CodeSourceText {
    pub fn as_slice(&self) -> &[u8] {
        &self.0.bytes
    }

    pub(crate) fn lines(&self) -> &jai_base::LineIndex {
        self.0.lines.get_or_init(|| jai_base::LineIndex::new(self))
    }
}

/// Immutable source bytes shared by transferred presentation occurrences.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresentationBuffer {
    /// The complete original source, indexed by the retained source ranges.
    pub bytes: CodeSourceText,
    /// Original filename, if one was supplied.
    pub source_name: Option<Vec<u8>>,
}

/// Original graph source association retained without encoding its authority.
#[derive(Clone, Debug)]
pub enum GraphPresentationBacking {
    /// The producer's exact published graph.
    Issued(PublishedCodeTree),
    /// Inert bytes decoded from a shared transfer table.
    Transferred(Arc<PresentationBuffer>),
}

impl PartialEq for GraphPresentationBacking {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Issued(left), Self::Issued(right)) => left.same_revision(right),
            (Self::Transferred(left), Self::Transferred(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}
impl Eq for GraphPresentationBacking {}

impl GraphPresentationBacking {
    /// Published source, if this is a live producer association.
    pub fn issued(&self) -> Option<&CodeTree> {
        match self {
            Self::Issued(pin) => Some(pin.tree()),
            Self::Transferred(_) => None,
        }
    }
    /// Inert source buffer, if this association came from transfer.
    pub fn transferred(&self) -> Option<&Arc<PresentationBuffer>> {
        match self {
            Self::Transferred(buffer) => Some(buffer),
            Self::Issued(_) => None,
        }
    }

    /// Resolve an already-associated backing only while its content and name
    /// still agree with the editable graph's local source.
    pub(crate) fn matching_identity(
        &self,
        bytes: &[u8],
        name: Option<&[u8]>,
    ) -> Option<PresentationBackingKey> {
        let mut current = self;
        let mut visited = jai_base::HashSet::default();
        loop {
            match current {
                Self::Transferred(buffer) => {
                    return (buffer.bytes.as_slice() == bytes
                        && buffer.source_name.as_deref() == name)
                        .then_some(PresentationBackingKey::Buffer(Arc::as_ptr(buffer)));
                },
                Self::Issued(pin) => {
                    let tree = pin.tree();
                    if tree.source.as_slice() != bytes || tree.source_name.as_deref() != name {
                        return None;
                    }
                    if !visited.insert(tree as *const CodeTree as usize) {
                        return None;
                    }
                    match &tree.presentation_buffer {
                        Some(next @ Self::Issued(next_pin))
                            if next_pin.tree().source.as_slice() == bytes
                                && next_pin.tree().source_name.as_deref() == name =>
                        {
                            current = next;
                        },
                        Some(next @ Self::Transferred(buffer))
                            if buffer.bytes.as_slice() == bytes
                                && buffer.source_name.as_deref() == name =>
                        {
                            current = next;
                        },
                        _ => return Some(PresentationBackingKey::Tree(tree)),
                    }
                },
            }
        }
    }
}

/// Exact live backing identity, used only for equality within one operation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PresentationBackingKey {
    Tree(*const CodeTree),
    Buffer(*const PresentationBuffer),
}

/// Inert original source and occurrence slots for a transferred node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferredPresentation {
    pub(crate) buffer: Arc<PresentationBuffer>,
    pub(crate) location: CodeSource,
    pub(crate) kind: crate::CodeNodeKind,
    pub(crate) slots: OriginalPresentationSlots,
}

/// Original slots can be unavailable when an owned child has no source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OriginalPresentationSlots {
    /// Exact original child slots, in source order.
    Available(Vec<CodePresentationSlot>),
    /// The original occurrence had a child without presentation backing.
    Missing(CodeNodeId),
}

/// A source occurrence in a graph-scoped inert presentation transfer.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PresentationSourceRef {
    /// No source relationship was issued.
    Unbound,
    /// Coordinates in the containing graph's source.
    Local(CodeSource),
    /// An entry in the accompanying presentation table.
    Backed(usize),
}

/// Shared presentation backing and original node slots for a transferred graph.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PresentationTransfer {
    buffers: Vec<PresentationBuffer>,
    origins: Vec<PresentationOrigin>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PresentationOrigin {
    buffer: usize,
    location: CodeSource,
    kind: crate::CodeNodeKind,
    slots: OriginalPresentationSlots,
}

/// Builds one table across every graph in a transfer, in encounter order.
#[derive(Default)]
pub struct PresentationTransferBuilder<'a> {
    transfer: PresentationTransfer,
    buffers: jai_base::HashMap<usize, usize>,
    origins: jai_base::HashMap<(usize, u32), usize>,
    // Keep identity keys alive for the whole projection; allocator reuse must
    // not turn a later, distinct source into an earlier table entry.
    retained: Vec<CodeSyntaxSource>,
    local_trees: Vec<&'a CodeTree>,
    retained_buffers: Vec<Arc<PresentationBuffer>>,
}

impl<'a> PresentationTransferBuilder<'a> {
    /// Register a graph's own source. An issued tree establishes the
    /// correspondence; changed source bytes or filename select a new buffer.
    pub fn graph_buffer(
        &mut self,
        bytes: &[u8],
        source_name: Option<&[u8]>,
        issued_tree: Option<&'a CodeTree>,
        transferred: Option<&Arc<PresentationBuffer>>,
    ) -> Result<usize, String> {
        if let Some(buffer) = transferred
            && buffer.bytes.as_slice() == bytes
            && buffer.source_name.as_deref() == source_name
        {
            let identity = Arc::as_ptr(buffer) as usize;
            if let Some(index) = self.buffers.get(&identity) {
                return Ok(*index);
            }
            let index = self.transfer.buffers.len();
            self.transfer.buffers.push(buffer.as_ref().clone());
            self.buffers.insert(identity, index);
            self.retained_buffers.push(Arc::clone(buffer));
            return Ok(index);
        }
        let mut current = issued_tree;
        let mut visited = jai_base::HashSet::default();
        while let Some(tree) = current.filter(|tree| {
            tree.source.as_slice() == bytes && tree.source_name.as_deref() == source_name
        }) {
            let identity = tree as *const CodeTree as usize;
            if !visited.insert(identity) {
                return Err("cyclic graph presentation source".into());
            }
            if let Some(index) = self.buffers.get(&identity) {
                let index = *index;
                for alias in visited {
                    self.buffers.insert(alias, index);
                }
                return Ok(index);
            }
            match &tree.presentation_buffer {
                Some(GraphPresentationBacking::Issued(pin)) => {
                    current = Some(pin.tree());
                    if current.is_some_and(|next| {
                        next.source.as_slice() == bytes
                            && next.source_name.as_deref() == source_name
                    }) {
                        continue;
                    }
                },
                Some(GraphPresentationBacking::Transferred(buffer))
                    if buffer.bytes.as_slice() == bytes
                        && buffer.source_name.as_deref() == source_name =>
                {
                    let index = self.graph_buffer(bytes, source_name, None, Some(buffer))?;
                    for alias in visited {
                        self.buffers.insert(alias, index);
                    }
                    self.local_trees.push(tree);
                    return Ok(index);
                },
                _ => {},
            }
            let index = self.transfer.buffers.len();
            self.transfer.buffers.push(PresentationBuffer {
                bytes: tree.source.clone(),
                source_name: source_name.map(<[u8]>::to_vec),
            });
            for alias in visited {
                self.buffers.insert(alias, index);
            }
            self.local_trees.push(tree);
            return Ok(index);
        }
        let index = self.transfer.buffers.len();
        self.transfer.buffers.push(PresentationBuffer {
            bytes: bytes.to_vec().into(),
            source_name: source_name.map(<[u8]>::to_vec),
        });
        Ok(index)
    }
    /// Project a source without serializing its retained tree or lexical authority.
    pub fn project(&mut self, source: &CodeSyntaxSource) -> Result<PresentationSourceRef, String> {
        self.retained.push(source.clone());
        enum Buffer<'a> {
            Tree(&'a CodeTree),
            Transferred(&'a PresentationBuffer),
        }
        fn backing(tree: &CodeTree) -> Result<(usize, Buffer<'_>), String> {
            let mut current = tree;
            let mut visited = jai_base::HashSet::default();
            loop {
                let identity = current as *const CodeTree as usize;
                if !visited.insert(identity) {
                    return Err("cyclic graph presentation source".into());
                }
                match &current.presentation_buffer {
                    Some(GraphPresentationBacking::Issued(pin))
                        if pin.tree().source == current.source
                            && pin.tree().source_name == current.source_name =>
                    {
                        current = pin.tree();
                    },
                    Some(GraphPresentationBacking::Transferred(buffer))
                        if buffer.bytes == current.source
                            && buffer.source_name == current.source_name =>
                    {
                        return Ok((Arc::as_ptr(buffer) as usize, Buffer::Transferred(buffer)));
                    },
                    _ => return Ok((identity, Buffer::Tree(current))),
                }
            }
        }
        let mut source = source;
        let mut visited = jai_base::HashSet::default();
        let (identity, buffer_identity, buffer, location, kind, slots) = loop {
            match source {
                CodeSyntaxSource::Unbound if visited.is_empty() => {
                    return Ok(PresentationSourceRef::Unbound);
                },
                CodeSyntaxSource::Unbound => {
                    return Err("preserved presentation source is unbound".into());
                },
                CodeSyntaxSource::Authored { location, .. }
                | CodeSyntaxSource::TransferredLocal(location) => {
                    return Ok(PresentationSourceRef::Local(location.clone()));
                },
                CodeSyntaxSource::TransferredPresentation(origin) => {
                    let identity = (Arc::as_ptr(origin) as usize, 0);
                    if let Some(index) = self.origins.get(&identity) {
                        let index = *index;
                        for visited in visited {
                            self.origins.insert(visited, index);
                        }
                        return Ok(PresentationSourceRef::Backed(index));
                    }
                    break (
                        identity,
                        Arc::as_ptr(&origin.buffer) as usize,
                        Buffer::Transferred(&origin.buffer),
                        origin.location.clone(),
                        origin.kind.clone(),
                        origin.slots.clone(),
                    );
                },
                CodeSyntaxSource::Preserved(origin) => {
                    let tree = origin.pin.tree();
                    let key = (tree as *const CodeTree as usize, origin.node.0);
                    if !visited.insert(key) {
                        return Err("cyclic presentation source".into());
                    }
                    if let Some(index) = self.origins.get(&key) {
                        let index = *index;
                        for visited in visited {
                            self.origins.insert(visited, index);
                        }
                        return Ok(PresentationSourceRef::Backed(index));
                    }
                    let node = tree.node(origin.node).map_err(|error| error.to_string())?;
                    match &node.source {
                        CodeSyntaxSource::Authored { location, .. }
                        | CodeSyntaxSource::TransferredLocal(location) => {
                            let (buffer_identity, buffer) = if self.buffers.contains_key(&key.0) {
                                (key.0, Buffer::Tree(tree))
                            } else {
                                backing(tree)?
                            };
                            break (
                                key,
                                buffer_identity,
                                buffer,
                                location.clone(),
                                node.kind.clone(),
                                original_slots(tree, origin.node)?,
                            );
                        },
                        next => source = next,
                    }
                },
                CodeSyntaxSource::Transferred { tree, node } => {
                    let key = (Arc::as_ptr(tree) as usize, node.0);
                    if !visited.insert(key) {
                        return Err("cyclic presentation source".into());
                    }
                    if let Some(index) = self.origins.get(&key) {
                        let index = *index;
                        for visited in visited {
                            self.origins.insert(visited, index);
                        }
                        return Ok(PresentationSourceRef::Backed(index));
                    }
                    let value = tree.node(*node).map_err(|error| error.to_string())?;
                    match &value.source {
                        CodeSyntaxSource::Authored { location, .. }
                        | CodeSyntaxSource::TransferredLocal(location) => {
                            let (buffer_identity, buffer) = if self.buffers.contains_key(&key.0) {
                                (key.0, Buffer::Tree(tree))
                            } else {
                                backing(tree)?
                            };
                            break (
                                key,
                                buffer_identity,
                                buffer,
                                location.clone(),
                                value.kind.clone(),
                                original_slots(tree, *node)?,
                            );
                        },
                        next => source = next,
                    }
                },
            }
        };
        if let Some(index) = self.origins.get(&identity) {
            let index = *index;
            for visited in visited {
                self.origins.insert(visited, index);
            }
            return Ok(PresentationSourceRef::Backed(index));
        }
        let bytes = match &buffer {
            Buffer::Tree(tree) => &tree.source,
            Buffer::Transferred(buffer) => &buffer.bytes,
        };
        validate_presentation(bytes, &location, &kind, &slots)?;
        let buffer_index = if let Some(index) = self.buffers.get(&buffer_identity) {
            *index
        } else {
            let index = self.transfer.buffers.len();
            self.transfer.buffers.push(match buffer {
                Buffer::Tree(tree) => PresentationBuffer {
                    bytes: tree.source.clone(),
                    source_name: tree.source_name.clone(),
                },
                Buffer::Transferred(buffer) => buffer.clone(),
            });
            self.buffers.insert(buffer_identity, index);
            index
        };
        let index = self.transfer.origins.len();
        self.transfer.origins.push(PresentationOrigin {
            buffer: buffer_index,
            location,
            kind,
            slots,
        });
        self.buffers.insert(identity.0, buffer_index);
        self.origins.insert(identity, index);
        for visited in visited {
            self.origins.insert(visited, index);
        }
        Ok(PresentationSourceRef::Backed(index))
    }

    /// Finish the transfer-scoped table.
    pub fn finish(self) -> PresentationTransfer {
        self.transfer
    }
}

impl PresentationTransfer {
    /// Resolve entries into inert shared buffers after checking their ranges.
    pub fn resolve(self) -> Result<PresentationTransferReader, String> {
        let buffers = self.buffers.into_iter().map(Arc::new).collect::<Vec<_>>();
        let mut origins = Vec::with_capacity(self.origins.len());
        for origin in self.origins {
            let buffer = buffers
                .get(origin.buffer)
                .ok_or("invalid presentation buffer")?;
            validate_presentation(&buffer.bytes, &origin.location, &origin.kind, &origin.slots)?;
            origins.push(Arc::new(TransferredPresentation {
                buffer: Arc::clone(buffer),
                location: origin.location,
                kind: origin.kind,
                slots: origin.slots,
            }));
        }
        Ok(PresentationTransferReader { buffers, origins })
    }
}

fn validate_presentation(
    bytes: &[u8],
    location: &CodeSource,
    kind: &crate::CodeNodeKind,
    slots: &OriginalPresentationSlots,
) -> Result<(), String> {
    let range = location.range;
    if range.start > range.end || range.end as usize > bytes.len() {
        return Err("invalid presentation source range".into());
    }
    let OriginalPresentationSlots::Available(slots) = slots else {
        return Ok(());
    };
    let mut roles = std::collections::BTreeSet::new();
    if slots.iter().any(|slot| {
        !slot.role.valid_for(kind)
            || !roles.insert(slot.role)
            || slot.range.start > slot.range.end
            || slot.range.start < range.start
            || slot.range.end > range.end
    }) {
        return Err("invalid presentation slots".into());
    }
    Ok(())
}

fn original_slots(tree: &CodeTree, node: CodeNodeId) -> Result<OriginalPresentationSlots, String> {
    match tree.presentation_slots(node) {
        Ok(slots) => Ok(OriginalPresentationSlots::Available(slots)),
        Err(CodeTreeError::MissingPresentationSource(node)) => {
            Ok(OriginalPresentationSlots::Missing(node))
        },
        Err(error) => Err(error.to_string()),
    }
}

/// Resolves source references without issuing lexical or semantic authority.
pub struct PresentationTransferReader {
    buffers: Vec<Arc<PresentationBuffer>>,
    origins: Vec<Arc<TransferredPresentation>>,
}

impl PresentationTransferReader {
    /// Retain an inert graph buffer association across subsequent transfers.
    pub fn shared_buffer(&self, index: usize) -> Result<Arc<PresentationBuffer>, String> {
        self.buffers
            .get(index)
            .cloned()
            .ok_or_else(|| "invalid graph source buffer".into())
    }
    /// Return the bytes and filename of one validated graph-local buffer.
    pub fn graph_buffer(&self, index: usize) -> Result<(&[u8], Option<&[u8]>), String> {
        let buffer = self
            .buffers
            .get(index)
            .ok_or("invalid graph source buffer")?;
        Ok((&buffer.bytes, buffer.source_name.as_deref()))
    }
    /// Restore one source from this transfer's validated table.
    pub fn source(&self, source: PresentationSourceRef) -> Result<CodeSyntaxSource, String> {
        Ok(match source {
            PresentationSourceRef::Unbound => CodeSyntaxSource::Unbound,
            PresentationSourceRef::Local(location) => CodeSyntaxSource::TransferredLocal(location),
            PresentationSourceRef::Backed(index) => {
                CodeSyntaxSource::TransferredPresentation(Arc::clone(
                    self.origins
                        .get(index)
                        .ok_or("invalid presentation origin")?,
                ))
            },
        })
    }
}

/// A standalone tree and its source backing share one inert transfer table.
#[derive(Serialize, Deserialize)]
struct CodeTreeWire {
    root: CodeNodeId,
    nodes: Vec<crate::CodeNode>,
    graph_buffer: usize,
    capture_scope: Option<crate::ScopeRef>,
    capture_origin: Option<crate::CodeCaptureOrigin>,
    classification: crate::CodeClassification,
    root_type: Option<crate::TypeFingerprint>,
    schema_version: crate::CodeSchemaVersion,
    version: crate::CodeTreeVersion,
    sources: Vec<PresentationSourceRef>,
    presentation: PresentationTransfer,
}

impl Serialize for CodeTree {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut builder = PresentationTransferBuilder::default();
        let graph_buffer = builder
            .graph_buffer(
                &self.source,
                self.source_name.as_deref(),
                self.presentation_buffer
                    .as_ref()
                    .and_then(GraphPresentationBacking::issued)
                    .or(Some(self)),
                self.presentation_buffer
                    .as_ref()
                    .and_then(GraphPresentationBacking::transferred),
            )
            .map_err(serde::ser::Error::custom)?;
        let mut nodes = self.nodes.clone();
        let sources = nodes
            .iter_mut()
            .map(|node| {
                let source = builder
                    .project(&node.source)
                    .map_err(serde::ser::Error::custom)?;
                node.source = CodeSyntaxSource::Unbound;
                Ok(source)
            })
            .collect::<Result<Vec<_>, S::Error>>()?;
        CodeTreeWire {
            root: self.root,
            nodes,
            graph_buffer,
            capture_scope: self.capture_scope,
            capture_origin: self.capture_origin,
            classification: self.classification,
            root_type: self.root_type,
            schema_version: self.schema_version,
            version: self.version,
            sources,
            presentation: builder.finish(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CodeTree {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = CodeTreeWire::deserialize(deserializer)?;
        if wire.nodes.len() != wire.sources.len() {
            return Err(serde::de::Error::custom(
                "presentation source count differs from nodes",
            ));
        }
        let reader = wire
            .presentation
            .resolve()
            .map_err(serde::de::Error::custom)?;
        let buffer = reader
            .shared_buffer(wire.graph_buffer)
            .map_err(serde::de::Error::custom)?;
        let mut nodes = wire.nodes;
        for (node, source) in nodes.iter_mut().zip(wire.sources) {
            if !matches!(node.source, CodeSyntaxSource::Unbound) {
                return Err(serde::de::Error::custom(
                    "node carries a duplicate presentation source",
                ));
            }
            node.source = reader.source(source).map_err(serde::de::Error::custom)?;
        }
        Ok(CodeTree {
            root: wire.root,
            nodes,
            source: buffer.bytes.clone(),
            source_name: buffer.source_name.clone(),
            presentation_buffer: Some(GraphPresentationBacking::Transferred(buffer)),
            capture_scope: wire.capture_scope,
            capture_origin: wire.capture_origin,
            descriptor_capture: None,
            capture_bindings: Default::default(),
            semantic_expression_ids: Default::default(),
            semantic_hir_owner: None,
            expression_node_ids: Vec::new(),
            flat_occurrences: Default::default(),
            classification: wire.classification,
            root_type: wire.root_type,
            schema_version: wire.schema_version,
            version: wire.version,
        })
    }
}

/// An issued node's immutable source custody. Only a published tree can create
/// this relationship; public node metadata cannot replace either member.
#[derive(Clone, Debug)]
pub struct CodeNodeSource {
    pin: PublishedCodeTree,
    node: CodeNodeId,
}

impl PartialEq for CodeNodeSource {
    fn eq(&self, other: &Self) -> bool {
        self.node == other.node && self.pin.same_revision(&other.pin)
    }
}

impl Eq for CodeNodeSource {}

impl CodeNodeSource {
    /// Whether this donor already supplies the lookup context of a recaptured node.
    pub fn supplies_scope_of(&self, node: &crate::CodeNode) -> bool {
        if let Some(scope) = &node.lookup_scope {
            return self == scope.as_ref();
        }
        node.source.retained_source().is_some_and(|(pin, _)| {
            pin.same_revision(&self.pin)
                && node.source.syntax_context()
                    == self.pin.nodes[self.node.0 as usize].source.syntax_context()
        })
    }
}

/// Presentation of the outgoing occurrences of one node. Source slots describe
/// the parent's backing, not the diagnostic ranges of the current children.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodePresentation {
    #[default]
    Parsed,
    SourceSlots(Vec<CodePresentationSlot>),
    Synthesized,
    /// A single editable name or scalar inside parentheses. The node's source
    /// owns the grouping and trivia; only this token carries the payload.
    GroupedToken(jai_base::TextRange),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodePresentationSlot {
    pub role: CodeChildRole,
    pub range: jai_base::TextRange,
}

impl PublishedCodeTree {
    /// Resolve lookup independently of the syntax's diagnostic and parser origin.
    pub fn lookup_pin(
        &self,
        node: CodeNodeId,
    ) -> Result<Option<(Self, CodeNodeId)>, CodeTreeError> {
        if let Some(scope) = &self.node(node)?.lookup_scope {
            return Ok(Some((scope.pin.clone(), scope.node)));
        }
        self.lexical_pin(node)
    }

    /// Copy the effective scope, flattening repeated recaptures to the exact
    /// issuer rather than retaining a chain of intermediate syntax graphs.
    pub fn lookup_scope(&self) -> Result<Option<Arc<CodeNodeSource>>, CodeTreeError> {
        Ok(self
            .lookup_pin(self.root)?
            .map(|(pin, node)| Arc::new(CodeNodeSource { pin, node })))
    }

    /// Copy an interior graph while retaining the issuing source of each node.
    ///
    /// # Errors
    /// Returns an error if the selected node or one of its owned edges is invalid.
    pub fn extract_subgraph(&self, root: CodeNodeId) -> Result<CodeTree, CodeTreeError> {
        self.tree().extract_subgraph_with_source(root, Some(self))
    }

    /// Copy the tree while retaining each node's exact published source.
    ///
    /// # Errors
    /// Returns an error if a node cannot be selected from the published tree.
    pub fn copy_with_sources(&self) -> Result<CodeTree, CodeTreeError> {
        let mut tree = self.tree().clone();
        tree.flat_occurrences = Default::default();
        tree.presentation_buffer = Some(GraphPresentationBacking::Issued(self.clone()));
        for node in &mut tree.nodes {
            node.source = self.syntax_source(node.id)?;
        }
        Ok(tree)
    }

    /// Preserve the actual source of `node`, flattening earlier preservation
    /// edges so successive recaptures do not retain a history chain.
    pub fn syntax_source(&self, node: CodeNodeId) -> Result<CodeSyntaxSource, CodeTreeError> {
        Ok(match &self.node(node)?.source {
            CodeSyntaxSource::Authored { .. } => CodeSyntaxSource::Preserved(CodeNodeSource {
                pin: self.clone(),
                node,
            }),
            CodeSyntaxSource::TransferredLocal(_) => CodeSyntaxSource::Transferred {
                tree: self.shared_tree(),
                node,
            },
            source => source.clone(),
        })
    }
}

impl CodeSyntaxSource {
    /// The exact issuing source pin, when this node retains lexical custody.
    pub fn retained_source(&self) -> Option<(&PublishedCodeTree, CodeNodeId)> {
        match self {
            Self::Preserved(source) => Some((&source.pin, source.node)),
            _ => None,
        }
    }

    pub(crate) fn parser_location(&self) -> &CodeSource {
        match self {
            Self::Authored { location, .. } => location,
            _ => panic!("a parser projection owns authored source"),
        }
    }

    pub(crate) fn parser_location_mut(&mut self) -> &mut CodeSource {
        self.authored_mut()
            .expect("a parser projection owns authored source")
    }

    /// Mutable parser projection before publication. Preserved and unbound
    /// syntax cannot acquire source ownership by assigning diagnostic fields.
    pub fn authored_mut(&mut self) -> Option<&mut CodeSource> {
        match self {
            Self::Authored { location, .. } => Some(location),
            _ => None,
        }
    }

    /// Update the qualified context while constructing an authored projection.
    /// A preserved node's context belongs to its immutable original source.
    pub fn authored_context_mut(&mut self) -> Option<&mut crate::CodeSyntaxContextId> {
        match self {
            Self::Authored { context, .. } => Some(context),
            _ => None,
        }
    }

    /// Diagnostic provenance only; callers must not use this as lookup authority.
    pub fn location(&self) -> Option<&CodeSource> {
        let mut current = self;
        let mut visited = jai_base::HashSet::default();
        loop {
            match current {
                Self::Authored { location, .. } | Self::TransferredLocal(location) => {
                    return Some(location);
                },
                Self::Preserved(source) => {
                    let tree = source.pin.tree();
                    if !visited.insert((tree as *const CodeTree as usize, source.node.0)) {
                        return None;
                    }
                    current = &tree.nodes.get(source.node.0 as usize)?.source;
                },
                Self::Transferred { tree, node } => {
                    if !visited.insert((Arc::as_ptr(tree) as usize, node.0)) {
                        return None;
                    }
                    current = &tree.nodes.get(node.0 as usize)?.source;
                },
                Self::TransferredPresentation(source) => return Some(&source.location),
                Self::Unbound => return None,
            }
        }
    }

    /// Resolve the backing of an occurrence, including detached transfers.
    pub(crate) fn resolved_presentation<'a>(
        &'a self,
        local: &'a CodeTree,
        node: CodeNodeId,
    ) -> Option<ResolvedPresentation<'a>> {
        let mut current = self;
        let mut tree = local;
        let mut node = node;
        let mut visited = jai_base::HashSet::default();
        loop {
            match current {
                Self::Authored { .. } | Self::TransferredLocal(_) => {
                    return Some(ResolvedPresentation::Tree(tree, node));
                },
                Self::Preserved(source) => {
                    tree = source.pin.tree();
                    node = source.node;
                    if !visited.insert((tree as *const CodeTree as usize, node.0)) {
                        return None;
                    }
                    current = &tree.nodes.get(node.0 as usize)?.source;
                },
                Self::Transferred {
                    tree: target,
                    node: target_node,
                } => {
                    tree = target;
                    node = *target_node;
                    if !visited.insert((tree as *const CodeTree as usize, node.0)) {
                        return None;
                    }
                    current = &tree.nodes.get(node.0 as usize)?.source;
                },
                Self::TransferredPresentation(source) => {
                    return Some(ResolvedPresentation::Transferred(source));
                },
                Self::Unbound => return None,
            }
        }
    }

    /// The preserved lexical/capture relationship. Unbound and transferred
    /// syntax must be admitted at its eventual insertion destination.
    pub fn lexical<'a>(
        &'a self,
        local: &'a CodeTree,
        node: CodeNodeId,
    ) -> Option<(&'a CodeTree, CodeNodeId)> {
        match self {
            Self::Authored { .. } => Some((local, node)),
            Self::Preserved(source) => source.pin.nodes[source.node.0 as usize]
                .source
                .lexical(source.pin.tree(), source.node),
            Self::Transferred { .. }
            | Self::TransferredLocal(_)
            | Self::TransferredPresentation(_)
            | Self::Unbound => None,
        }
    }
}

pub(crate) enum ResolvedPresentation<'a> {
    Tree(&'a CodeTree, CodeNodeId),
    Transferred(&'a TransferredPresentation),
}

impl PartialEq for CodeSyntaxSource {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Authored {
                    location: left,
                    context: left_context,
                },
                Self::Authored {
                    location: right,
                    context: right_context,
                },
            ) => left == right && left_context == right_context,
            (Self::Preserved(left), Self::Preserved(right)) => left == right,
            (
                Self::Transferred {
                    tree: left,
                    node: left_node,
                },
                Self::Transferred {
                    tree: right,
                    node: right_node,
                },
            ) => left_node == right_node && left == right,
            (Self::Unbound, Self::Unbound) => true,
            (Self::TransferredLocal(left), Self::TransferredLocal(right)) => left == right,
            (Self::TransferredPresentation(left), Self::TransferredPresentation(right)) => {
                left == right
            },
            _ => false,
        }
    }
}

impl Eq for CodeSyntaxSource {}

/// Wire syntax retains source backing, never an issuer capability or allocator.
#[derive(Serialize, Deserialize)]
enum SourceWire {
    Authored {
        location: CodeSource,
    },
    Unbound,
    Backed {
        source: PresentationSourceRef,
        presentation: PresentationTransfer,
    },
}

impl Serialize for CodeSyntaxSource {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Authored { location, .. } | Self::TransferredLocal(location) => {
                SourceWire::Authored {
                    location: location.clone(),
                }
                .serialize(serializer)
            },
            Self::Preserved(_) | Self::Transferred { .. } | Self::TransferredPresentation(_) => {
                let mut builder = PresentationTransferBuilder::default();
                let source = builder.project(self).map_err(serde::ser::Error::custom)?;
                SourceWire::Backed {
                    source,
                    presentation: builder.finish(),
                }
                .serialize(serializer)
            },
            Self::Unbound => SourceWire::Unbound.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for CodeSyntaxSource {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match SourceWire::deserialize(deserializer)? {
            SourceWire::Authored { location } => Self::TransferredLocal(location),
            SourceWire::Unbound => Self::Unbound,
            SourceWire::Backed {
                source,
                presentation,
            } => presentation
                .resolve()
                .and_then(|reader| reader.source(source))
                .map_err(serde::de::Error::custom)?,
        })
    }
}

impl CodeSyntaxSource {
    /// Syntax-context IDs are interpreted only with their actual captured
    /// source. Fresh and transferred syntax has no captured context.
    pub fn syntax_context(&self) -> Option<crate::CodeSyntaxContextId> {
        match self {
            Self::Authored { context, .. } => Some(*context),
            Self::Preserved(source) => source.pin.nodes[source.node.0 as usize]
                .source
                .syntax_context(),
            Self::Transferred { .. }
            | Self::TransferredLocal(_)
            | Self::TransferredPresentation(_)
            | Self::Unbound => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capture(id: u32, bytes: &[u8], name: &[u8]) -> CodeTree {
        let parsed = Arc::new(jai_parse::parse_full_owned(
            jai_base::FileId(id),
            bytes.into(),
        ));
        crate::project_source_code(jai_base::UnitId(id), &parsed, name)
            .unwrap()
            .expect("authored source")
    }

    #[test]
    fn shared_sources_are_transferred_once_without_lexical_authority() {
        let input = "message :: \"é\"; // retained\n".as_bytes();
        let tree = capture(912, input, b"/project/source.jai");
        let pin = crate::CodeTreeStore::new().publish(tree).unwrap();
        let mut builder = PresentationTransferBuilder::default();
        let sources = pin
            .nodes
            .iter()
            .map(|node| {
                builder
                    .project(&pin.syntax_source(node.id).unwrap())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let repeated = builder
            .project(&pin.syntax_source(pin.root).unwrap())
            .unwrap();
        for node in &pin.nodes {
            builder
                .project(&pin.syntax_source(node.id).unwrap())
                .unwrap();
        }
        let second_tree = capture(912, input, b"/project/source.jai");
        let other = crate::CodeTreeStore::new().publish(second_tree).unwrap();
        builder
            .project(&other.syntax_source(other.root).unwrap())
            .unwrap();
        let transfer = builder.finish();
        assert_eq!(
            transfer.buffers.len(),
            2,
            "equal independent buffers stay distinct"
        );
        assert_eq!(transfer.origins.len(), pin.nodes.len() + 1);
        assert_eq!(transfer.buffers[0].bytes.as_slice(), input);
        let reader = transfer.resolve().unwrap();
        for node in &pin.nodes {
            let detached = reader.source(sources[node.id.0 as usize].clone()).unwrap();
            assert_eq!(detached.location(), node.source.location());
            assert!(detached.retained_source().is_none());
            assert!(detached.syntax_context().is_none());
        }
        let first = reader.source(sources[pin.root.0 as usize].clone()).unwrap();
        let second = reader.source(repeated).unwrap();
        let (
            CodeSyntaxSource::TransferredPresentation(first),
            CodeSyntaxSource::TransferredPresentation(second),
        ) = (first, second)
        else {
            panic!("wire sources must be detached presentations");
        };
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            first.buffer.source_name.as_deref(),
            Some(&b"/project/source.jai"[..])
        );
        assert_eq!(
            first.location,
            *pin.nodes[pin.root.0 as usize].source.location().unwrap()
        );
    }

    #[test]
    fn transfer_rejects_invalid_origins_and_slots() {
        let location = CodeSource {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(1)),
            file: jai_base::FileId(1),
            range: jai_base::TextRange::new(0, 2),
            origin: None,
        };
        let invalid = PresentationTransfer {
            buffers: vec![PresentationBuffer {
                bytes: b"a".to_vec().into(),
                source_name: None,
            }],
            origins: vec![PresentationOrigin {
                buffer: 0,
                location,
                kind: crate::CodeNodeKind::BinaryOperator,
                slots: OriginalPresentationSlots::Available(vec![]),
            }],
        };
        assert!(invalid.resolve().is_err());
        let location = CodeSource {
            owner: jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(1)),
            file: jai_base::FileId(1),
            range: jai_base::TextRange::new(0, 1),
            origin: None,
        };
        let slot = CodePresentationSlot {
            role: CodeChildRole::BinaryLeft,
            range: jai_base::TextRange::new(0, 1),
        };
        let duplicate = PresentationTransfer {
            buffers: vec![PresentationBuffer {
                bytes: b"a".to_vec().into(),
                source_name: None,
            }],
            origins: vec![PresentationOrigin {
                buffer: 0,
                location,
                kind: crate::CodeNodeKind::BinaryOperator,
                slots: OriginalPresentationSlots::Available(vec![slot.clone(), slot]),
            }],
        };
        assert!(duplicate.resolve().is_err());
        let reader = PresentationTransfer::default().resolve().unwrap();
        assert!(reader.source(PresentationSourceRef::Backed(0)).is_err());
    }

    #[test]
    fn coordinates_share_only_their_immutable_backing() {
        let first = capture(1, b"answer :: 17", b"/project/same.jai");
        let mut second = capture(1, b"\r\nanswer :: 17", b"/project/same.jai");
        let literal = |tree: &CodeTree| {
            tree.nodes
                .iter()
                .find(|node| node.literal.is_some())
                .unwrap()
                .id
        };
        let first_span = first.source_coordinates(literal(&first)).unwrap().unwrap();
        let id = literal(&second);
        let span = second.source_coordinates(id).unwrap().unwrap();
        assert_eq!((first_span.start.line, span.start.line), (0, 1));
        assert_eq!((span.start.column, span.end.column), (10, 11));
        assert!(std::ptr::eq(
            second.source.lines(),
            second.clone().source.lines()
        ));
        assert!(!std::ptr::eq(first.source.lines(), second.source.lines()));

        let mut location = second.source_location(id).unwrap().clone();
        location.range = jai_base::TextRange::new(second.source.len(), second.source.len());
        second.nodes[id.0 as usize].source = CodeSyntaxSource::TransferredLocal(location);
        let empty = second.source_coordinates(id).unwrap().unwrap();
        assert_eq!(empty.start, empty.end);
        assert_eq!((empty.start.line, empty.start.column), (1, 12));
        second.nodes[id.0 as usize].source = CodeSyntaxSource::Unbound;
        assert!(second.source_coordinates(id).unwrap().is_none());
    }
}
