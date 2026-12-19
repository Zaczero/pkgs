use std::collections::BTreeMap;

use jai_semantic_model::{
    AggregateStore, ConstId, Layout, LayoutError, LayoutId, LayoutStore, PrimitiveType, TargetSpec,
    Type, TypeId, TypeInterner,
};
use num_traits::ToPrimitive;

use crate::{AggregateKey, Value};

mod compiler_data;
pub use compiler_data::{CompilerDataCapture, NativeDataImage, data_image_callables};
mod constants;
mod dependencies;
pub use dependencies::NativeDataDependency;

mod encode;

pub use jai_semantic_model::{
    DataImage, DataImageAllocation, DataImageRelocation, DataImageRelocationTarget, DataImageRoot,
};

/// The source of a native metadata relocation. A reserved Type has no readable
/// record yet. Issued descriptors of one procedure type may be distinct.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RetainedMetadata {
    Pending(jai_semantic_model::TypeInfoSource),
    Issued(
        jai_semantic_model::TypeInfoSource,
        jai_semantic_model::TypeInfoId,
    ),
}

/// A descriptor referenced by CTFE storage but placed by its certified
/// executable. The image-local symbol is not a VM-global name.
#[derive(Clone)]
pub struct CtfeTypeInfoImport {
    pub(crate) owner: jai_semantic_model::MetadataOwnerId,
    pub(crate) id: jai_semantic_model::TypeInfoId,
    pub(crate) source: jai_semantic_model::TypeInfoSource,
    pub(crate) issuer: std::sync::Arc<jai_semantic_model::TypeInfoStoreIdentity>,
}

impl CtfeTypeInfoImport {
    pub fn record(
        &self,
    ) -> (
        jai_semantic_model::MetadataOwnerId,
        jai_semantic_model::TypeInfoId,
    ) {
        (self.owner, self.id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataImageError {
    /// A source initializer failed before its value could be serialized.
    SemanticCause(jai_base::SemanticCause),
    AtSource {
        source: jai_jir::SourceSpan,
        error: Box<DataImageError>,
    },
    ExpiredRetainedStorage {
        root: String,
    },
    /// A final image edge carries an address meaningful only in the compiler process.
    ProcessLocalAddress {
        root: String,
    },
    /// A final image edge names storage but points outside it.
    RetainedPointerOutsideAllocation {
        root: String,
    },
    StaticSymbolicStorage {
        path: String,
        target: String,
    },
    DuplicateRoot(String),
    DuplicateAllocation(String),
    Layout(LayoutError),
    MissingLayout(LayoutId),
    TypeMismatch {
        path: String,
        expected: TypeId,
        actual: TypeId,
    },
    MissingValue {
        path: String,
    },
    InvalidValue {
        path: String,
        message: String,
    },
    UnsupportedValue {
        path: String,
        message: String,
    },
    Overflow {
        path: String,
    },
}

impl DataImageError {
    pub(crate) fn retained(fault: crate::machine::Fault, target: TargetSpec) -> Self {
        let fault = fault.into_detail();
        match fault.kind {
            crate::machine::FaultKind::ExpiredRetainedStorage { root } => {
                DataImageError::ExpiredRetainedStorage { root }
            },
            crate::machine::FaultKind::ProcessLocalAddress { root } => {
                DataImageError::ProcessLocalAddress { root }
            },
            crate::machine::FaultKind::RetainedPointerOutsideAllocation { root } => {
                DataImageError::RetainedPointerOutsideAllocation { root }
            },
            crate::machine::FaultKind::StaticSymbolicStorage { symbol } => {
                DataImageError::StaticSymbolicStorage {
                    path: symbol,
                    target: target.name().into(),
                }
            },
            _ => DataImageError::InvalidValue {
                path: "retained allocations".into(),
                message: fault.message,
            },
        }
    }

    pub fn at_source(self, source: Option<jai_jir::SourceSpan>) -> Self {
        match source {
            Some(source) => Self::AtSource {
                source,
                error: Box::new(self),
            },
            None => self,
        }
    }

    pub fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        match self {
            Self::AtSource { source, .. } => Some(*source),
            _ => None,
        }
    }

    /// The native root and diagnostic code for a rejected final reference.
    pub fn retained_reference_diagnostic(&self) -> Option<(&str, &'static str)> {
        match self {
            Self::AtSource { error, .. } => error.retained_reference_diagnostic(),
            Self::ExpiredRetainedStorage { root } => Some((root, "EXPIRED_RETAINED_STORAGE")),
            Self::ProcessLocalAddress { root } => Some((root, "PROCESS_LOCAL_ADDRESS")),
            Self::RetainedPointerOutsideAllocation { root } => {
                Some((root, "RETAINED_POINTER_OUTSIDE_ALLOCATION"))
            },
            _ => None,
        }
    }

    pub fn static_symbolic_path(&self) -> Option<&str> {
        match self {
            Self::AtSource { error, .. } => error.static_symbolic_path(),
            Self::StaticSymbolicStorage { path, .. } => Some(path),
            _ => None,
        }
    }

    pub fn layout_failure(&self) -> Option<&jai_semantic_model::LayoutFailure> {
        match self {
            Self::AtSource { error, .. } => error.layout_failure(),
            Self::Layout(error) => error.source_failure(),
            _ => None,
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::SemanticCause(cause) => cause.diagnostic().message.clone(),
            Self::AtSource { error, .. } => error.message(),
            Self::StaticSymbolicStorage { target, .. } => format!(
                "Target '{target}' cannot emit partially overwritten symbolic storage in static data."
            ),
            Self::Layout(error) => error.message(),
            Self::ExpiredRetainedStorage { .. } => {
                "cannot emit a retained pointer to expired compile-time storage".into()
            },
            Self::ProcessLocalAddress { .. } => {
                "cannot emit a process-local address in retained data".into()
            },
            Self::RetainedPointerOutsideAllocation { .. } => {
                "cannot emit a retained pointer outside its allocation".into()
            },
            _ => "native data image construction failed".into(),
        }
    }
}

/// A named value to place in a program's data image.
#[derive(Clone, Debug)]
pub struct DataImageValue {
    pub symbol: String,
    pub ty: TypeId,
    pub value: Value,
    pub kind: DataImageValueKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataImageValueKind {
    Plain,
    /// A `#no_reset` global placed at its declared alignment.
    Aligned(u64),
    /// A Type_Info record whose runtime type extends `base`.
    TypeInfo {
        base: TypeId,
    },
}

struct InlineArrayAllocation {
    element: TypeId,
    length: u64,
    /// The tail begins after logical elements, not after the allocated capacity.
    count: u64,
    values: BTreeMap<u64, RootValue>,
    backing_tail: Option<Vec<u8>>,
}

#[derive(PartialEq)]
enum RootValue {
    Value(Value),
    Argument(Retained<crate::machine::ExecutionArgument>),
    /// Ordinary named layout, but only retained CTFE storage can supply the bytes.
    PlacedLiteral(Retained<crate::machine::LiteralPlacement>),
    Constant {
        storage: jai_semantic_model::ConstantStorage,
        sources: BTreeMap<(TypeId, ConstId), Value>,
        source_root: String,
    },
}

// Root rows own these payloads. Compare by identity, not by inspecting CTFE memory.
struct Retained<T>(Box<T>);

impl<T> PartialEq for Retained<T> {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(&*self.0, &*other.0)
    }
}

impl RootValue {
    // A placed literal gets ordinary layout even when reached by a retained value.
    fn is_retained_value(&self) -> bool {
        matches!(self, Self::Value(Value::Machine { .. }) | Self::Argument(_))
    }
}

fn constant_source_path(namespace: &str, ty: TypeId, source: ConstId) -> String {
    format!("{namespace}.__constant_source_{}_{source}", ty.0)
}

/// Selected image roots in producer order, with symbols indexed for lookup.
#[derive(Default)]
struct ImageRoots {
    indices: BTreeMap<String, usize>,
    entries: std::rc::Rc<Vec<ImageRoot>>,
}

enum ImageRoot {
    Value {
        symbol: String,
        value: (TypeId, RootValue),
        role: ImageRootRole,
    },
    Compiler,
}

#[derive(Clone, Copy)]
enum ImageRootRole {
    Selected,
    Backing,
}

impl ImageRoots {
    fn insert(&mut self, symbol: String, value: (TypeId, RootValue)) -> Option<()> {
        self.insert_value(symbol, value, ImageRootRole::Selected)
    }

    fn insert_backing(&mut self, symbol: String, value: (TypeId, RootValue)) -> Option<()> {
        self.insert_value(symbol, value, ImageRootRole::Backing)
    }

    fn insert_value(
        &mut self,
        symbol: String,
        value: (TypeId, RootValue),
        role: ImageRootRole,
    ) -> Option<()> {
        use std::collections::btree_map::Entry;

        match self.indices.entry(symbol.clone()) {
            Entry::Occupied(_) => Some(()),
            Entry::Vacant(entry) => {
                entry.insert(self.entries.len());
                std::rc::Rc::get_mut(&mut self.entries)
                    .expect("collection owns root rows")
                    .push(ImageRoot::Value {
                        symbol,
                        value,
                        role,
                    });
                None
            },
        }
    }

    fn get(&self, symbol: &str) -> Option<&(TypeId, RootValue)> {
        match self.entries.get(*self.indices.get(symbol)?)? {
            ImageRoot::Value { value, .. } => Some(value),
            ImageRoot::Compiler => unreachable!("only value roots are indexed by symbol"),
        }
    }

    fn contains_key(&self, symbol: &str) -> bool {
        self.indices.contains_key(symbol)
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &(TypeId, RootValue))> {
        Self::values(&self.entries)
    }

    fn values(rows: &[ImageRoot]) -> impl Iterator<Item = (&String, &(TypeId, RootValue))> {
        rows.iter().filter_map(|root| match root {
            ImageRoot::Value { symbol, value, .. } => Some((symbol, value)),
            ImageRoot::Compiler => None,
        })
    }

    fn keys(&self) -> impl Iterator<Item = &String> {
        self.iter().map(|(symbol, _)| symbol)
    }

    fn select_compiler_data(&mut self) {
        let entries = std::rc::Rc::get_mut(&mut self.entries).expect("collection owns root rows");
        entries.retain(|root| !matches!(root, ImageRoot::Compiler));
        self.indices.clear();
        for (index, root) in entries.iter().enumerate() {
            if let ImageRoot::Value { symbol, .. } = root {
                self.indices.insert(symbol.clone(), index);
            }
        }
        entries.push(ImageRoot::Compiler);
    }

    fn is_selected(&self, symbol: &str) -> bool {
        self.indices.get(symbol).is_some_and(|index| {
            matches!(&self.entries[*index], ImageRoot::Value {
                role: ImageRootRole::Selected,
                ..
            })
        })
    }
}

pub struct DataImageBuilder<'a> {
    types: &'a TypeInterner,
    aggregates: &'a AggregateStore,
    target: TargetSpec,
    layouts: LayoutStore,
    roots: ImageRoots,
    reflection_root_bases: BTreeMap<String, TypeId>,
    ctfe_type_infos: Option<BTreeMap<String, CtfeTypeInfoImport>>,
    // Physical allocation size includes the byte after the counted payload.
    string_backing_sizes: BTreeMap<String, u64>,
    inline_arrays: BTreeMap<String, InlineArrayAllocation>,
    requested_alignments: BTreeMap<String, u64>,
    callable_occurrences: BTreeMap<String, Box<[crate::machine::ConstantCallableOccurrence]>>,
    constant_namespace: Option<String>,
    metadata_projection: crate::machine::MetadataProjection,
    compiler_data: Option<&'a CompilerDataCapture>,
    compiler_extents: BTreeMap<String, u64>,
    // Set only by the consuming dependency projection; an emittable image never uses it.
    discovering_dependencies: bool,
    open_allocation_fragment: bool,
    prepared_storage: Option<crate::machine::PreparedRetainedStorageFreeze>,
    prepared_root_ordinals: BTreeMap<String, usize>,
}

impl<'a> DataImageBuilder<'a> {
    pub fn new(
        types: &'a TypeInterner,
        aggregates: &'a AggregateStore,
        target: TargetSpec,
    ) -> Self {
        Self {
            types,
            aggregates,
            target,
            layouts: LayoutStore::new(),
            roots: ImageRoots::default(),
            reflection_root_bases: BTreeMap::new(),
            ctfe_type_infos: None,
            string_backing_sizes: BTreeMap::new(),
            inline_arrays: BTreeMap::new(),
            requested_alignments: BTreeMap::new(),
            callable_occurrences: BTreeMap::new(),
            constant_namespace: None,
            compiler_data: None,
            compiler_extents: BTreeMap::new(),
            discovering_dependencies: false,
            open_allocation_fragment: false,
            prepared_storage: None,
            prepared_root_ordinals: BTreeMap::new(),
            metadata_projection: crate::machine::MetadataProjection::SameUniverse,
        }
    }

    pub fn add(&mut self, root: DataImageValue) -> Result<(), DataImageError> {
        match root.kind {
            DataImageValueKind::Plain => self.add_root(root.symbol, root.ty, root.value),
            DataImageValueKind::Aligned(alignment) => {
                self.add_root_with_alignment(root.symbol, root.ty, root.value, alignment)
            },
            DataImageValueKind::TypeInfo { base } => {
                self.add_type_info_root(root.symbol, root.ty, base, root.value)
            },
        }
    }

    pub fn add_root(
        &mut self,
        symbol: impl Into<String>,
        ty: TypeId,
        value: Value,
    ) -> Result<(), DataImageError> {
        let symbol = symbol.into();
        if self
            .roots
            .insert(symbol.clone(), (ty, RootValue::Value(value)))
            .is_some()
        {
            return Err(DataImageError::DuplicateRoot(symbol));
        }
        Ok(())
    }

    /// Snapshot a selected representation through the same relocation walker
    /// as returned machine values. The root is a value, not an allocation identity.
    pub fn add_argument_root(
        &mut self,
        symbol: impl Into<String>,
        ty: TypeId,
        value: crate::machine::ExecutionArgument,
    ) -> Result<(), DataImageError> {
        let symbol = symbol.into();
        if self
            .roots
            .insert(
                symbol.clone(),
                (ty, RootValue::Argument(Retained(Box::new(value)))),
            )
            .is_some()
        {
            return Err(DataImageError::DuplicateRoot(symbol));
        }
        Ok(())
    }

    /// Add the arguments from one closed, jointly observed capture in root order.
    /// Encoding uses the captured backing lanes and retains original authority
    /// until the common native image writer has finished. A failed admission
    /// consumes the builder, so partially inserted rows cannot be emitted.
    pub fn with_prepared_argument_roots(
        mut self,
        capture: crate::machine::PreparedRetainedStorageFreeze,
        roots: Vec<(String, TypeId, u64)>,
    ) -> Result<Self, DataImageError> {
        let invalid = || DataImageError::InvalidValue {
            path: "prepared native arguments".into(),
            message:
                "expected one closed, callable-observed capture with one argument per typed root"
                    .into(),
        };
        if self.prepared_storage.is_some()
            || !capture.is_closed()
            || !capture.native_discovery_current()
            || capture.image_root_count() != roots.len()
            || (0..roots.len()).any(|index| capture.image_argument(index).is_none())
        {
            return Err(invalid());
        }
        for (index, (symbol, ty, alignment)) in roots.into_iter().enumerate() {
            self.add_argument_root(
                symbol.clone(),
                ty,
                capture.image_argument(index).ok_or_else(invalid)?.clone(),
            )?;
            self.request_root_alignment(&symbol, alignment)?;
            self.prepared_root_ordinals.insert(symbol, index);
        }
        self.prepared_storage = Some(capture);
        Ok(self)
    }

    /// Bind authenticated source denotations, including nominal Type roots
    /// that never required a readable descriptor during execution.
    pub fn bind_metadata(
        &mut self,
        bindings: jai_base::HashMap<RetainedMetadata, jai_semantic_model::TypeInfoId>,
    ) {
        self.metadata_projection = crate::machine::MetadataProjection::Remapped(bindings);
    }

    pub fn add_aggregate_constant_root(
        &mut self,
        symbol: impl Into<String>,
        ty: TypeId,
        value: &jai_semantic_model::ConstantValue,
        records: &jai_semantic_model::SemanticRecords<'_>,
        context: Option<&crate::ConstantExecutionContext<'_>>,
    ) -> Result<(), DataImageError> {
        let symbol = symbol.into();
        let namespace = self
            .constant_namespace
            .get_or_insert_with(|| symbol.clone())
            .clone();
        let value = self.prepare_constant_root(ty, value, records, context, &namespace, &symbol)?;
        if self.roots.insert(symbol.clone(), (ty, value)).is_some() {
            return Err(DataImageError::DuplicateRoot(symbol));
        }
        Ok(())
    }

    /// Reserve a literal root for layout. Its bytes come solely from retained
    /// storage, either a direct placement or an edge through another root.
    pub fn add_placed_literal_root(
        &mut self,
        symbol: String,
        ty: TypeId,
        placement: crate::machine::LiteralPlacement,
    ) -> Result<(), DataImageError> {
        let root = RootValue::PlacedLiteral(Retained(Box::new(placement)));
        if self.roots.insert(symbol.clone(), (ty, root)).is_some() {
            return Err(DataImageError::DuplicateRoot(symbol));
        }
        Ok(())
    }

    pub fn add_constant_root(
        &mut self,
        symbol: impl Into<String>,
        ty: TypeId,
        id: ConstId,
        records: &jai_semantic_model::SemanticRecords<'_>,
        context: Option<&crate::ConstantExecutionContext<'_>>,
    ) -> Result<(), DataImageError> {
        let symbol = symbol.into();
        let namespace = self
            .constant_namespace
            .get_or_insert_with(|| symbol.clone())
            .clone();
        let storage = jai_semantic_model::constant_storage_view(records, &self.target, ty, id)
            .map_err(|error| DataImageError::InvalidValue {
                path: symbol.clone(),
                message: error.to_string(),
            })?;
        let value = self.prepare_storage_root(storage, records, context, &namespace, &symbol)?;
        if self.roots.insert(symbol.clone(), (ty, value)).is_some() {
            return Err(DataImageError::DuplicateRoot(symbol));
        }
        Ok(())
    }

    fn prepare_constant_root(
        &mut self,
        ty: TypeId,
        value: &jai_semantic_model::ConstantValue,
        records: &jai_semantic_model::SemanticRecords<'_>,
        context: Option<&crate::ConstantExecutionContext<'_>>,
        namespace: &str,
        source_root: &str,
    ) -> Result<RootValue, DataImageError> {
        let storage =
            jai_semantic_model::aggregate_constant_storage_view(records, &self.target, ty, value)
                .map_err(|error| DataImageError::InvalidValue {
                path: namespace.into(),
                message: error.to_string(),
            })?;
        self.prepare_storage_root(storage, records, context, namespace, source_root)
    }

    fn prepare_storage_root(
        &mut self,
        storage: jai_semantic_model::ConstantStorage,
        records: &jai_semantic_model::SemanticRecords<'_>,
        context: Option<&crate::ConstantExecutionContext<'_>>,
        namespace: &str,
        source_root: &str,
    ) -> Result<RootValue, DataImageError> {
        let mut sources = BTreeMap::new();
        for piece in storage.pieces() {
            let key = (piece.source_type(), piece.source());
            if sources.contains_key(&key) {
                continue;
            }
            let value = self.prepare_constant_source(
                piece.source_type(),
                piece.source(),
                records,
                context,
                namespace,
                source_root,
            )?;
            sources.insert(key, value);
        }
        Ok(RootValue::Constant {
            storage,
            sources,
            source_root: source_root.into(),
        })
    }

    /// Associate the producer's canonical leaf observations with its selected root.
    pub fn retain_constant_callable_occurrences(
        &mut self,
        symbol: String,
        occurrences: Box<[crate::machine::ConstantCallableOccurrence]>,
    ) {
        if !occurrences.is_empty() {
            self.callable_occurrences.insert(symbol, occurrences);
        }
    }

    pub fn request_root_alignment(
        &mut self,
        symbol: &str,
        alignment: u64,
    ) -> Result<(), DataImageError> {
        let (ty, _) = self
            .roots
            .get(symbol)
            .ok_or_else(|| DataImageError::MissingValue {
                path: symbol.into(),
            })?;
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(DataImageError::Layout(
                LayoutError::InvalidAlignment(alignment).at_demand(
                    self.types,
                    self.aggregates,
                    *ty,
                ),
            ));
        }
        self.requested_alignments.insert(symbol.into(), alignment);
        Ok(())
    }

    pub fn add_type_info_root(
        &mut self,
        symbol: impl Into<String>,
        runtime_ty: TypeId,
        base_ty: TypeId,
        value: Value,
    ) -> Result<(), DataImageError> {
        let symbol = symbol.into();
        self.add_root(symbol.clone(), runtime_ty, value)?;
        self.reflection_root_bases.insert(symbol, base_ty);
        Ok(())
    }

    pub fn add_root_with_alignment(
        &mut self,
        symbol: impl Into<String>,
        ty: TypeId,
        value: Value,
        alignment: u64,
    ) -> Result<(), DataImageError> {
        let symbol = symbol.into();
        if alignment == 0 || !alignment.is_power_of_two() {
            return Err(DataImageError::Layout(
                LayoutError::InvalidAlignment(alignment).at_demand(self.types, self.aggregates, ty),
            ));
        }
        self.add_root(symbol.clone(), ty, value)?;
        self.requested_alignments.insert(symbol, alignment);
        Ok(())
    }

    /// Add the post-startup values of the `#no_reset` globals, each with the
    /// alignment its declaration asks for.
    pub fn add_no_reset_globals<I>(&mut self, globals: I) -> Result<(), DataImageError>
    where
        I: IntoIterator<Item = (String, TypeId, u64, Value)>,
    {
        for (symbol, ty, alignment, value) in globals {
            self.add_root_with_alignment(symbol, ty, value, alignment)?;
        }
        Ok(())
    }

    pub fn layouts(&self) -> &LayoutStore {
        &self.layouts
    }

    /// Bind external CTFE storage selected by a previously authenticated compiler
    /// byte view. Placement resolves the actual allocation in the same machine.
    pub fn bind_compiler_extent(&mut self, symbol: String, extent: u64) {
        self.compiler_extents.insert(symbol, extent);
    }

    /// Encode globals whose descriptor image is retained separately by the VM
    /// product. Call before adding constants; consume with `build_ctfe_globals`.
    pub fn import_ctfe_type_infos(&mut self) {
        self.ctfe_type_infos.get_or_insert_with(BTreeMap::new);
    }

    /// The sealed descriptor image owns the initializer; the global encoder
    /// needs only the logical extent, not the physical size of a ZST anchor.
    pub fn import_ctfe_literal(&mut self, symbol: &str, ty: TypeId) -> Result<(), DataImageError> {
        let id = self.layout_of(ty)?;
        let size = self.layout(id)?.size;
        self.import_ctfe_type_infos();
        self.compiler_extents.insert(symbol.to_owned(), size);
        Ok(())
    }

    pub fn build_ctfe_globals(
        self,
    ) -> Result<(DataImage, Vec<CtfeTypeInfoImport>), DataImageError> {
        let imports = self
            .ctfe_type_infos
            .as_ref()
            .map_or_else(Vec::new, |infos| infos.values().cloned().collect());
        let image = self.build_with_compiler_data(false)?.into_image();
        Ok((image, imports))
    }

    /// Capture retained roots from worlds published in their mailboxes.
    pub fn build(self) -> Result<DataImage, DataImageError> {
        if self.ctfe_type_infos.is_some() {
            return Err(DataImageError::InvalidValue {
                path: "data image".into(),
                message: "CTFE descriptor imports require their owned global image".into(),
            });
        }
        self.build_with_compiler_data(false)
            .map(crate::machine::CapturedDataImage::into_image)
    }

    /// Lay out bytes for embedding in an enclosing image. Ordinary external
    /// allocation edges remain symbolic; the enclosing builder must seal them.
    /// Typed backing extents and Type_Info classification are still checked
    /// here, since rebasing raw storage does not carry those obligations.
    pub fn build_allocation_fragment(mut self) -> Result<DataImage, DataImageError> {
        self.open_allocation_fragment = true;
        self.build_with_compiler_data(false)
            .map(crate::machine::CapturedDataImage::into_image)
    }

    fn build_with_compiler_data(
        mut self,
        emit_compiler: bool,
    ) -> Result<crate::machine::CapturedDataImage, DataImageError> {
        let source_rows = std::rc::Rc::clone(&self.roots.entries);
        let mut sources = ImageRoots::values(&source_rows)
            .filter(|(_, (_, value))| !value.is_retained_value())
            .peekable();
        let constant_namespace = self.constant_namespace.take().unwrap_or_else(|| {
            sources
                .peek()
                .map_or("", |(symbol, _)| symbol.as_str())
                .to_owned()
        });
        let mut collected_sources = std::collections::BTreeSet::new();
        let mut backing_roots = ImageRoots::default();
        for (symbol, (ty, value)) in sources {
            match value {
                RootValue::Value(value) => {
                    self.collect_backing_storage(&mut backing_roots, *ty, value, symbol)?
                },
                RootValue::Constant { sources, .. } => {
                    for ((ty, id), value) in sources {
                        if collected_sources.insert((*ty, *id)) {
                            self.collect_backing_storage(
                                &mut backing_roots,
                                *ty,
                                value,
                                &constant_source_path(&constant_namespace, *ty, *id),
                            )?;
                        }
                    }
                },
                RootValue::PlacedLiteral(_) => {},
                RootValue::Argument(_) => unreachable!("retained roots use the capture walker"),
            }
        }
        drop(source_rows);
        for entry in
            std::rc::Rc::into_inner(backing_roots.entries).expect("unique backing root rows")
        {
            if let ImageRoot::Value { symbol, value, .. } = entry {
                self.roots.insert_backing(symbol, value);
            }
        }
        // Encoding mutates layout/relocation state, but no longer adds roots.
        // Borrow these frozen rows throughout capture; never clone the payloads.
        let rows = std::rc::Rc::clone(&self.roots.entries);
        let retained_values =
            ImageRoots::values(&rows).filter(|(_, (_, value))| value.is_retained_value());
        let capture_constants = jai_semantic_model::ConstantInterner::default();
        let capture_target = self.target;
        let capture_image = crate::machine::ValueLayout {
            types: self.types,
            aggregates: self.aggregates,
            target: &capture_target,
            constants: &capture_constants,
        };
        let mut retained_roots = Vec::new();
        for (symbol, (ty, value)) in retained_values {
            let (value, extent) = match value {
                RootValue::Value(Value::Machine { value, .. }) => (
                    crate::machine::RetainedImageValue::Machine(value),
                    value.byte_len(),
                ),
                RootValue::Argument(value) => (
                    crate::machine::RetainedImageValue::Argument {
                        value: &value.0,
                        image: capture_image,
                    },
                    value.0.representation().len(),
                ),
                _ => unreachable!("retained roots were selected above"),
            };
            let layout_id = self.layout_of(*ty)?;
            let layout = self.layout(layout_id)?;
            if extent as u64 != layout.size {
                return Err(DataImageError::InvalidValue {
                    path: symbol.clone(),
                    message: "retained root extent disagrees with its target layout".into(),
                });
            }
            retained_roots.push(crate::machine::RetainedImageRoot {
                symbol,
                ty: *ty,
                alignment: self
                    .requested_alignments
                    .get(symbol)
                    .copied()
                    .unwrap_or(layout.align),
                value,
            });
        }
        let byte_type = self.types.find(&Type::Primitive(PrimitiveType::U8));
        let compiler = self.compiler_data;
        let compiler_roots = compiler
            .iter()
            .filter(|_| emit_compiler)
            .flat_map(|capture| {
                capture.roots.iter().filter_map(move |root| {
                    let compiler_data::CompilerCaptureBacking::Addressable(backing) = &root.backing
                    else {
                        return None;
                    };
                    let storage = backing.storage();
                    Some(crate::machine::RetainedAllocationRoot {
                        symbol: &root.symbol,
                        storage,
                        value: capture
                            .graph
                            .value(storage)
                            .expect("prepared compiler root has a frozen representation"),
                        image: capture_image,
                        ty: byte_type.map(|ty| (ty, root.logical_size as usize)),
                    })
                })
            })
            .collect::<Vec<_>>();
        if emit_compiler
            && let Some(root) = compiler
                .iter()
                .flat_map(|capture| &capture.roots)
                .find(|root| self.roots.contains_key(&root.symbol))
        {
            return Err(DataImageError::DuplicateAllocation(root.symbol.clone()));
        }
        let mut selected_symbols = compiler
            .iter()
            .flat_map(|capture| capture.roots.iter().map(|root| root.symbol.clone()))
            .collect::<std::collections::BTreeSet<_>>();
        selected_symbols.extend(
            self.roots
                .keys()
                .filter(|symbol| self.roots.is_selected(symbol))
                .cloned(),
        );
        let mut bound_symbols = selected_symbols.clone();
        bound_symbols.extend(self.roots.keys().cloned());
        bound_symbols.extend(self.compiler_extents.keys().cloned());
        if let Some(infos) = &self.ctfe_type_infos {
            bound_symbols.extend(infos.keys().cloned());
        }
        for root in compiler.iter().flat_map(|capture| &capture.roots) {
            self.compiler_extents
                .insert(root.symbol.clone(), root.logical_size);
        }
        let mut string_values = BTreeMap::new();
        for (symbol, (_, value)) in
            ImageRoots::values(&rows).filter(|(_, (_, value))| !value.is_retained_value())
        {
            collect_root_strings(value, symbol, &constant_namespace, &mut string_values);
        }
        for (symbol, allocation) in &self.inline_arrays {
            for (index, value) in &allocation.values {
                collect_root_strings(
                    value,
                    &format!("{symbol}[{index}]"),
                    &constant_namespace,
                    &mut string_values,
                );
            }
        }
        let mut backings = BTreeMap::new();
        for (symbol, value) in string_values {
            if self.roots.contains_key(&symbol) || self.inline_arrays.contains_key(&symbol) {
                return Err(DataImageError::DuplicateAllocation(symbol));
            }
            let size = value.len() as u64;
            self.string_backing_sizes.insert(symbol.clone(), size);
            backings.insert(
                symbol.clone(),
                crate::machine::ImageBacking::Ordinary(crate::machine::OrdinaryImageValue {
                    symbol,
                    alignment: 1,
                    size,
                    kind: crate::machine::OrdinaryImageKind::Bytes(value),
                }),
            );
        }
        let inline_arrays = std::mem::take(&mut self.inline_arrays);
        for (symbol, allocation) in &inline_arrays {
            if self.roots.contains_key(symbol) || self.string_backing_sizes.contains_key(symbol) {
                return Err(DataImageError::DuplicateAllocation(symbol.clone()));
            }
            let layout_id = self.layout_of(allocation.element)?;
            let layout = self.layout(layout_id)?.clone();
            let logical_size = layout.size.checked_mul(allocation.count).ok_or_else(|| {
                DataImageError::Overflow {
                    path: symbol.clone(),
                }
            })?;
            let backing_tail = allocation.backing_tail.as_ref();
            let retained_size = logical_size
                .checked_add(backing_tail.map_or(0, |tail| tail.len() as u64))
                .ok_or_else(|| DataImageError::Overflow {
                    path: symbol.clone(),
                })?;
            let capacity_size = layout.size.checked_mul(allocation.length).ok_or_else(|| {
                DataImageError::Overflow {
                    path: symbol.clone(),
                }
            })?;
            if backing_tail.is_some() && retained_size.max(1) < capacity_size.max(1) {
                return Err(DataImageError::InvalidValue {
                    path: symbol.clone(),
                    message: "array backing tail does not cover its declared capacity".into(),
                });
            }
            let size = capacity_size.max(retained_size);
            backings.insert(
                symbol.clone(),
                crate::machine::ImageBacking::Ordinary(crate::machine::OrdinaryImageValue {
                    symbol: symbol.clone(),
                    alignment: layout.align.max(1),
                    size,
                    kind: crate::machine::OrdinaryImageKind::InlineArray,
                }),
            );
        }
        let mut ordinary_roots = BTreeMap::new();
        if let Some(symbol) = backings
            .keys()
            .find(|symbol| selected_symbols.contains(*symbol))
        {
            return Err(DataImageError::DuplicateAllocation(symbol.clone()));
        }
        for (symbol, index) in &self.roots.indices {
            let ImageRoot::Value {
                value: (ty, root), ..
            } = &rows[*index]
            else {
                unreachable!("index selects a value root")
            };
            if root.is_retained_value() {
                continue;
            }
            let layout_id = self
                .layouts
                .layout_of(self.types, self.aggregates, *ty, &self.target)
                .map_err(DataImageError::Layout)?;
            let layout = self.layout(layout_id)?.clone();
            let alignment = self
                .requested_alignments
                .get(symbol)
                .copied()
                .unwrap_or(layout.align);
            let value = crate::machine::OrdinaryImageValue {
                symbol: symbol.clone(),
                alignment,
                size: layout.size,
                kind: crate::machine::OrdinaryImageKind::Value(*ty),
            };
            if self.roots.is_selected(symbol) {
                ordinary_roots.insert(symbol.clone(), (*ty, value));
            } else if selected_symbols.contains(symbol)
                || backings
                    .insert(
                        symbol.clone(),
                        crate::machine::ImageBacking::Ordinary(value),
                    )
                    .is_some()
            {
                return Err(DataImageError::DuplicateAllocation(symbol.clone()));
            }
        }
        let retained_by_symbol = retained_roots
            .iter()
            .map(|root| (root.symbol, root))
            .collect::<BTreeMap<_, _>>();
        let compiler_by_symbol = compiler_roots
            .iter()
            .map(|root| (root.symbol, root))
            .collect::<BTreeMap<_, _>>();
        for root in &retained_roots {
            if !self.roots.is_selected(root.symbol)
                && (selected_symbols.contains(root.symbol)
                    || backings
                        .insert(
                            root.symbol.to_owned(),
                            crate::machine::ImageBacking::Retained(root),
                        )
                        .is_some())
            {
                return Err(DataImageError::DuplicateAllocation(root.symbol.to_owned()));
            }
        }
        let mut order = Vec::new();
        for entry in rows.iter() {
            match entry {
                ImageRoot::Value {
                    symbol,
                    role: ImageRootRole::Selected,
                    value: (_, root),
                } => {
                    if let Some((ty, value)) = ordinary_roots.remove(symbol) {
                        order.push(crate::machine::OrderedImageRoot::Ordinary {
                            value,
                            literal: match root {
                                RootValue::PlacedLiteral(p) => Some((p.0.as_ref(), &capture_image)),
                                _ => None,
                            },
                            ty: Some(ty),
                        });
                    } else {
                        order.push(crate::machine::OrderedImageRoot::Retained(
                            retained_by_symbol[symbol.as_str()],
                        ));
                    }
                },
                ImageRoot::Value {
                    role: ImageRootRole::Backing,
                    ..
                } => {},
                ImageRoot::Compiler if emit_compiler => {
                    for root in compiler.iter().flat_map(|capture| &capture.roots) {
                        match &root.backing {
                            compiler_data::CompilerCaptureBacking::Addressable(_) => {
                                order.push(crate::machine::OrderedImageRoot::Allocation(
                                    compiler_by_symbol[root.symbol.as_str()],
                                ));
                            },
                            compiler_data::CompilerCaptureBacking::Bytes(bytes) => {
                                order.push(crate::machine::OrderedImageRoot::Ordinary {
                                    literal: None,
                                    value: crate::machine::OrdinaryImageValue {
                                        symbol: root.symbol.clone(),
                                        alignment: 1,
                                        size: bytes.len() as u64,
                                        kind: crate::machine::OrdinaryImageKind::Bytes(
                                            bytes.clone(),
                                        ),
                                    },
                                    ty: None,
                                });
                            },
                        }
                    }
                },
                ImageRoot::Compiler => {},
            }
        }
        let metadata_projection = std::mem::replace(
            &mut self.metadata_projection,
            crate::machine::MetadataProjection::SameUniverse,
        );
        let occurrences = std::mem::take(&mut self.callable_occurrences);
        let mut certificates = Vec::new();
        let prepared = self.prepared_storage.take();
        let discovering = self.discovering_dependencies;
        let open = self.open_allocation_fragment;
        let bound = |symbol: &str| discovering || open || bound_symbols.contains(symbol);
        let mut captured = crate::machine::capture_data_image_ordered(
            order,
            backings,
            [
                compiler.as_ref().map(|capture| &capture.graph),
                prepared.as_ref().map(|capture| capture.image_graph()),
            ],
            std::mem::take(&mut self.prepared_root_ordinals),
            crate::machine::StaticBinding::Emit(&bound),
            metadata_projection,
            |image, value, index| {
                let base = image.allocations[index].offset;
                match &value.kind {
                    crate::machine::OrdinaryImageKind::Value(ty) => {
                        let ImageRoot::Value {
                            value: (_, root), ..
                        } = &rows[self.roots.indices[&value.symbol]]
                        else {
                            unreachable!("ordinary value root")
                        };
                        self.encode_root(
                            &mut image.bytes,
                            base,
                            *ty,
                            root,
                            &value.symbol,
                            &mut image.relocations,
                            &inline_arrays,
                            &constant_namespace,
                            occurrences
                                .get(&value.symbol)
                                .map_or(&[], |found| found.as_ref()),
                            &mut certificates,
                        )
                    },
                    crate::machine::OrdinaryImageKind::InlineArray => {
                        let allocation = &inline_arrays[&value.symbol];
                        let layout = self.layout_of(allocation.element)?;
                        let stride = self.layout(layout)?.size;
                        for (index, root) in &allocation.values {
                            let offset = index
                                .checked_mul(stride)
                                .and_then(|offset| base.checked_add(offset))
                                .ok_or_else(|| DataImageError::Overflow {
                                    path: value.symbol.clone(),
                                })?;
                            self.encode_root(
                                &mut image.bytes,
                                offset,
                                allocation.element,
                                root,
                                &format!("{}[{index}]", value.symbol),
                                &mut image.relocations,
                                &inline_arrays,
                                &constant_namespace,
                                &[],
                                &mut certificates,
                            )?;
                        }
                        if let Some(trailing) = &allocation.backing_tail {
                            let start = stride
                                .checked_mul(allocation.count)
                                .and_then(|offset| base.checked_add(offset))
                                .and_then(|offset| usize::try_from(offset).ok())
                                .ok_or_else(|| DataImageError::Overflow {
                                    path: value.symbol.clone(),
                                })?;
                            let end = start
                                .checked_add(trailing.len())
                                .filter(|end| *end <= image.bytes.len())
                                .ok_or_else(|| DataImageError::Overflow {
                                    path: value.symbol.clone(),
                                })?;
                            image.bytes[start..end].copy_from_slice(trailing);
                        }
                        Ok(())
                    },
                    crate::machine::OrdinaryImageKind::Bytes(bytes) => {
                        let start =
                            usize::try_from(base).map_err(|_| DataImageError::Overflow {
                                path: value.symbol.clone(),
                            })?;
                        let end = start
                            .checked_add(bytes.len())
                            .filter(|end| *end <= image.bytes.len())
                            .ok_or_else(|| DataImageError::Overflow {
                                path: value.symbol.clone(),
                            })?;
                        image.bytes[start..end].copy_from_slice(bytes);
                        Ok(())
                    },
                }
            },
        )
        .map_err(|error| {
            let fault = match error {
                crate::machine::ImageCaptureError::Ordinary(error) => return error,
                crate::machine::ImageCaptureError::Storage(fault) => fault,
            };
            let source = fault.source_span().or_else(|| {
                let (crate::machine::FaultKind::StaticSymbolicStorage { symbol }
                | crate::machine::FaultKind::ProcessLocalAddress { root: symbol }
                | crate::machine::FaultKind::RetainedPointerOutsideAllocation { root: symbol }) =
                    &fault.kind
                else {
                    return None;
                };
                compiler
                    .iter()
                    .flat_map(|capture| &capture.roots)
                    .find(|root| root.symbol == *symbol)
                    .and_then(|root| root.source)
            });
            let error = DataImageError::retained(fault, self.target);
            error.at_source(source)
        })?;
        captured
            .image()
            .validate_structure_with_bound_allocations(self.target.pointer_size(), bound)
            .map_err(|message| DataImageError::InvalidValue {
                path: "data image".into(),
                message,
            })?;
        for (index, certificate) in certificates {
            captured.retain_relocation_certificate(index, certificate);
        }
        Ok(captured)
    }

    fn layout_of(&mut self, ty: TypeId) -> Result<LayoutId, DataImageError> {
        self.layouts
            .layout_of(self.types, self.aggregates, ty, &self.target)
            .map_err(DataImageError::Layout)
    }
    fn layout(&self, id: LayoutId) -> Result<&Layout, DataImageError> {
        self.layouts
            .get(id)
            .ok_or(DataImageError::MissingLayout(id))
    }

    fn collect_backing_storage(
        &mut self,
        backing_roots: &mut ImageRoots,
        ty: TypeId,
        value: &Value,
        path: &str,
    ) -> Result<(), DataImageError> {
        let Some(definition) = self.types.get(ty).cloned() else {
            return Err(DataImageError::Layout(
                LayoutError::MissingType(ty).at_demand(self.types, self.aggregates, ty),
            ));
        };
        match definition {
            Type::Distinct { underlying, .. } => {
                self.collect_backing_storage(backing_roots, underlying, value, path)
            },
            Type::Primitive(PrimitiveType::Any) => {
                let Value::Any { witness, value, .. } = value else {
                    return Ok(());
                };
                let payload_symbol = format!("{path}.__payload");
                if self.roots.contains_key(&payload_symbol)
                    || backing_roots.contains_key(&payload_symbol)
                {
                    return Err(DataImageError::DuplicateAllocation(payload_symbol));
                }
                let _ = backing_roots.insert_backing(
                    payload_symbol.clone(),
                    (*witness, RootValue::Value(value.as_ref().clone())),
                );
                self.collect_backing_storage(backing_roots, *witness, value, &payload_symbol)
            },
            Type::Aggregate {
                definition: aggregate_id,
                ..
            } => {
                let Some(definition) = self.aggregates.get_finalized(aggregate_id).cloned() else {
                    return Ok(());
                };
                if !matches!(
                    definition.key.kind,
                    jai_semantic_model::AggregateKind::Struct
                        | jai_semantic_model::AggregateKind::Union
                ) {
                    return Ok(());
                }
                let Value::Aggregate(aggregate) = value else {
                    return Ok(());
                };
                let fields = aggregate
                    .resolve_aggregate_fields(&definition)
                    .map_err(|error| DataImageError::InvalidValue {
                        path: path.into(),
                        message: error.to_string(),
                    })?;
                for field in fields {
                    self.collect_backing_storage(
                        backing_roots,
                        field.ty,
                        field.value,
                        &format!("{path}.{}", field.name),
                    )?;
                }
                Ok(())
            },
            Type::FixedArray { element, length } => {
                let Value::Aggregate(aggregate) = value else {
                    return Ok(());
                };
                let fields = aggregate
                    .resolve_array_fields(Some(length))
                    .map_err(|error| DataImageError::InvalidValue {
                        path: path.into(),
                        message: error.to_string(),
                    })?;
                for (index, value) in fields {
                    self.collect_backing_storage(
                        backing_roots,
                        element,
                        value,
                        &format!("{path}[{index}]"),
                    )?;
                }
                Ok(())
            },
            Type::ArrayView { element } | Type::ResizableArray { element } => {
                let Value::ArrayDescriptor {
                    data,
                    count,
                    capacity,
                    backing_tail,
                    ..
                } = value
                else {
                    return Ok(());
                };
                if let Value::DataPointer { .. } = data.as_ref() {
                    if backing_tail
                        .as_ref()
                        .is_some_and(|trailing_bytes| !trailing_bytes.is_empty())
                    {
                        return Err(DataImageError::InvalidValue {
                            path: format!("{path}.data"),
                            message: "array backing tail requires materialized array storage"
                                .into(),
                        });
                    }
                    return Ok(());
                }
                let Value::Aggregate(aggregate) = data.as_ref() else {
                    if backing_tail
                        .as_ref()
                        .is_some_and(|trailing_bytes| !trailing_bytes.is_empty())
                    {
                        return Err(DataImageError::InvalidValue {
                            path: format!("{path}.data"),
                            message: "array backing tail requires materialized array storage"
                                .into(),
                        });
                    }
                    return Ok(());
                };
                // Constant descriptors carry their backing elements as a
                // value tree; native layout needs a distinct pointer target.
                let values = aggregate
                    .resolve_array_fields(None)
                    .map_err(|error| DataImageError::InvalidValue {
                        path: format!("{path}.data"),
                        message: error.to_string(),
                    })?
                    .into_iter()
                    .map(|(index, value)| (index, RootValue::Value(value.clone())))
                    .collect::<BTreeMap<_, _>>();
                let count = count.to_u64().ok_or_else(|| DataImageError::InvalidValue {
                    path: path.into(),
                    message: "array descriptor count is negative or out of range".into(),
                })?;
                let capacity = match capacity {
                    Some(capacity) => {
                        capacity
                            .to_u64()
                            .ok_or_else(|| DataImageError::InvalidValue {
                                path: path.into(),
                                message: "array descriptor capacity is negative or out of range"
                                    .into(),
                            })?
                    },
                    None => 0,
                };
                let value_extent = values
                    .keys()
                    .next_back()
                    .map(|index| {
                        index
                            .checked_add(1)
                            .ok_or_else(|| DataImageError::Overflow { path: path.into() })
                    })
                    .transpose()?
                    .unwrap_or(0);
                let length = count.max(capacity).max(value_extent).max(1);
                let symbol = format!("{path}.__data");
                let allocation = InlineArrayAllocation {
                    element,
                    length,
                    count,
                    values,
                    backing_tail: backing_tail.clone(),
                };
                if let Some(existing) = self.inline_arrays.get(&symbol) {
                    if existing.element != allocation.element
                        || existing.length != allocation.length
                        || existing.count != allocation.count
                        || existing.values != allocation.values
                        || existing.backing_tail != allocation.backing_tail
                    {
                        return Err(DataImageError::InvalidValue {
                            path: symbol,
                            message: "array backing allocation has conflicting values".into(),
                        });
                    }
                    return Ok(());
                }
                for (index, value) in &allocation.values {
                    if let RootValue::Value(value) = value {
                        self.collect_backing_storage(
                            backing_roots,
                            element,
                            value,
                            &format!("{symbol}[{index}]"),
                        )?;
                    }
                }
                self.inline_arrays.insert(symbol, allocation);
                Ok(())
            },
            _ => Ok(()),
        }
    }
}

fn collect_string_values(value: &Value, path: &str, strings: &mut BTreeMap<String, Vec<u8>>) {
    match value {
        // An empty string is a zero count and a null pointer, with no
        // zero-sized allocation for the pointer to name.
        Value::String(value) if value.is_empty() => {},
        Value::String(value) => {
            // These are newly owned string bytes, not a counted view of an
            // existing allocation. Preserve all payload bytes and add a NUL
            // outside the count, as for direct native string constants.
            let mut backing = Vec::with_capacity(value.len() + 1);
            backing.extend_from_slice(value);
            backing.push(0);
            strings.insert(format!("{path}.__bytes"), backing);
        },
        Value::Aggregate(aggregate) => {
            for (key, child) in &aggregate.fields {
                let child_path = match key {
                    AggregateKey::Member(name) => format!("{path}.{name}"),
                    AggregateKey::Index(index) => format!("{path}[{index}]"),
                    AggregateKey::Positional(index) => format!("{path}[positional {index}]"),
                };
                collect_string_values(child, &child_path, strings);
            }
        },
        _ => {},
    }
}

fn collect_root_strings(
    value: &RootValue,
    path: &str,
    namespace: &str,
    strings: &mut BTreeMap<String, Vec<u8>>,
) {
    match value {
        RootValue::Value(value) => collect_string_values(value, path, strings),
        RootValue::Constant { sources, .. } => {
            for ((ty, id), value) in sources {
                collect_string_values(value, &constant_source_path(namespace, *ty, *id), strings);
            }
        },
        RootValue::Argument(_) | RootValue::PlacedLiteral(_) => {},
    }
}

#[cfg(test)]
mod tests;
