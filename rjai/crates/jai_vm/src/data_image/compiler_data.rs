use jai_semantic_model::{NativeCompilerGlobal, NativeDataPlacement};

use super::*;

pub(super) fn allocation_index_at(
    allocations: &[jai_semantic_model::DataImageAllocation],
    offset: u64,
) -> Option<usize> {
    let index = allocations
        .partition_point(|allocation| allocation.offset <= offset)
        .checked_sub(1)?;
    let allocation = &allocations[index];
    (allocation.size != 0 && offset < allocation.offset.checked_add(allocation.size)?)
        .then_some(index)
}

/// Native storage and the exact relocation order emitted by its shared capture.
#[derive(Debug)]
pub struct NativeDataImage {
    image: Option<DataImage>,
    globals: BTreeMap<String, NativeCompilerGlobal>,
    relocation_order: Vec<jai_jir::NativeDataSite>,
    callable_certificates: Vec<Vec<jai_jir::CertifiedDataReference>>,
    prepared_sites:
        BTreeMap<jai_jir::NativeDataSite, Vec<(crate::machine::NativeCallableSite, usize)>>,
}

impl NativeDataImage {
    /// Ordinary image storage, excluding separately placed Compiler globals.
    pub fn image(&self) -> Option<&DataImage> {
        self.image.as_ref()
    }

    /// Visit image and Compiler-global relocations in the emitted edge order.
    pub fn relocations(
        &self,
    ) -> impl Iterator<Item = (&jai_jir::NativeDataSite, &DataImageRelocation)> {
        self.relocation_order.iter().map(|site| {
            let relocation = match site {
                jai_jir::NativeDataSite::ImageRelocation { index } => {
                    &self
                        .image
                        .as_ref()
                        .expect("image relocation has an image")
                        .relocations[*index]
                },
                jai_jir::NativeDataSite::CompilerGlobalRelocation { symbol, index } => {
                    &self.globals[symbol].relocations[*index]
                },
            };
            (site, relocation)
        })
    }

    /// Select callable targets in the same order their relocations were emitted.
    /// Repeated targets retain their distinct relocation occurrences.
    ///
    /// # Errors
    ///
    /// A function relocation without its original callable identity is refused.
    pub fn callables(
        &self,
    ) -> Result<Vec<jai_semantic_model::ExecutableCallableIdentity>, DataImageError> {
        relocation_callables(self.relocations().map(|(_, relocation)| relocation))
    }

    /// Visit each emitted slot with all of its original certificates, including
    /// slots whose encoder had no issuing Program. No issuer lookup is repeated.
    pub fn certified_relocations(
        &self,
    ) -> impl Iterator<
        Item = (
            (&jai_jir::NativeDataSite, &DataImageRelocation),
            &[jai_jir::CertifiedDataReference],
        ),
    > {
        self.relocations()
            .zip(self.callable_certificates.iter().map(Vec::as_slice))
    }

    /// Original certified bodies observed at emitted relocation sites.
    ///
    /// Some supported executable providers do not issue certificates. Their
    /// relocations remain available through `relocations` and `callables`.
    pub fn certified_callables(
        &self,
    ) -> impl Iterator<Item = (&jai_jir::NativeDataSite, &jai_jir::CertifiedDataReference)> {
        self.relocation_order
            .iter()
            .zip(&self.callable_certificates)
            .flat_map(|(site, certificates)| {
                certificates
                    .iter()
                    .map(move |certificate| (site, certificate))
            })
    }

    /// All original preparations of this physical relocation, with their
    /// allocation-relative byte offset. A shared private backing has two.
    pub fn prepared_occurrences(
        &self,
        site: &jai_jir::NativeDataSite,
    ) -> &[(crate::machine::NativeCallableSite, usize)] {
        self.prepared_sites.get(site).map_or(&[], Vec::as_slice)
    }

    /// Transfer storage and its emitted relocation correspondence together.
    pub fn into_parts(
        self,
    ) -> (
        Option<DataImage>,
        BTreeMap<String, NativeCompilerGlobal>,
        Vec<jai_jir::NativeDataSite>,
    ) {
        (self.image, self.globals, self.relocation_order)
    }
}

/// Select callables in an ordinary image's emitted relocation order.
///
/// # Errors
///
/// A function relocation without its original callable identity is refused.
pub fn data_image_callables(
    image: &DataImage,
) -> Result<Vec<jai_semantic_model::ExecutableCallableIdentity>, DataImageError> {
    relocation_callables(image.relocations.iter())
}

fn relocation_callables<'a>(
    relocations: impl IntoIterator<Item = &'a DataImageRelocation>,
) -> Result<Vec<jai_semantic_model::ExecutableCallableIdentity>, DataImageError> {
    let mut callables = Vec::new();
    for relocation in relocations {
        let DataImageRelocationTarget::Function(symbol) = &relocation.target else {
            continue;
        };
        let callable =
            relocation
                .callable
                .as_ref()
                .ok_or_else(|| DataImageError::InvalidValue {
                    path: symbol.clone(),
                    message: "native function relocation has no source-owned callable identity"
                        .into(),
                })?;
        callables.push(callable.clone());
    }
    Ok(callables)
}

struct CompilerPlacement {
    logical_size: u64,
    placement: NativeDataPlacement,
    source: Option<jai_jir::SourceSpan>,
    storage: CompilerPlacementStorage,
}

#[derive(Clone, Copy)]
enum CompilerPlacementStorage {
    Addressable,
    Bytes(usize),
}

fn partition_native_image(
    full: DataImage,
    placements: &BTreeMap<String, CompilerPlacement>,
    mut callable_certificates: BTreeMap<usize, Vec<jai_jir::CertifiedDataReference>>,
    mut prepared_sites: BTreeMap<usize, Vec<(crate::machine::NativeCallableSite, usize)>>,
) -> Result<NativeDataImage, DataImageError> {
    let DataImage {
        bytes: mut full_bytes,
        allocations,
        roots,
        relocations,
    } = full;
    // Allocation placement is separate from the already ordered root/edge
    // stream; the latter is transferred once in its original order below.
    enum Destination {
        Image(u64),
        Global(String),
    }
    let mut image = DataImage {
        bytes: Vec::new(),
        allocations: Vec::new(),
        roots: Vec::new(),
        relocations: Vec::new(),
    };
    let mut image_len = 0;
    jai_memory::metadata_allocation(image.allocations.try_reserve_exact(allocations.len()));
    let mut destinations = Vec::with_capacity(allocations.len());
    let mut globals = BTreeMap::new();
    for allocation in &allocations {
        let source_start =
            usize::try_from(allocation.offset).map_err(|_| DataImageError::Overflow {
                path: allocation.symbol.clone(),
            })?;
        let source_end = allocation
            .offset
            .checked_add(allocation.size)
            .and_then(|end| usize::try_from(end).ok())
            .ok_or_else(|| DataImageError::Overflow {
                path: allocation.symbol.clone(),
            })?;
        if let Some(placement) = placements.get(&allocation.symbol) {
            let bytes = match placement.storage {
                CompilerPlacementStorage::Addressable => &full_bytes[source_start..source_end],
                CompilerPlacementStorage::Bytes(length) => {
                    &full_bytes[source_start..source_start + length]
                },
            };
            // Standalone section symbols cannot carry a nonzero base phase.
            if allocation.place_after(0) != Some(0) {
                return Err(DataImageError::InvalidValue {
                    path: allocation.symbol.clone(),
                    message: "Compiler global requires a displaced allocation base".into(),
                });
            }
            let global = NativeCompilerGlobal {
                source: placement.source.map(|source| jai_base::SourceAnchor {
                    file: source.file,
                    span: source.range,
                }),
                logical_size: placement.logical_size,
                alignment: allocation.carrier_alignment(),
                bytes: if placement.placement.section().is_zero_fill() {
                    Vec::new()
                } else {
                    bytes.to_vec()
                },
                relocations: Vec::new(),
                placement: placement.placement.clone(),
            };
            if globals.insert(allocation.symbol.clone(), global).is_some() {
                return Err(DataImageError::DuplicateAllocation(
                    allocation.symbol.clone(),
                ));
            }
            destinations.push(Destination::Global(allocation.symbol.clone()));
            continue;
        }

        let offset =
            allocation
                .place_after(image_len as u64)
                .ok_or_else(|| DataImageError::Overflow {
                    path: allocation.symbol.clone(),
                })?;
        let offset_usize = usize::try_from(offset).map_err(|_| DataImageError::Overflow {
            path: allocation.symbol.clone(),
        })?;
        // Capture emits disjoint extents in order. Removing globals cannot
        // move any retained extent right: its original offset still meets the
        // same placement constraint. Compact in place, clearing old padding.
        if offset_usize > source_start || source_end > full_bytes.len() {
            return Err(DataImageError::InvalidValue {
                path: allocation.symbol.clone(),
                message: "invalid native allocation order or extent".into(),
            });
        }
        full_bytes[image_len..offset_usize].fill(0);
        if offset_usize != source_start {
            full_bytes.copy_within(source_start..source_end, offset_usize);
        }
        image_len = offset_usize + (source_end - source_start);
        let mut placed = allocation.clone();
        placed.offset = offset;
        image.allocations.push(placed);
        destinations.push(Destination::Image(offset));
    }
    full_bytes.truncate(image_len);
    image.bytes = full_bytes;
    for mut root in roots {
        let index = root
            .anchor()
            .and_then(|offset| allocation_index_at(&allocations, offset))
            .ok_or_else(|| DataImageError::InvalidValue {
                path: root.symbol.clone(),
                message: "image root has no allocation".into(),
            })?;
        if let Destination::Image(offset) = &destinations[index] {
            root.offset = *offset + (root.offset - allocations[index].offset);
            image.roots.push(root);
        }
    }
    let mut relocation_order = Vec::with_capacity(relocations.len());
    let mut selected_certificates = Vec::with_capacity(relocations.len());
    let mut selected_sites = BTreeMap::new();
    for (original_index, mut relocation) in relocations.into_iter().enumerate() {
        let Some(index) = allocation_index_at(&allocations, relocation.offset) else {
            continue;
        };
        relocation.offset -= allocations[index].offset;
        let site = match &destinations[index] {
            Destination::Image(offset) => {
                relocation.offset += *offset;
                let index = image.relocations.len();
                image.relocations.push(relocation);
                jai_jir::NativeDataSite::ImageRelocation { index }
            },
            Destination::Global(symbol) => {
                let global = globals
                    .get_mut(symbol)
                    .expect("placed Compiler allocation has its global");
                let index = global.relocations.len();
                global.relocations.push(relocation);
                jai_jir::NativeDataSite::CompilerGlobalRelocation {
                    symbol: symbol.clone(),
                    index,
                }
            },
        };
        if let Some(occurrence) = prepared_sites.remove(&original_index) {
            selected_sites.insert(site.clone(), occurrence);
        }
        relocation_order.push(site);
        selected_certificates.push(
            callable_certificates
                .remove(&original_index)
                .unwrap_or_default(),
        );
    }
    Ok(NativeDataImage {
        image: (!image.allocations.is_empty()).then_some(image),
        globals,
        relocation_order,
        callable_certificates: selected_certificates,
        prepared_sites: selected_sites,
    })
}

#[derive(Clone)]
pub(super) struct CompilerCapture {
    pub symbol: String,
    pub backing: CompilerCaptureBacking,
    pub logical_size: u64,
    pub placement: NativeDataPlacement,
    pub source: Option<jai_jir::SourceSpan>,
}

#[derive(Clone)]
pub(super) enum CompilerCaptureBacking {
    Addressable(crate::machine::CompilerCaptureRoot),
    Bytes(Vec<u8>),
}

pub struct CompilerDataCapture {
    sections: BTreeMap<String, jai_semantic_model::NativeSection>,
    pub(super) roots: Vec<CompilerCapture>,
    pub(super) graph: crate::machine::FrozenAllocationGraph,
    file_targets: BTreeMap<String, jai_jir::GlobalKey>,
}

impl CompilerDataCapture {
    /// Freeze addressable Compiler data through their shared memory owners.
    pub fn from_workspace(
        store: &jai_engine::WorkspaceStore,
        workspace: jai_engine::WorkspaceHandle,
    ) -> Result<Self, DataImageError> {
        let entries = store.compiler_global_data(workspace).map_err(|error| {
            DataImageError::InvalidValue {
                path: "Compiler data".into(),
                message: format!("{error:?}"),
            }
        })?;
        let sections =
            store
                .compiler_sections(workspace)
                .map_err(|error| DataImageError::InvalidValue {
                    path: "Compiler data segments".into(),
                    message: error.to_string(),
                })?;
        let mut roots = Vec::new();
        for entry in entries {
            let placement = entry.placement;
            let (backing, logical_size, source) = match entry.backing {
                jai_engine::GlobalDataBacking::Bytes(bytes) => {
                    let logical_size =
                        u64::try_from(bytes.len()).map_err(|_| DataImageError::Overflow {
                            path: entry.symbol.clone(),
                        })?;
                    (CompilerCaptureBacking::Bytes(bytes), logical_size, None)
                },
                jai_engine::GlobalDataBacking::Addressable(provider) => {
                    let backing = crate::machine::CompilerBacking::from_provider(&provider)
                        .map_err(|fault| DataImageError::InvalidValue {
                            path: entry.symbol.clone(),
                            message: fault.into_detail().message,
                        })?;
                    let authority = backing.compiler_authority().map_err(|fault| {
                        DataImageError::InvalidValue {
                            path: entry.symbol.clone(),
                            message: fault.into_detail().message,
                        }
                    })?;
                    if authority
                        .as_ref()
                        .filter(|authority| authority.belongs_to(store))
                        .and_then(|authority| authority.identity())
                        != Some(jai_engine::CompilerDataIdentity::Global(entry.handle))
                    {
                        return Err(DataImageError::InvalidValue {
                            path: entry.symbol,
                            message:
                                "Compiler data allocation identity disagrees with its admitted record"
                                    .into(),
                        });
                    }
                    (
                        CompilerCaptureBacking::Addressable(backing.capture_root()),
                        backing.length,
                        backing.source,
                    )
                },
            };
            roots.push(CompilerCapture {
                symbol: entry.symbol,
                backing,
                logical_size,
                placement,
                source,
            });
        }
        let mut file_targets = BTreeMap::new();
        let graph = crate::machine::FrozenAllocationGraph::prepare(
            roots.iter().filter_map(|root| match &root.backing {
                CompilerCaptureBacking::Addressable(storage) => {
                    Some((storage.clone(), root.source))
                },
                CompilerCaptureBacking::Bytes(_) => None,
            }),
            &mut file_targets,
        )
        .map_err(|fault| {
            let source = fault.source_span();
            DataImageError::InvalidValue {
                path: "Compiler data".into(),
                message: fault.into_detail().message,
            }
            .at_source(source)
        })?;
        Ok(Self {
            sections,
            roots,
            graph,
            file_targets,
        })
    }

    /// Logical file storage issued to the original VM pointer; a linker name
    /// alone is not proof of continuity in the selected source graph.
    pub fn file_target(&self, symbol: &str) -> Option<&jai_jir::GlobalKey> {
        self.file_targets.get(symbol)
    }

    /// Edges to actual file allocations read by the frozen capture.
    pub fn file_targets(&self) -> impl Iterator<Item = (&str, &jai_jir::GlobalKey)> {
        self.file_targets
            .iter()
            .map(|(symbol, key)| (symbol.as_str(), key))
    }

    /// Targets requiring native selection in addition to the file bindings.
    pub fn retained_targets(&self) -> Result<crate::machine::RetainedTargets, DataImageError> {
        self.graph
            .compiler_targets()
            .map_err(|fault| DataImageError::InvalidValue {
                path: "Compiler data".into(),
                message: fault.into_detail().message,
            })
    }

    /// Callable references in captured root and storage-edge order.
    pub fn callables(
        &self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        target: TargetSpec,
    ) -> Result<Vec<jai_semantic_model::ExecutableCallableIdentity>, DataImageError> {
        let mut builder = DataImageBuilder::new(types, aggregates, target);
        builder.bind_compiler_data(self);
        builder.build_native()?.callables()
    }

    /// The target declarations at this same cut, including empty sections.
    pub fn sections(&self) -> &BTreeMap<String, jai_semantic_model::NativeSection> {
        &self.sections
    }

    /// Logical bytes of the admitted Compiler roots in this cut. Excludes
    /// private backing allocations reached through pointers in those roots.
    pub fn registered_byte_count(&self) -> u64 {
        self.roots.iter().map(|root| root.logical_size).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.roots.is_empty()
    }
}

impl<'a> DataImageBuilder<'a> {
    /// Borrow the frozen workspace data only until this image is encoded.
    pub fn bind_compiler_data(&mut self, capture: &'a CompilerDataCapture) {
        self.roots.select_compiler_data();
        self.compiler_data = Some(capture);
    }

    /// Build native storage through the roots' shared memory owners.
    pub fn build_ordinary_native(self) -> Result<NativeDataImage, DataImageError> {
        let (full, certificates, sites) = self.build_with_compiler_data(false)?.into_parts();
        partition_native_image(full, &BTreeMap::new(), certificates, sites)
    }

    pub fn build_native(self) -> Result<NativeDataImage, DataImageError> {
        let placements = self
            .compiler_data
            .iter()
            .flat_map(|capture| &capture.roots)
            .map(|root| {
                (root.symbol.clone(), CompilerPlacement {
                    logical_size: root.logical_size,
                    placement: root.placement.clone(),
                    source: root.source,
                    storage: match &root.backing {
                        CompilerCaptureBacking::Addressable(_) => {
                            CompilerPlacementStorage::Addressable
                        },
                        CompilerCaptureBacking::Bytes(bytes) => {
                            CompilerPlacementStorage::Bytes(bytes.len())
                        },
                    },
                })
            })
            .collect::<BTreeMap<_, _>>();
        let (full, certificates, sites) = self.build_with_compiler_data(true)?.into_parts();
        partition_native_image(full, &placements, certificates, sites)
    }
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{
        DataImageAllocationOrigin, DataImageRelocationTarget, NativeDataFlags,
    };

    use super::*;

    fn allocation(symbol: &str, offset: u64, size: u64) -> DataImageAllocation {
        DataImageAllocation {
            carrier: None,
            symbol: symbol.into(),
            offset,
            size,
            align: 8,
            origin: DataImageAllocationOrigin::ImageOwned,
        }
    }

    fn root(symbol: &str, ty: u32, offset: u64) -> DataImageRoot {
        DataImageRoot {
            one_past: false,
            symbol: symbol.into(),
            ty: TypeId(ty),
            offset,
        }
    }

    fn relocation(offset: u64, target: &str, addend: i64) -> DataImageRelocation {
        DataImageRelocation {
            offset,
            target: DataImageRelocationTarget::Allocation(target.into()),
            addend,
            callable: None,
            callable_signature: None,
        }
    }

    #[test]
    fn partition_reuses_tight_storage_but_clears_dirty_padding() {
        let full = DataImage {
            bytes: vec![1, 7, 0, 0, 0, 0, 0, 0, 2],
            allocations: vec![allocation("a", 0, 1), allocation("b", 8, 1)],
            roots: vec![root("b", 1, 8)],
            relocations: vec![],
        };
        let storage = full.bytes.as_ptr();
        let image =
            partition_native_image(full, &BTreeMap::new(), BTreeMap::new(), BTreeMap::new())
                .unwrap()
                .image
                .unwrap();
        assert_eq!(image.bytes, [1, 0, 0, 0, 0, 0, 0, 0, 2]);
        assert_eq!(image.bytes.as_ptr(), storage);
    }

    #[test]
    fn partition_preserves_interior_phase_and_end_root_owner() {
        let mut backing = allocation("raw", 32, 96);
        backing.align = 16;
        backing.carrier = Some((64, 32));
        let mut end = root("end", 1, 128);
        end.one_past = true;
        let full = DataImage {
            bytes: vec![1; 144],
            roots: vec![end, root("view", 2, 64)],
            allocations: vec![
                allocation("head", 0, 16),
                backing,
                allocation("tail", 128, 16),
            ],
            relocations: vec![relocation(40, "raw", 32)],
        };
        let mut placements = BTreeMap::new();
        for head in [true, false] {
            let (image, ..) =
                partition_native_image(full.clone(), &placements, BTreeMap::new(), BTreeMap::new())
                    .unwrap()
                    .into_parts();
            let image = image.unwrap();
            let raw = &image.allocations[usize::from(head)];
            assert_eq!(
                (raw.offset, raw.size, raw.align, raw.carrier_alignment()),
                (32, 96, 16, 64)
            );
            assert_eq!(image.roots.len(), 2);
            assert_eq!((image.roots[0].offset, image.roots[1].offset), (128, 64));
            assert_eq!(image.relocations, [relocation(40, "raw", 32)]);
            for name in ["head", "tail"] {
                placements.insert(name.into(), CompilerPlacement {
                    logical_size: 16,
                    placement: NativeDataPlacement::ReadOnly,
                    source: None,
                    storage: CompilerPlacementStorage::Addressable,
                });
            }
        }
    }

    #[test]
    fn standalone_compiler_global_requires_zero_carrier_residue() {
        let mut full = DataImage {
            bytes: vec![1; 32],
            roots: Vec::new(),
            allocations: vec![allocation("global", 0, 16)],
            relocations: Vec::new(),
        };
        let placements = BTreeMap::from([("global".into(), CompilerPlacement {
            logical_size: 16,
            placement: NativeDataPlacement::ReadOnly,
            source: None,
            storage: CompilerPlacementStorage::Addressable,
        })]);
        full.allocations[0].carrier = Some((64, 0));
        let (_, globals, _) =
            partition_native_image(full.clone(), &placements, BTreeMap::new(), BTreeMap::new())
                .unwrap()
                .into_parts();
        assert_eq!(globals["global"].alignment, 64);
        full.allocations[0].offset = 16;
        full.allocations[0].carrier = Some((64, 16));
        full.validate_structure(8).unwrap();
        assert!(matches!(
            partition_native_image(full, &placements, BTreeMap::new(), BTreeMap::new()),
            Err(DataImageError::InvalidValue { .. })
        ));
    }

    #[test]
    fn empty_compiler_bytes_keep_their_original_extent() {
        let full = DataImage {
            bytes: vec![0],
            roots: Vec::new(),
            allocations: vec![DataImageAllocation {
                carrier: None,
                symbol: "empty".into(),
                offset: 0,
                size: 1,
                align: 1,
                origin: DataImageAllocationOrigin::ImageOwned,
            }],
            relocations: Vec::new(),
        };
        let placements = BTreeMap::from([("empty".into(), CompilerPlacement {
            logical_size: 0,
            placement: NativeDataPlacement::ReadOnly,
            source: None,
            storage: CompilerPlacementStorage::Bytes(0),
        })]);
        let (image, globals, order) =
            partition_native_image(full, &placements, BTreeMap::new(), BTreeMap::new())
                .unwrap()
                .into_parts();
        assert!(image.is_none());
        assert!(globals["empty"].bytes.is_empty());
        assert_eq!(globals["empty"].logical_size, 0);
        assert!(order.is_empty());
    }

    #[test]
    fn native_image_partition_preserves_interleaved_extents_and_entry_order() {
        let mut bytes = vec![0xDD; 96];
        bytes[0..16].fill(0xA1);
        bytes[24..48].fill(0xB2);
        bytes[56..72].fill(0xC3);
        bytes[80..96].fill(0xD4);
        let full = DataImage {
            bytes,
            allocations: vec![
                allocation("compiler_a", 0, 16),
                allocation("ordinary_a", 24, 24),
                allocation("empty", 56, 0),
                allocation("compiler_b", 56, 16),
                allocation("ordinary_b", 80, 16),
            ],
            roots: vec![
                root("ordinary_b", 5, 80),
                root("ordinary_a_interior", 4, 32),
                root("ordinary_a", 3, 24),
                root("compiler_b", 2, 56),
                root("compiler_a", 1, 0),
            ],
            relocations: vec![
                relocation(88, "compiler_a", -2),
                relocation(64, "ordinary_b", 3),
                relocation(40, "compiler_b", 1),
                relocation(24, "compiler_a", 2),
                relocation(8, "ordinary_a", 5),
            ],
        };
        let placements = BTreeMap::from([
            ("compiler_a".into(), CompilerPlacement {
                logical_size: 16,
                placement: NativeDataPlacement::ReadOnly,
                source: None,
                storage: CompilerPlacementStorage::Addressable,
            }),
            ("compiler_b".into(), CompilerPlacement {
                logical_size: 16,
                placement: NativeDataPlacement::Segment {
                    name: ".custom".into(),
                    section: jai_semantic_model::NativeSection::FileBacked(
                        NativeDataFlags::Writable,
                    ),
                },
                source: None,
                storage: CompilerPlacementStorage::Addressable,
            }),
        ]);

        let partitioned =
            partition_native_image(full, &placements, BTreeMap::new(), BTreeMap::new()).unwrap();
        assert_eq!(
            partitioned
                .relocations()
                .map(|(_, relocation)| relocation.target.clone())
                .collect::<Vec<_>>(),
            [
                DataImageRelocationTarget::Allocation("compiler_a".into()),
                DataImageRelocationTarget::Allocation("ordinary_b".into()),
                DataImageRelocationTarget::Allocation("compiler_b".into()),
                DataImageRelocationTarget::Allocation("compiler_a".into()),
                DataImageRelocationTarget::Allocation("ordinary_a".into()),
            ]
        );
        let (image, globals, _) = partitioned.into_parts();
        let image = image.unwrap();
        assert_eq!(image.bytes, [vec![0xB2; 24], vec![0xD4; 16]].concat());
        assert_eq!(
            image
                .allocations
                .iter()
                .map(|allocation| (
                    allocation.symbol.as_str(),
                    allocation.offset,
                    allocation.size,
                    allocation.align,
                    allocation.origin,
                ))
                .collect::<Vec<_>>(),
            [
                (
                    "ordinary_a",
                    0,
                    24,
                    8,
                    DataImageAllocationOrigin::ImageOwned
                ),
                ("empty", 24, 0, 8, DataImageAllocationOrigin::ImageOwned),
                (
                    "ordinary_b",
                    24,
                    16,
                    8,
                    DataImageAllocationOrigin::ImageOwned
                ),
            ]
        );
        assert_eq!(
            image
                .roots
                .iter()
                .map(|root| (root.symbol.as_str(), root.ty, root.offset))
                .collect::<Vec<_>>(),
            [
                ("ordinary_b", TypeId(5), 24),
                ("ordinary_a_interior", TypeId(4), 8),
                ("ordinary_a", TypeId(3), 0),
            ]
        );
        assert_eq!(
            image
                .relocations
                .iter()
                .map(|relocation| (
                    relocation.offset,
                    relocation.target.clone(),
                    relocation.addend,
                ))
                .collect::<Vec<_>>(),
            [
                (
                    32,
                    DataImageRelocationTarget::Allocation("compiler_a".into()),
                    -2,
                ),
                (
                    16,
                    DataImageRelocationTarget::Allocation("compiler_b".into()),
                    1,
                ),
                (
                    0,
                    DataImageRelocationTarget::Allocation("compiler_a".into()),
                    2,
                ),
            ]
        );
        assert_eq!(globals["compiler_a"].bytes, [0xA1; 16]);
        assert_eq!(globals["compiler_a"].logical_size, 16);
        assert_eq!(globals["compiler_a"].alignment, 8);
        assert_eq!(
            globals["compiler_a"].placement,
            NativeDataPlacement::ReadOnly
        );
        assert_eq!(globals["compiler_a"].relocations, [relocation(
            8,
            "ordinary_a",
            5
        )]);
        assert_eq!(globals["compiler_b"].bytes, [0xC3; 16]);
        assert_eq!(globals["compiler_b"].logical_size, 16);
        assert_eq!(globals["compiler_b"].alignment, 8);
        assert_eq!(globals["compiler_b"].relocations, [relocation(
            8,
            "ordinary_b",
            3
        )]);
        assert_eq!(
            globals["compiler_b"].placement,
            NativeDataPlacement::Segment {
                name: ".custom".into(),
                section: jai_semantic_model::NativeSection::FileBacked(NativeDataFlags::Writable),
            }
        );
    }
}
