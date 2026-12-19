use crate::{TargetSpec, TypeId};

mod projection;

pub use projection::{
    CodeOutputContext, CodeOutputContextIdentity, CodeOutputProjectionError,
    ExportedAllocationReference, OutputProjectionBuilder, OutputReference,
    PreparedAllocationProjection, ValueProjectionError,
};

/// Target data-image bytes and the symbolic allocations/roots that give those
/// bytes their ABI-visible identity. VM serialization and native backends share
/// this description so layout and relocation metadata cannot drift by crate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataImageRoot {
    pub symbol: String,
    pub ty: TypeId,
    pub offset: u64,
    /// A zero-length root can point to the end of one allocation and
    /// coincide with the start of another. Its owner is the former.
    pub one_past: bool,
}

impl DataImageRoot {
    /// Byte identifying the owner even across repacking or a carrier split.
    pub fn anchor(&self) -> Option<u64> {
        self.offset.checked_sub(u64::from(self.one_past))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataImageAllocation {
    pub symbol: String,
    pub offset: u64,
    pub size: u64,
    pub align: u64,
    /// Stronger (power-of-two modulus, base residue) required by interior
    /// views. This does not change base alignment, extent or ownership.
    pub carrier: Option<(u64, u64)>,
    pub origin: DataImageAllocationOrigin,
}

impl DataImageAllocation {
    pub fn carrier_alignment(&self) -> u64 {
        self.carrier.map_or(self.align, |(alignment, _)| alignment)
    }

    /// Earliest legal offset at or after cursor in a suitably aligned carrier.
    pub fn place_after(&self, cursor: u64) -> Option<u64> {
        let (alignment, residue) = self.carrier.unwrap_or((self.align, 0));
        if !self.align.is_power_of_two()
            || !alignment.is_power_of_two()
            || (self.carrier.is_some() && alignment <= self.align)
            || residue >= alignment
            || !residue.is_multiple_of(self.align)
        {
            return None;
        }
        cursor.checked_add(residue.wrapping_sub(cursor) & (alignment - 1))
    }
}

/// Provenance of the allocation captured by the image producer. A
/// native emission label does not establish allocator ownership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataImageAllocationOrigin {
    ImageOwned,
    Borrowed,
    DefaultIssued,
    CustomOwned,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataImageRelocationTarget {
    Allocation(String),
    Function(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataImageRelocation {
    pub offset: u64,
    pub target: DataImageRelocationTarget,
    pub addend: i64,
    pub callable: Option<crate::ExecutableCallableIdentity>,
    pub callable_signature: Option<TypeId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataImage {
    pub bytes: Vec<u8>,
    pub roots: Vec<DataImageRoot>,
    pub allocations: Vec<DataImageAllocation>,
    pub relocations: Vec<DataImageRelocation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NativeDataFlags {
    ReadOnly,
    Writable,
    Executable,
}

/// Stock ELF LLD 23.1.0/23.1.5 fold these subsection families, but not
/// similarly spelled siblings. Object and archive names are unaffected. For
/// a default final link only, a folded name needs a literal output-name token;
/// LLD's script lexer has no escape for a double quote inside that token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElfSectionPlacement {
    Orphan,
    ExactRule,
    Unsupported,
}

fn section_family(name: &str, base: &str) -> bool {
    name.strip_prefix(base)
        .is_some_and(|tail| tail.is_empty() || tail.starts_with('.'))
}

impl ElfSectionPlacement {
    pub fn for_default_link(name: &str, access: NativeDataFlags) -> Self {
        // Stock Linux LLD 23.1.5: canonical callback arrays acquire loader
        // roles regardless of input type. Other special writable *output*
        // names enter GNU_RELRO. Neither applies to the whole prefix: exact
        // .init_array.custom and .data.rel.ro.custom remain ordinary bytes.
        if matches!(
            name,
            ".init"
                | ".fini"
                | ".init_array"
                | ".fini_array"
                | ".preinit_array"
                | ".got"
                | ".dynamic"
                | ".relro_padding"
                | ".eh_frame"
                | ".note.GNU-stack"
        ) || access == NativeDataFlags::Writable
            && matches!(
                name,
                ".data.rel.ro" | ".bss.rel.ro" | ".ctors" | ".dtors" | ".jcr" | ".toc"
            )
        {
            return Self::Unsupported;
        }

        // Match the most specific family first (.data.rel.ro is already its
        // own output section; .data.rel.ro.suffix is not).
        let prefix = [
            ".text",
            ".ltext",
            ".data.rel.ro",
            ".data",
            ".rodata",
            ".bss.rel.ro",
            ".bss",
            ".ldata",
            ".lrodata",
            ".lbss",
            ".gcc_except_table",
            ".init_array",
            ".fini_array",
            ".tbss",
            ".tdata",
            ".ARM.exidx",
            ".ARM.extab",
            ".ctors",
            ".dtors",
            ".sbss",
            ".sdata",
            ".srodata",
            ".gnu.build.attributes",
        ]
        .into_iter()
        .find(|p| section_family(name, p));
        if name != "COMMON" && !prefix.is_some_and(|p| p != name) {
            Self::Orphan
        } else if name.contains('"') {
            Self::Unsupported
        } else {
            Self::ExactRule
        }
    }
}

/// How the native emitter can retain storage with exact name and access.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeSectionEmission {
    IrGlobal,
    ElfAssembly,
    CoffAssembly,
    MachOZeroFill,
}

/// MC retains backslashes literally inside its quoted section-name token.
/// A raw quote, newline or escaped closing delimiter changes tokenization.
pub fn elf_section_token_is_literal(name: &str) -> bool {
    let mut escaped = false;
    if name.is_empty() {
        return false;
    }
    for byte in name.bytes() {
        if matches!(byte, 0 | b'\n' | b'\r') || (byte == b'"' && !escaped) {
            return false;
        }
        escaped = byte == b'\\' && !escaped;
    }
    !escaped
}

impl NativeDataFlags {
    /// Mach-O applies access to the containing segment, not individual sections.
    pub fn macho_segment(self) -> &'static str {
        match self {
            Self::ReadOnly => "__DATA_CONST",
            Self::Writable => "__DATA",
            Self::Executable => "__TEXT",
        }
    }

    /// Object capability only. The output/link policy separately decides what
    /// can be promised for a default final image.
    pub fn supports_section(self, name: &str, format: crate::ObjectFormat) -> bool {
        self.section_emission(name, format).is_some()
    }

    pub fn section_emission(
        self,
        name: &str,
        format: crate::ObjectFormat,
    ) -> Option<NativeSectionEmission> {
        NativeSection::FileBacked(self).section_emission(name, format)
    }
}

impl NativeSection {
    pub fn section_emission(
        self,
        name: &str,
        format: crate::ObjectFormat,
    ) -> Option<NativeSectionEmission> {
        use NativeSectionEmission::{ElfAssembly, IrGlobal};
        let flags = self.flags();
        let zero = self.is_zero_fill();
        if zero && flags != NativeDataFlags::Writable {
            return None;
        }
        if name.is_empty() || name.contains('\0') {
            return None;
        }
        // Assembly and Mach-O section specifiers require one literal token.
        let literal = || {
            name.bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
        };
        match format {
            crate::ObjectFormat::MachO => {
                // Leave Apple's reserved section namespace to the platform.
                return (name.len() <= 16 && !name.starts_with("__") && literal()).then_some(
                    if zero {
                        NativeSectionEmission::MachOZeroFill
                    } else {
                        IrGlobal
                    },
                );
            },
            crate::ObjectFormat::Wasm => return None,
            crate::ObjectFormat::Coff => {
                // PE merges every $-suffix into the allocator's slot range.
                if jai_runtime_abi::snapshot::is_coff_block_section(name) {
                    return None;
                }
                return if zero || flags == NativeDataFlags::Executable {
                    literal().then_some(NativeSectionEmission::CoffAssembly)
                } else {
                    Some(IrGlobal)
                };
            },
            crate::ObjectFormat::Elf => (),
        }
        let family = |base| section_family(name, base);
        let array = [".init_array", ".preinit_array", ".fini_array"]
            .into_iter()
            .any(family);
        if family(".tdata") || family(".tbss") || name == ".text" {
            // TLS flags are implicit on both routes; even an ordinary object
            // containing code would have a second, incompatible .text section.
            return None;
        }
        if flags == NativeDataFlags::Writable {
            if matches!(
                name,
                ".llvmbc"
                    | ".llvmcmd"
                    | "__llvm_covmap"
                    | "__llvm_covfun"
                    | "__llvm_covdata"
                    | "__llvm_covnames"
            ) {
                // Typed IR loses ALLOC. Scoped MC can express an explicit
                // allocated NOBITS section without inventing file contents.
                return zero.then_some(ElfAssembly);
            }
            // LLVM 20/21 silently ignore !elf_section_properties. Preserve
            // the usual IR route (including names not spellable in MC) unless
            // its name-based defaults would change the type or mark it TLS.
            let linkonce = name
                .strip_prefix(".gnu.linkonce.")
                .or_else(|| name.strip_prefix(".llvm.linkonce."));
            let special = array
                || !zero && (family(".bss") || family(".sbss"))
                || name.starts_with(".note")
                || family(".llvm.offloading")
                || name == ".llvm.lto"
                || linkonce.is_some_and(|tail| {
                    tail.starts_with("td.")
                        || tail.starts_with("tb.")
                        || (!zero && (tail.starts_with("b.") || tail.starts_with("sb.")))
                });
            if !special {
                return Some(IrGlobal);
            }
        } else if array
            || family(".data")
            || family(".bss")
            || name == ".data1"
            || matches!(
                name,
                ".rodata" | ".eh_frame" | ".gcc_except_table" | ".debug_info"
            )
            || flags == NativeDataFlags::ReadOnly
                && (family(".text") || matches!(name, ".init" | ".fini"))
        {
            // MC adds conventional flags to (rather than replacing them with)
            // the requested R/RX flags; pre-created sections also reject RETAIN.
            return None;
        }
        elf_section_token_is_literal(name).then_some(ElfAssembly)
    }
}

/// Section backing is independent of page permissions. Zero-fill has a virtual
/// extent but no initialized file payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeSection {
    FileBacked(NativeDataFlags),
    ZeroFill(NativeDataFlags),
}

impl NativeSection {
    pub fn flags(self) -> NativeDataFlags {
        match self {
            Self::FileBacked(flags) | Self::ZeroFill(flags) => flags,
        }
    }
    pub fn is_zero_fill(self) -> bool {
        matches!(self, Self::ZeroFill(_))
    }
    pub fn supports_section(self, name: &str, format: crate::ObjectFormat) -> bool {
        self.section_emission(name, format).is_some()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeDataPlacement {
    ReadOnly,
    Writable,
    Segment {
        name: String,
        section: NativeSection,
    },
}

impl NativeDataPlacement {
    pub fn flags(&self) -> NativeDataFlags {
        self.section().flags()
    }
    pub fn section(&self) -> NativeSection {
        match self {
            Self::ReadOnly => NativeSection::FileBacked(NativeDataFlags::ReadOnly),
            Self::Writable => NativeSection::FileBacked(NativeDataFlags::Writable),
            Self::Segment { section, .. } => *section,
        }
    }

    pub fn segment_name(&self) -> Option<&str> {
        match self {
            Self::Segment { name, .. } => Some(name),
            Self::ReadOnly | Self::Writable => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeCompilerGlobal {
    pub source: Option<jai_base::SourceAnchor>,
    pub logical_size: u64,
    pub alignment: u64,
    pub bytes: Vec<u8>,
    pub relocations: Vec<DataImageRelocation>,
    pub placement: NativeDataPlacement,
}

impl NativeCompilerGlobal {
    /// Place the next allocation in a zero-fill carrier. Even an empty view
    /// owns an address; an entirely empty section has no allocations at all.
    pub fn zero_fill_range(&self, cursor: u64) -> Option<std::ops::Range<u64>> {
        if !self.alignment.is_power_of_two() {
            return None;
        }
        let start = cursor.checked_next_multiple_of(self.alignment)?;
        Some(start..start.checked_add(self.logical_size.max(1))?)
    }
}

/// Checked logical storage, independent of the physical carriers selected by
/// a backend. Reusing an existing binding does not require relocating its bytes.
pub struct DataImageIndex<'a> {
    image: &'a DataImage,
    allocations: jai_base::HashMap<&'a str, &'a DataImageAllocation>,
    roots: jai_base::HashMap<&'a str, (&'a DataImageRoot, Option<&'a DataImageAllocation>)>,
    spans: Vec<&'a DataImageAllocation>,
}

impl<'a> DataImageIndex<'a> {
    pub fn image(&self) -> &'a DataImage {
        self.image
    }

    pub fn allocation(&self, symbol: &str) -> Option<&'a DataImageAllocation> {
        self.allocations.get(symbol).copied()
    }

    pub fn root_offset(&self, symbol: &str) -> Option<u64> {
        self.root(symbol).map(|root| root.offset)
    }

    pub fn root(&self, symbol: &str) -> Option<&'a DataImageRoot> {
        self.roots.get(symbol).map(|&(root, _)| root)
    }

    /// The owner of a root, not necessarily the allocation at its address.
    /// Flat images without allocation declarations have no such owner.
    pub fn root_allocation(&self, symbol: &str) -> Option<&'a DataImageAllocation> {
        self.roots.get(symbol)?.1
    }

    /// Nonempty, disjoint allocations in increasing offset order.
    pub fn spans(&self) -> &[&'a DataImageAllocation] {
        &self.spans
    }

    /// Allocation containing all bytes in a nonempty field, or none for
    /// padding and for fields straddling a boundary.
    pub fn allocation_containing(&self, offset: u64, size: u64) -> Option<&'a DataImageAllocation> {
        let next = self.spans.partition_point(|a| a.offset <= offset);
        let allocation = *self.spans.get(next.checked_sub(1)?)?;
        (size != 0 && offset.checked_add(size)? <= allocation.offset + allocation.size)
            .then_some(allocation)
    }
}

impl DataImage {
    /// Plan the retained image and its default-allocator ownership records.
    ///
    /// The image continues to own its bytes and relocations; the returned
    /// records use offsets into those bytes and are ordered by offset.
    pub fn retained_snapshot(
        &self,
        target: &TargetSpec,
    ) -> Result<RetainedSnapshot<'_>, jai_runtime_abi::snapshot::FormatError> {
        use jai_runtime_abi::snapshot::{FormatError, Row};
        let mut rows = Vec::new();
        let mut alignment = 8;
        let mut hasher = blake3::Hasher::new();
        hasher.update(&(target.name().len() as u64).to_le_bytes());
        hasher.update(target.name().as_bytes());
        hasher.update(&(self.bytes.len() as u64).to_le_bytes());
        hasher.update(&self.bytes);
        hasher.update(&(self.allocations.len() as u64).to_le_bytes());
        let mut allocations = self.allocations.iter().collect::<Vec<_>>();
        allocations.sort_by(|left, right| {
            left.offset
                .cmp(&right.offset)
                .then_with(|| left.symbol.cmp(&right.symbol))
        });
        for allocation in allocations {
            if allocation.place_after(allocation.offset) != Some(allocation.offset) {
                return Err(FormatError::Alignment);
            }
            alignment = alignment.max(allocation.carrier_alignment());
            hasher.update(&(allocation.symbol.len() as u64).to_le_bytes());
            hasher.update(allocation.symbol.as_bytes());
            hasher.update(&allocation.offset.to_le_bytes());
            hasher.update(&allocation.size.to_le_bytes());
            hasher.update(&allocation.align.to_le_bytes());
            // Offset already encodes the validated residue.
            hasher.update(&allocation.carrier_alignment().to_le_bytes());
            hasher.update(&[match allocation.origin {
                DataImageAllocationOrigin::ImageOwned => 0,
                DataImageAllocationOrigin::Borrowed => 1,
                DataImageAllocationOrigin::DefaultIssued => 2,
                DataImageAllocationOrigin::CustomOwned => 3,
            }]);
            if allocation.origin == DataImageAllocationOrigin::DefaultIssued {
                rows.push(Row::new(
                    allocation.offset,
                    allocation.size,
                    self.bytes.len() as u64,
                )?);
            }
        }
        hasher.update(&(self.roots.len() as u64).to_le_bytes());
        let mut roots = self.roots.iter().collect::<Vec<_>>();
        roots.sort_by(|left, right| {
            left.symbol
                .cmp(&right.symbol)
                .then(left.offset.cmp(&right.offset))
        });
        for root in roots {
            hasher.update(&(root.symbol.len() as u64).to_le_bytes());
            hasher.update(root.symbol.as_bytes());
            hasher.update(&root.offset.to_le_bytes());
            hasher.update(&[u8::from(root.one_past)]);
        }
        hasher.update(&(self.relocations.len() as u64).to_le_bytes());
        let mut relocations = self.relocations.iter().collect::<Vec<_>>();
        relocations.sort_by_key(|relocation| relocation.offset);
        for relocation in relocations {
            hasher.update(&relocation.offset.to_le_bytes());
            let (kind, symbol) = match &relocation.target {
                DataImageRelocationTarget::Allocation(symbol) => (0, symbol),
                DataImageRelocationTarget::Function(symbol) => (1, symbol),
            };
            hasher.update(&[kind]);
            hasher.update(&(symbol.len() as u64).to_le_bytes());
            hasher.update(symbol.as_bytes());
            hasher.update(&relocation.addend.to_le_bytes());
        }
        // Rows are a subsequence of the allocations already sorted by offset.
        Ok(RetainedSnapshot {
            image: self,
            rows,
            fingerprint: *hasher.finalize().as_bytes(),
            alignment,
        })
    }

    pub fn native_snapshot(
        &self,
        target: &TargetSpec,
    ) -> Result<NativeSnapshot, jai_runtime_abi::snapshot::FormatError> {
        let snapshot = self.retained_snapshot(target)?;
        let layout = jai_runtime_abi::snapshot::PhysicalLayout::new(
            snapshot.image.bytes.len() as u64,
            snapshot.alignment,
            snapshot.rows.len() as u64,
        )?;
        Ok(NativeSnapshot {
            layout,
            rows: snapshot.rows,
            fingerprint: snapshot.fingerprint,
        })
    }

    /// Validate the format-independent structure shared by all native backends.
    ///
    /// Type layout and callable ownership are validated by the certified
    /// executable that consumes this image.
    pub fn validate_structure(&self, pointer_size: u64) -> Result<(), String> {
        self.validate_structure_with_bound_allocations(pointer_size, |_| false)
    }

    /// A receiving storage owner may bind a symbol already admitted there.
    /// Native sealing closes references over separately placed compiler data.
    pub fn validate_structure_with_bound_allocations(
        &self,
        pointer_size: u64,
        allocation_bound: impl Fn(&str) -> bool,
    ) -> Result<(), String> {
        self.validated_allocations(pointer_size, allocation_bound)
            .map(drop)
    }

    /// Validate structure and retain the symbol index for subsequent layout and
    /// relocation checks. Root names can alias interiors and need not be keys.
    pub fn validated_allocations(
        &self,
        pointer_size: u64,
        allocation_bound: impl Fn(&str) -> bool,
    ) -> Result<jai_base::HashMap<&str, &DataImageAllocation>, String> {
        let index = self.storage_index()?;
        index.checked_relocations(pointer_size, allocation_bound)?;
        Ok(index.allocations)
    }

    /// Index allocations and resolve root ownership. Before materializing new
    /// contents, also check [`DataImageIndex::checked_relocations`].
    pub fn storage_index(&self) -> Result<DataImageIndex<'_>, String> {
        let byte_len = u64::try_from(self.bytes.len())
            .map_err(|_| "data image byte length does not fit target offsets")?;
        let mut allocations =
            jai_base::HashMap::with_capacity_and_hasher(self.allocations.len(), Default::default());
        let mut empty_offsets = jai_base::HashMap::default();
        let mut spans = Vec::with_capacity(self.allocations.len());
        for allocation in &self.allocations {
            if allocation.align == 0 || !allocation.align.is_power_of_two() {
                return Err(format!(
                    "allocation `{}` has invalid alignment {}",
                    allocation.symbol, allocation.align
                ));
            }
            if allocation.place_after(allocation.offset) != Some(allocation.offset) {
                return Err(format!(
                    "allocation `{}` is not aligned to its required placement",
                    allocation.symbol
                ));
            }
            let end = allocation
                .offset
                .checked_add(allocation.size)
                .ok_or_else(|| format!("allocation `{}` extent overflows", allocation.symbol))?;
            if end > byte_len {
                return Err(format!(
                    "allocation `{}` extends beyond the data image",
                    allocation.symbol
                ));
            }
            if allocations
                .insert(allocation.symbol.as_str(), allocation)
                .is_some()
            {
                return Err(format!(
                    "data image allocation `{}` is duplicated",
                    allocation.symbol
                ));
            }
            if allocation.size != 0 {
                spans.push(allocation);
            } else {
                empty_offsets
                    .entry(allocation.offset)
                    .and_modify(|owner| *owner = None)
                    .or_insert(Some(allocation));
            }
        }
        // Preserve input order for diagnostics on identical invalid spans.
        spans.sort_by_key(|a| (a.offset, a.size));
        for pair in spans.windows(2) {
            if pair[1].offset < pair[0].offset + pair[0].size {
                return Err(format!(
                    "data image allocations `{}` and `{}` overlap",
                    pair[0].symbol, pair[1].symbol
                ));
            }
        }

        let mut index = DataImageIndex {
            image: self,
            allocations,
            roots: jai_base::HashMap::with_capacity_and_hasher(
                self.roots.len(),
                Default::default(),
            ),
            spans,
        };
        for root in &self.roots {
            // A name shared with an allocation names its exact base, including
            // when several empty objects occupy the same address. Other names
            // select by byte or, failing that, an unambiguous empty allocation.
            let owner = if let Some(allocation) = index.allocation(&root.symbol) {
                if root.one_past || root.offset != allocation.offset {
                    return Err(format!(
                        "data image root `{}` conflicts with its allocation base",
                        root.symbol
                    ));
                }
                Some(allocation)
            } else if root.one_past {
                Some(
                    root.anchor()
                        .and_then(|byte| index.allocation_containing(byte, 1))
                        .filter(|a| a.offset + a.size == root.offset)
                        .ok_or_else(|| {
                            format!(
                                "data image root `{}` has no preceding allocation",
                                root.symbol
                            )
                        })?,
                )
            } else if index.allocations.is_empty() {
                None
            } else if let Some(span) = index.allocation_containing(root.offset, 1) {
                Some(span)
            } else {
                match empty_offsets.get(&root.offset) {
                    Some(None) => {
                        return Err(format!(
                            "data image root `{}` has ambiguous empty storage",
                            root.symbol
                        ));
                    },
                    Some(&owner) => owner,
                    None => None,
                }
            };
            if root.offset > byte_len || owner.is_none() && !index.allocations.is_empty() {
                return Err(format!(
                    "data image root `{}` is outside allocated image bytes",
                    root.symbol
                ));
            }
            if index
                .roots
                .insert(root.symbol.as_str(), (root, owner))
                .is_some()
            {
                return Err(format!("data image root `{}` is duplicated", root.symbol));
            }
        }
        Ok(index)
    }
}

impl DataImageIndex<'_> {
    /// Validate relocation extents and bindings. Return disjoint pointer-width
    /// slots in increasing offset order, not binding order.
    pub fn checked_relocations(
        &self,
        pointer_size: u64,
        mut allocation_bound: impl FnMut(&str) -> bool,
    ) -> Result<Vec<u64>, String> {
        if pointer_size == 0 {
            return Err("target pointer size is zero".into());
        }
        let byte_len = self.image.bytes.len() as u64;
        let mut relocations = Vec::with_capacity(self.image.relocations.len());
        for relocation in &self.image.relocations {
            let end = relocation
                .offset
                .checked_add(pointer_size)
                .ok_or_else(|| "data image relocation extent overflows".to_owned())?;
            if end > byte_len {
                return Err(format!(
                    "data image relocation at {} extends beyond the image",
                    relocation.offset
                ));
            }
            if let DataImageRelocationTarget::Allocation(symbol) = &relocation.target
                && !self.allocations.contains_key(symbol.as_str())
                && !allocation_bound(symbol)
            {
                return Err(format!(
                    "data image relocation at {} names missing allocation `{symbol}`",
                    relocation.offset
                ));
            }
            relocations.push(relocation.offset);
        }
        relocations.sort_unstable();
        for pair in relocations.windows(2) {
            if pair[1] < pair[0] + pointer_size {
                return Err(format!(
                    "data image relocations at {} and {} overlap",
                    pair[0], pair[1]
                ));
            }
        }
        Ok(relocations)
    }
}

/// Format-neutral retained payload and default-allocator ownership records.
///
/// This is an emission recipe, not proof of source identity or lifetime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedSnapshot<'a> {
    /// Payload bytes, roots, and symbolic relocations retained by the caller.
    pub image: &'a DataImage,
    /// Default-issued allocation offsets and extents, sorted by offset.
    pub rows: Vec<jai_runtime_abi::snapshot::Row>,
    /// Identity of the target, payload, allocations, roots, and relocations.
    pub fingerprint: [u8; 32],
    /// Minimum required alignment of the emitted payload in bytes.
    pub alignment: u64,
}

/// An ELF emission recipe, not proof of an allocation's source identity or lifetime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeSnapshot {
    pub layout: jai_runtime_abi::snapshot::PhysicalLayout,
    pub rows: Vec<jai_runtime_abi::snapshot::Row>,
    pub fingerprint: [u8; 32],
}

impl NativeSnapshot {
    pub fn requirement(&self) -> Option<jai_runtime_abi::snapshot::Requirement> {
        (self.layout.fragment_count() != 0).then_some(jai_runtime_abi::snapshot::Requirement {
            fingerprint: self.fingerprint,
            fragment_count: self.layout.fragment_count(),
            logical_bytes: self.layout.logical_bytes(),
            physical_bytes: self.layout.physical_bytes(),
        })
    }

    pub fn fragment_rows(&self, index: u32) -> Option<&[jai_runtime_abi::snapshot::Row]> {
        use jai_runtime_abi::snapshot::MAX_ROWS_PER_FRAGMENT;
        if index >= self.layout.fragment_count() {
            return None;
        }
        let start = usize::try_from(u64::from(index) * u64::from(MAX_ROWS_PER_FRAGMENT)).ok()?;
        let end = start
            .saturating_add(MAX_ROWS_PER_FRAGMENT as usize)
            .min(self.rows.len());
        self.rows.get(start..end)
    }

    pub fn descriptor(&self, index: u32) -> Option<jai_runtime_abi::snapshot::ProducerDescriptor> {
        use jai_runtime_abi::snapshot::{DescriptorBuilder, retirement_bytes};
        let count = u32::try_from(self.fragment_rows(index)?.len()).ok()?;
        DescriptorBuilder::new(
            index,
            self.layout.fragment_count(),
            count,
            self.fingerprint,
            self.layout.logical_bytes(),
            self.layout.physical_bytes(),
            retirement_bytes(count),
        )
        .build()
        .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_segment_names_cannot_join_an_allocator_directory() {
        use crate::ObjectFormat::{Coff, MachO};
        let flags = NativeDataFlags::ReadOnly;
        for name in [".jaib1", ".jaib1$A", ".jaib1$M", ".jaib1$Z"] {
            assert!(!flags.supports_section(name, Coff));
        }
        assert!(flags.supports_section(".jaib12", Coff));
        assert!(!flags.supports_section("__jai_blocks1", MachO));
        assert!(flags.supports_section("blocks", MachO));
    }

    fn image() -> DataImage {
        DataImage {
            bytes: vec![0; 24],
            roots: vec![DataImageRoot {
                one_past: false,
                symbol: "root".into(),
                ty: TypeId(1),
                offset: 0,
            }],
            allocations: vec![DataImageAllocation {
                carrier: None,
                origin: DataImageAllocationOrigin::ImageOwned,
                symbol: "root".into(),
                offset: 0,
                size: 24,
                align: 8,
            }],
            relocations: vec![DataImageRelocation {
                offset: 8,
                target: DataImageRelocationTarget::Function("callee".into()),
                addend: 0,
                callable: Some(crate::ExecutableCallableIdentity {
                    origin: crate::ExecutableCallableOrigin::Declaration {
                        provider: crate::ExecutableProviderDeclaration {
                            source: crate::ExecutableSourceIdentity {
                                owner: jai_base::SourceOwnerIdentity::Instance(
                                    jai_base::InstanceSourceOwner {
                                        unit: jai_base::UnitId(1),
                                        instance: jai_base::UnitInstanceFingerprint([1; 32]),
                                    },
                                ),
                                revision: jai_base::SourceRevision(1),
                            },
                            declaration_slot: 1,
                            declaration_fingerprint: [1; 32],
                        },
                        body_slot: 1,
                        body_fingerprint: [1; 32],
                    },
                    specialization: None,
                }),
                callable_signature: Some(TypeId(2)),
            }],
        }
    }

    #[test]
    fn carrier_residue_is_validated_and_certified() {
        let mut data = image();
        data.bytes.resize(128, 0);
        data.relocations.clear();
        data.roots.clear();
        let target = TargetSpec::linux_x86_64();
        let allocation = &mut data.allocations[0];
        allocation.align = 16;
        allocation.size = 96;
        allocation.offset = 16;
        allocation.carrier = Some((64, 32));
        assert_eq!(allocation.place_after(16), Some(32));
        assert_eq!(allocation.place_after(33), Some(96));
        assert!(data.validate_structure(8).is_err());
        assert!(data.retained_snapshot(&target).is_err());
        data.allocations[0].offset = 32;
        data.validate_structure(8).unwrap();
        let snapshot = data.native_snapshot(&target).unwrap();
        assert_eq!(snapshot.layout.alignment(), 64);
        for invalid in [(16, 0), (8, 0), (64, 17)] {
            data.allocations[0].carrier = Some(invalid);
            assert!(data.validate_structure(8).is_err());
        }
        data.allocations[0].carrier = None;
        assert_ne!(
            snapshot.fingerprint,
            data.native_snapshot(&target).unwrap().fingerprint
        );
    }

    #[test]
    fn retained_snapshot_keeps_only_default_issued_allocations_in_address_order() {
        let mut image = image();
        image.allocations = vec![
            DataImageAllocation {
                carrier: None,
                symbol: "later".into(),
                offset: 16,
                size: 8,
                align: 8,
                origin: DataImageAllocationOrigin::DefaultIssued,
            },
            DataImageAllocation {
                carrier: None,
                symbol: "borrowed".into(),
                offset: 8,
                size: 8,
                align: 8,
                origin: DataImageAllocationOrigin::Borrowed,
            },
            DataImageAllocation {
                carrier: None,
                symbol: "earlier".into(),
                offset: 0,
                size: 8,
                align: 8,
                origin: DataImageAllocationOrigin::DefaultIssued,
            },
        ];
        let target = TargetSpec::linux_x86_64();
        let retained = image.retained_snapshot(&target).unwrap();
        assert!(core::ptr::eq(retained.image, &image));
        assert_eq!(
            retained
                .rows
                .iter()
                .map(|row| (row.offset(), row.extent()))
                .collect::<Vec<_>>(),
            [(0, 8), (16, 8)]
        );
        let native = image.native_snapshot(&target).unwrap();
        assert_eq!(native.rows, retained.rows);
        assert_eq!(native.fingerprint, retained.fingerprint);
    }

    #[test]
    fn roots_can_name_a_one_past_address_or_an_isolated_empty_allocation() {
        let mut data = image();
        data.relocations.clear();
        data.allocations[0].size = 8;
        let mut empty = data.allocations[0].clone();
        empty.symbol = "empty".into();
        empty.offset = 16;
        empty.size = 0;
        data.allocations.insert(0, empty);
        data.roots[0].symbol = "end".into();
        data.roots[0].offset = 8;
        data.roots[0].one_past = true;
        data.roots.push(DataImageRoot {
            one_past: false,
            symbol: "empty".into(),
            ty: TypeId(1),
            offset: 16,
        });
        let index = data.storage_index().unwrap();
        assert_eq!(index.root_allocation("end"), index.allocation("root"));
        assert_eq!(index.root_allocation("empty"), index.allocation("empty"));
        assert_eq!(index.root_offset("end"), Some(8));
        assert_eq!(index.root_offset("empty"), Some(16));
        assert_eq!(index.spans().len(), 1);
        assert_eq!(index.allocation("empty").unwrap().size, 0);

        data.roots[0].one_past = false;
        assert!(data.validate_structure(8).is_err());
        data.roots[0].one_past = true;
        data.roots[0].offset = 9;
        assert!(data.validate_structure(8).is_err());
    }

    #[test]
    fn validates_root_allocation_and_relocation_structure() {
        assert_eq!(image().validate_structure(8), Ok(()));

        let mut wrong_root = image();
        wrong_root.roots[0].offset = 8;
        assert!(wrong_root.validate_structure(8).is_err());
        wrong_root.roots[0].symbol = "interior_alias".into();
        assert_eq!(wrong_root.validate_structure(8), Ok(()));
        wrong_root.roots[0].offset = 25;
        assert!(wrong_root.validate_structure(8).is_err());

        let mut missing_allocation = image();
        missing_allocation.relocations[0].target =
            DataImageRelocationTarget::Allocation("absent".into());
        assert!(missing_allocation.validate_structure(8).is_err());

        let mut overlapping_relocations = image();
        let callable = overlapping_relocations.relocations[0].callable.clone();
        overlapping_relocations
            .relocations
            .push(DataImageRelocation {
                offset: 12,
                target: DataImageRelocationTarget::Function("other".into()),
                addend: 0,
                callable,
                callable_signature: Some(TypeId(2)),
            });
        assert!(overlapping_relocations.validate_structure(8).is_err());
    }
}
