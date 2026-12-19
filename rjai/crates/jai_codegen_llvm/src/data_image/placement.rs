//! Physical placement for ordinary image allocations. Snapshot rows and their
//! relative tail references require one contiguous carrier and never use this split.

use jai_semantic_model::{DataImageIndex, DataImageRelocationTarget};

use super::*;

struct SplitAllocation {
    start: u64,
    end: u64,
    zero_symbol: Option<String>,
    // Total reduction in the writable carrier after this allocation.
    removed: u64,
    prefix: u64,
}

pub(crate) struct ImagePlacement<'a> {
    blob: String,
    pub(super) index: DataImageIndex<'a>,
    relocation_offsets: Vec<u64>,
    alignment: u64,
    splits: Vec<SplitAllocation>,
    constants: String,
}

impl<'a> ImagePlacement<'a> {
    pub(super) fn new(
        e: &LlvmModuleEmitter<'_>,
        index: DataImageIndex<'a>,
        relocation_offsets: Vec<u64>,
        blob: String,
        alignment: u64,
        split: bool,
    ) -> Self {
        let image = index.image();
        let mut splits = Vec::<SplitAllocation>::new();
        let constants = format!("{blob}_constants");
        // A relocation may legally reach beyond its named allocation in the
        // logical carrier. Keep that geometry when distinct objects aren't proven.
        let bounded = |r: &DataImageRelocation| match &r.target {
            DataImageRelocationTarget::Allocation(name) => index
                .allocation(name)
                .is_none_or(|a| r.addend == 0 || r.addend > 0 && (r.addend as u64) < a.size),
            _ => true,
        };
        if split
            && image.relocations.iter().all(bounded)
            && e.global_data
                .into_iter()
                .flat_map(|g| g.values())
                .flat_map(|g| &g.relocations)
                .all(bounded)
        {
            let slots = &relocation_offsets;
            // ImageOwned alone says nothing about mutability: ordinary
            // globals and writable literal backings are ImageOwned too.
            // Only certified lowering reserves the Type_Info namespace,
            // including the descriptor's auxiliary slices and constant_storage.
            let descriptor = |symbol: &str| {
                let frozen = e.certified_native_inputs.and(e.frozen_image)?;
                let id = TypeInfoId::from_native_image_symbol(symbol.split('.').next()?)?;
                if !frozen
                    .demand_manifest()
                    .contains_type_info(frozen.execution_owner(), id)
                {
                    return None;
                }
                e.data_image.as_ref()?.type_info_root(id)
            };
            let mut roots = image.roots.iter().collect::<Vec<_>>();
            roots.sort_unstable_by_key(|r| r.anchor());
            let mut constant_size = 0u64;
            let mut removed = 0;
            let mut padding = 0;
            for &a in index.spans() {
                if a.origin != DataImageAllocationOrigin::ImageOwned {
                    continue;
                }
                let end = a.offset + a.size;
                let first = slots.partition_point(|&p| p + e.target.pointer_size() <= a.offset);
                let last = slots.partition_point(|&p| p < end);
                let root = roots.partition_point(|r| r.anchor() < Some(a.offset));
                let aliases = &roots[root..roots.partition_point(|r| r.anchor() < Some(end))];
                let readonly = descriptor(&a.symbol).is_some()
                    && matches!(aliases, [r] if r.offset == a.offset && r.symbol == a.symbol)
                    && !e.global_exports.contains_key(&a.symbol)
                    && (first == last
                        || (slots[first] >= a.offset
                            && slots[last - 1] + e.target.pointer_size() <= end));
                let (zero_symbol, prefix) = if readonly {
                    // Each allocation starts at its declared alignment. Only
                    // the sole, whole-allocation root can name this storage.
                    let start = a
                        .place_after(constant_size)
                        .expect("original offset bounds packed placement");
                    constant_size = start + a.size;
                    (None, start)
                } else {
                    if a.size < alignment
                        || first != last
                        || image.bytes[a.offset as usize..end as usize]
                            .iter()
                            .any(|&v| v != 0)
                    {
                        continue;
                    }
                    // Preserve alignment even for an over-aligned interior root.
                    (
                        Some(format!("{blob}_zero_{}", a.offset)),
                        a.offset % alignment,
                    )
                };
                // Only contiguous splits may share padding. Never move a
                // gap or a live object by less than the carrier alignment.
                if splits.last().is_some_and(|last| last.end != a.offset) {
                    padding = 0;
                }
                let available = padding + a.size;
                padding = available % alignment;
                removed += available - padding;
                splits.push(SplitAllocation {
                    start: a.offset,
                    end,
                    zero_symbol,
                    prefix,
                    removed,
                });
            }
        }
        Self {
            blob,
            index,
            relocation_offsets,
            alignment,
            splits,
            constants,
        }
    }

    /// Only the read-only carrier can supply invariant bytes. Return the
    /// original logical offsets, including every opaque relocation slot.
    pub(crate) fn constant_allocation(&self, symbol: &str) -> Option<(u64, &[u8], &[u64])> {
        let a = self.index.allocation(symbol)?;
        let start = a.offset;
        if self.location(start).0 != self.constants()
            || self.index.root_offset(symbol) != Some(start)
        {
            return None;
        }
        let end = start + a.size;
        let slots = &self.relocation_offsets;
        Some((
            start,
            &self.index.image().bytes[start as usize..end as usize],
            &slots[slots.partition_point(|&off| off < start)
                ..slots.partition_point(|&off| off < end)],
        ))
    }

    pub(crate) fn root_location(&self, symbol: &str) -> Option<(&str, u64)> {
        let root = self.index.root(symbol)?;
        let (carrier, offset) = self.location(root.anchor()?);
        Some((carrier, offset + u64::from(root.one_past)))
    }

    pub(crate) fn location(&self, offset: u64) -> (&str, u64) {
        let i = self.splits.partition_point(|z| z.start <= offset);
        if let Some(z) = i.checked_sub(1).map(|i| &self.splits[i]) {
            if offset < z.end {
                return (
                    z.zero_symbol.as_deref().unwrap_or(&self.constants),
                    offset - z.start + z.prefix,
                );
            }
            return (&self.blob, offset - z.removed);
        }
        (&self.blob, offset)
    }

    pub(crate) fn allocation_address(
        &self,
        symbol: &str,
        addend: i64,
    ) -> Result<(&str, i128), &'static str> {
        let allocation = self
            .index
            .allocation(symbol)
            .ok_or("allocation target has no exact native definition")?;
        let logical = i128::from(allocation.offset) + i128::from(addend);
        if logical < 0 || logical > i128::from(self.index.image().bytes.len() as u64) {
            return Err("data-image allocation relocation target is outside logical bytes");
        }
        // Split planning rules out cross-allocation addends. For an unsplit
        // image, including a one-past pointer, location is the identity.
        let (carrier, start) = self.location(allocation.offset);
        Ok((carrier, i128::from(start) + i128::from(addend)))
    }

    pub(super) fn payloads(&self) -> (ImagePayload<'a>, ImagePayload<'a>) {
        let image = self.index.image();
        let mut constants = ImagePayload::default();
        let Some(last) = self.splits.last() else {
            return (
                ImagePayload {
                    bytes: (&image.bytes[..]).into(),
                    relocations: (&image.relocations[..]).into(),
                    indices: Vec::new(),
                },
                constants,
            );
        };
        let mut out = Vec::with_capacity(image.bytes.len() - last.removed as usize);
        let mut cursor = 0;
        for (i, z) in self.splits.iter().enumerate() {
            out.extend_from_slice(&image.bytes[cursor..z.start as usize]);
            if z.zero_symbol.is_none() {
                let bytes = constants.bytes.to_mut();
                bytes.resize(z.prefix as usize, 0);
                bytes.extend_from_slice(&image.bytes[z.start as usize..z.end as usize]);
            }
            // Materialize padding only at the end of a contiguous run.
            if self
                .splits
                .get(i + 1)
                .is_none_or(|next| next.start != z.end)
            {
                out.resize((z.end - z.removed) as usize, 0);
            }
            cursor = z.end as usize;
        }
        out.extend_from_slice(&image.bytes[cursor..]);
        let mut writable = ImagePayload {
            bytes: out.into(),
            ..Default::default()
        };
        for (index, r) in image.relocations.iter().enumerate() {
            let (symbol, offset) = self.location(r.offset);
            let payload = if symbol == self.constants {
                &mut constants
            } else {
                &mut writable
            };
            let mut physical = r.clone();
            physical.offset = offset;
            payload.relocations.to_mut().push(physical);
            payload.indices.push(index);
        }
        (writable, constants)
    }

    pub(super) fn constants(&self) -> &str {
        &self.constants
    }

    pub(super) fn declare_zeros<'m, 'ctx>(
        &self,
        types: &TypeCache<'_, '_, 'ctx>,
        module: &'m Module<'ctx>,
        symbols: &mut NamedValues<'m, 'ctx>,
        retained: &mut Vec<Value<'m, 'ctx>>,
        unit: Unit,
    ) -> Result<(), CodegenError> {
        for z in &self.splits {
            let Some(symbol) = &z.zero_symbol else {
                continue;
            };
            let ty = types.bytes(z.end - z.start + z.prefix)?;
            let global = declare(module, symbols, symbol, ty)?;
            unit.image_storage(types.emitter, symbol, global.as_value())?;
            global.as_value().set_alignment(align(self.alignment)?)?;
            global.set_initializer(&module.const_null(ty)?)?;
            register(types, module, symbols, symbol, &global)?;
            retained.push(offset(types, module, global.as_value(), 0)?);
        }
        Ok(())
    }

    pub(super) fn blob(&self) -> &str {
        &self.blob
    }
}

#[derive(Default)]
pub(super) struct ImagePayload<'a> {
    pub bytes: std::borrow::Cow<'a, [u8]>,
    pub relocations: std::borrow::Cow<'a, [DataImageRelocation]>,
    // Certified function bindings are indexed by logical relocation order.
    indices: Vec<usize>,
}

impl ImagePayload<'_> {
    pub(super) fn site(&self, index: usize) -> jai_jir::NativeDataSite {
        jai_jir::NativeDataSite::ImageRelocation {
            index: self.indices.get(index).copied().unwrap_or(index),
        }
    }
}
