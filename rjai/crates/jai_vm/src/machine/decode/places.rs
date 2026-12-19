//! Place addresses: the recipes that find them, and the decoder's
//! bookkeeping that gives each JIR place its recipe.

use std::sync::{Arc, OnceLock};

use jai_jir::{PlaceId, PlaceInitialization, PlaceRoot};
use jai_semantic_model::{Type, TypeId};

use super::Decoder;
use super::representation::{Slot, Width};
use crate::machine::Fault;

/// How to find a place's address when an instruction uses it.
#[derive(Clone, Debug)]
pub(in crate::machine) struct Recipe {
    pub(in crate::machine) root: Root,
    pub(in crate::machine) steps: Vec<Step>,
    /// Requirements only when this pointer resolves to host-owned storage.
    pub(in crate::machine) native_layout: Option<jai_ffi::NativePointeeLayout>,
}

#[derive(Clone, Debug)]
pub(in crate::machine) enum Root {
    /// Index of the root allocation. Every projection keeps this identity.
    Frame(usize),
    /// Activation-owned bytes, not addressable by a guest or native pointer.
    Private(super::PrivateAllocation),
    /// Stack storage with an allocation identity separate from the inline frame.
    Region(usize),
    /// A pointer held in a slot.
    Slot(Slot),
    Storage(crate::machine::memory::StorageReference),
    External(Arc<ExternalData>),
    UnboundExternal(Arc<str>),
}

/// Shared by the projections of this root in one execution world's decoded
/// body. Cache the binding, not its contents: native code can change the cell.
#[derive(Debug)]
pub(in crate::machine) struct ExternalData {
    pub(in crate::machine) target: super::ForeignTarget,
    pub(in crate::machine) binding: OnceLock<jai_ffi::LoadedSymbol>,
}

pub(in crate::machine) struct RegionLayout {
    pub size: u64,
    pub alignment: u64,
    pub binder: Option<BinderLayout>,
}

pub(in crate::machine) struct BinderLayout {
    pub key: jai_jir::BinderInputKey,
    pub ty: TypeId,
    pub ranges: Vec<std::ops::Range<u64>>,
}

#[derive(Clone, Debug)]
pub(in crate::machine) enum Step {
    DeclaredExtent(u64),
    Offset(u64),
    /// Address arithmetic only. Descriptor data and logical checks are
    /// captured at the defining ProjectIndex, not replayed by consumers.
    Index {
        index: Slot,
        width: Width,
        stride: u64,
    },
}

impl Decoder<'_, '_, '_> {
    fn region(&mut self, size: u64, alignment: u64, binder: Option<BinderLayout>) -> Root {
        let index = self.region_layouts.len();
        self.region_layouts.push(RegionLayout {
            size,
            alignment,
            binder,
        });
        Root::Region(index)
    }

    fn input_ranges(&mut self, ty: TypeId) -> Result<Vec<std::ops::Range<u64>>, Fault> {
        #[expect(
            clippy::single_range_in_vec_init,
            reason = "This is a one-element array literal for slice equality, not a Vec containing range values."
        )]
        fn collect(
            layouts: &mut jai_semantic_model::LayoutStore,
            image: &crate::machine::Image<'_>,
            id: jai_semantic_model::LayoutId,
            offset: u64,
            ranges: &mut Vec<std::ops::Range<u64>>,
        ) -> Result<(), Fault> {
            let layout = layouts
                .get(id)
                .ok_or_else(|| Fault::new("binder input layout disappeared"))?
                .clone();
            if let jai_semantic_model::LayoutIdentity::Semantic(ty) = layout.identity
                && let Some(Type::FixedArray { element, length }) =
                    super::representation::resolved(image, ty)
            {
                let element = layouts
                    .layout_of(image.types, image.aggregates, *element, image.target)
                    .map_err(Fault::layout)?;
                let stride = layouts.get(element).expect("element layout").size;
                let mut child = Vec::new();
                collect(layouts, image, element, 0, &mut child)?;
                if child.as_slice() == [0..stride] {
                    if layout.size != 0 {
                        ranges.push(offset..offset + layout.size);
                    }
                } else {
                    for index in 0..*length {
                        for range in &child {
                            ranges.push(
                                offset + index * stride + range.start
                                    ..offset + index * stride + range.end,
                            );
                        }
                    }
                }
            } else if layout.fields.is_empty() {
                if layout.size != 0 {
                    ranges.push(offset..offset + layout.size);
                }
            } else {
                for field in layout.storage_fields() {
                    collect(layouts, image, field.layout, offset + field.offset, ranges)?;
                }
            }
            Ok(())
        }

        let mut layouts = self.machine.layouts(self.image);
        let id = layouts
            .layout_of(
                self.image.types,
                self.image.aggregates,
                ty,
                self.image.target,
            )
            .map_err(Fault::layout)?;
        let mut ranges = Vec::new();
        collect(&mut layouts, self.image, id, 0, &mut ranges)?;
        drop(layouts);
        ranges.sort_by_key(|range| range.start);
        let mut merged: Vec<std::ops::Range<u64>> = Vec::new();
        for range in ranges {
            if let Some(previous) = merged.last_mut()
                && range.start <= previous.end
            {
                previous.end = previous.end.max(range.end);
            } else {
                merged.push(range);
            }
        }
        Ok(merged)
    }

    pub(super) fn place_type(&self, place: PlaceId) -> Result<TypeId, Fault> {
        self.function
            .places
            .get(place.0 as usize)
            .map(|place| place.ty)
            .ok_or_else(|| Fault::new(format!("place {} is undefined", place.0)))
    }

    fn recipe(&self, place: PlaceId) -> Result<u32, Fault> {
        self.place_recipes.get(&place).copied().ok_or_else(|| {
            Fault::new(format!(
                "place {} is used before its address is defined",
                place.0
            ))
        })
    }

    pub(super) fn define(&mut self, place: PlaceId, recipe: Recipe) -> u32 {
        let index = self.push_recipe(recipe);
        self.place_recipes.insert(place, index);
        index
    }

    /// Give a root place its recipe on first use, without opening native
    /// libraries for blocks that might never execute.
    pub(super) fn root_recipe(&mut self, place: PlaceId) -> Result<u32, Fault> {
        if let Some(index) = self.place_recipes.get(&place) {
            return Ok(*index);
        }
        let data = &self.function.places[place.0 as usize];
        if !data.projections.is_empty() {
            return self.recipe(place);
        }
        let root = match &data.root {
            PlaceRoot::Stack => {
                let size = self.size_of(data.ty)?;
                let align = u64::from(data.alignment).max(1);
                match &data.initialization {
                    PlaceInitialization::BinderInput(key) => {
                        let binder = BinderLayout {
                            key: **key,
                            ty: data.ty,
                            ranges: self.input_ranges(data.ty)?,
                        };
                        self.region(size, align, Some(binder))
                    },
                    // This is still ordinary addressable stack storage. Only an
                    // actual publication of the Context should expose nested
                    // calls' trace nodes to native callback custody.
                    PlaceInitialization::ContextCopy => self.region(size, align, None),
                    PlaceInitialization::Tracked | PlaceInitialization::ExplicitlyUninitialized => {
                        let base = self.frame_bytes(size, align) as usize;
                        // Mixed frames keep non-addressed scalars and arrays of
                        // scalars local. Pointer-bearing types could promote the
                        // entire flat partition to rich storage on a single write.
                        let mut leaf = data.ty;
                        while let Some(Type::FixedArray { element, .. }) = self.resolved(leaf) {
                            leaf = *element;
                        }
                        self.regions[base].private_candidate = matches!(
                            self.kind(leaf)?,
                            super::Kind::Int(_)
                                | super::Kind::F32
                                | super::Kind::F64
                                | super::Kind::Bool
                        );
                        Root::Frame(base)
                    },
                }
            },
            // A `#no_reset` global lives in the program image afterwards; at
            // compile time it is a global like any other.
            PlaceRoot::Global { key, .. } => {
                let placement =
                    match self
                        .machine
                        .query_global_placement(&self.product, key.clone(), None)?
                    {
                        Some(placement) => placement,
                        None => {
                            let inputs = self.machine.execution_services(&self.product)?;
                            self.machine.global_placement(
                                self.registers,
                                self.image,
                                &inputs,
                                key.clone(),
                                None,
                            )?
                        },
                    };
                Root::Storage(placement.storage)
            },
            // The session has already placed prepared globals in this world.
            // A foreign callback can be the first to decode a body, while the
            // creator is joining it. Only use the certified image's own symbol:
            // file globals and live providers still need their original services.
            PlaceRoot::DataImage {
                key: jai_jir::GlobalKey::PreparedNativeRoot { .. },
                symbol,
            } if self.machine.creator_services.is_none()
                && self.product.service_owner().is_none()
                && self.product.optional_certified_reference()?.is_some() =>
            {
                let placement = self.machine.image_backing(symbol).ok_or_else(|| {
                    Fault::new(format!("no placed compile-time data for `{symbol}`"))
                })?;
                Root::Storage(placement.storage)
            },
            PlaceRoot::DataImage { key, symbol } => {
                let placement = match self.machine.query_global_placement(
                    &self.product,
                    key.clone(),
                    Some(symbol),
                )? {
                    Some(placement) => placement,
                    None => {
                        let inputs = self.machine.execution_services(&self.product)?;
                        self.machine.global_placement(
                            self.registers,
                            self.image,
                            &inputs,
                            key.clone(),
                            Some(symbol),
                        )?
                    },
                };
                Root::Storage(placement.storage)
            },
            PlaceRoot::WasmImageDirectory => {
                return Err(Fault::new(
                    "wasm heap metadata is unavailable at compile time",
                ));
            },
            PlaceRoot::External { symbol, library } => match library {
                Some(library) => Root::External(Arc::new(ExternalData {
                    target: super::ForeignTarget {
                        library: library.host.clone(),
                        library_declaration: Some(library.declaration.clone()),
                        symbol: symbol.clone(),
                    },
                    binding: OnceLock::new(),
                })),
                None => Root::UnboundExternal(Arc::from(symbol.as_str())),
            },
            PlaceRoot::Pointer { .. } => return self.recipe(place),
        };
        let size = self.size_of(data.ty)?;
        let native_layout = if matches!(root, Root::External(_)) {
            Some(
                jai_ffi::host_storage_layout(
                    self.image.types,
                    self.image.aggregates,
                    self.image.target,
                    data.ty,
                )
                .map_err(Fault::foreign)?,
            )
        } else {
            None
        };
        Ok(self.define(place, Recipe {
            root,
            steps: vec![Step::DeclaredExtent(size)],
            native_layout,
        }))
    }

    pub(super) fn place_recipe(&mut self, place: PlaceId) -> Result<u32, Fault> {
        let index = self.root_recipe(place)?;
        // Inline projections retain their root. Taking the address of even
        // one element therefore pins the entire allocation, including recipes
        // decoded before this use.
        if let Root::Frame(base) = self.recipes[index as usize].root {
            self.regions[base].private_candidate = false;
        }
        Ok(index)
    }

    /// The recipe for `offset` bytes past `place`.
    pub(super) fn offset_recipe(&mut self, place: PlaceId, offset: u64) -> Result<u32, Fault> {
        let base = self.place_recipe(place)?;
        let mut recipe = self.recipes[base as usize].clone();
        recipe.steps.push(Step::Offset(offset));
        Ok(self.push_recipe(recipe))
    }

    /// Untyped byte operations require neither alignment nor a pointee layout.
    pub(super) fn byte_recipe(&mut self, pointer: jai_jir::ValueId) -> Result<u32, Fault> {
        let (slot, _) = self.slot(pointer)?;
        Ok(self.push_recipe(Recipe {
            root: Root::Slot(slot),
            steps: Vec::new(),
            native_layout: None,
        }))
    }

    fn push_recipe(&mut self, recipe: Recipe) -> u32 {
        self.recipes.push(recipe);
        (self.recipes.len() - 1) as u32
    }
}
