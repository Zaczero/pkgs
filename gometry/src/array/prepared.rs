//! Lazy per-row prepared handles for packed array rows.

#[cfg(test)]
use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex, OnceLock};

use crate::array::{LogicalRow, PyGeometry, PyGeometryArray};
#[cfg(test)]
use crate::crs::frame::Frame;
use crate::geometry::storage::{GeometryArrayStorage, RowSelection, ShapeRow};
use crate::geometry::{Bounds, FrameDependentCaches, PreparedPlan, Shape, ShapeData, storage};
use crate::heap_size::HeapSize;

const ROWS_PER_CHUNK: usize = 64;

#[cfg(test)]
std::thread_local! {
    static DIRECTORY_RESOLUTIONS: Cell<usize> = const { Cell::new(0) };
    static GATHER_HEAP_SIZE_VISITS: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
fn record_gather_heap_size_visit() {
    GATHER_HEAP_SIZE_VISITS.with(|count| count.set(count.get().saturating_add(1)));
}

#[derive(Debug, Default)]
struct RowProductCell {
    prepared: OnceLock<Arc<PreparedPlan>>,
    frame: OnceLock<Arc<FrameDependentCaches>>,
}

#[derive(Debug)]
struct RowProductChunk {
    cells: Vec<RowProductCell>,
}

impl RowProductChunk {
    fn new(cell_count: usize) -> Self {
        let mut cells = Vec::with_capacity(cell_count);
        cells.resize_with(cell_count, RowProductCell::default);
        Self { cells }
    }

    fn cell(&self, offset: usize) -> &RowProductCell {
        self.cells
            .get(offset)
            .expect("row product offset belongs to its physical chunk")
    }

    fn heap_bytes_for_cell(&self, offset: usize) -> usize {
        crate::heap_size::ARC_CONTROL_BYTES
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(
                self.cells
                    .capacity()
                    .saturating_mul(std::mem::size_of::<RowProductCell>()),
            )
            .saturating_add(self.cell(offset).heap_bytes())
    }

    fn heap_bytes_for_window(&self, start: usize, len: usize, chunk_index: usize) -> usize {
        let mut retained = self.heap_bytes_base();
        let chunk_start = chunk_index.saturating_mul(ROWS_PER_CHUNK);
        let end = start.saturating_add(len);
        let first = start.saturating_sub(chunk_start);
        let last = end.saturating_sub(chunk_start).min(self.cells.len());
        if first < last {
            retained = self
                .cells
                .get(first..last)
                .expect("selected chunk range is bounded by its cells")
                .iter()
                .map(HeapSize::heap_bytes)
                .fold(retained, usize::saturating_add);
        }
        retained
    }

    fn heap_bytes_for_mask(&self, selected: u64) -> usize {
        self.cells
            .iter()
            .enumerate()
            .filter(|(offset, _)| selected & (1_u64 << *offset) != 0)
            .map(|(_, cell)| cell.heap_bytes())
            .fold(self.heap_bytes_base(), usize::saturating_add)
    }

    const fn heap_bytes_base(&self) -> usize {
        crate::heap_size::ARC_CONTROL_BYTES
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(
                self.cells
                    .capacity()
                    .saturating_mul(std::mem::size_of::<RowProductCell>()),
            )
    }
}

impl HeapSize for RowProductCell {
    fn heap_bytes(&self) -> usize {
        self.prepared
            .heap_bytes()
            .saturating_add(self.frame.heap_bytes())
    }
}

impl HeapSize for RowProductChunk {
    fn heap_bytes(&self) -> usize {
        self.cells
            .capacity()
            .saturating_mul(std::mem::size_of::<RowProductCell>())
            .saturating_add(
                self.cells
                    .iter()
                    .map(HeapSize::heap_bytes)
                    .fold(0, usize::saturating_add),
            )
    }
}

/// Demand-allocated products owned by one immutable interpreted row source.
///
/// Coordinate selections share this owner. Replacing the source Space creates
/// a fresh owner even when coordinate storage remains shared.
#[derive(Debug)]
pub(crate) struct RowProductOwner {
    physical_len: usize,
    chunks: Mutex<crate::collections::IndexMap<usize, Arc<RowProductChunk>>>,
}

impl RowProductOwner {
    fn new(physical_len: usize) -> Self {
        Self {
            physical_len,
            chunks: Mutex::new(crate::collections::IndexMap::default()),
        }
    }

    fn cell(&self, physical: usize) -> Arc<RowProductChunk> {
        let chunk_index = physical / ROWS_PER_CHUNK;
        let chunk_start = chunk_index.saturating_mul(ROWS_PER_CHUNK);
        let cell_count = ROWS_PER_CHUNK.min(self.physical_len.saturating_sub(chunk_start));
        #[cfg(test)]
        DIRECTORY_RESOLUTIONS.with(|count| count.set(count.get().saturating_add(1)));
        let mut chunks = self
            .chunks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let chunk = Arc::clone(
            chunks
                .entry(chunk_index)
                .or_insert_with(|| Arc::new(RowProductChunk::new(cell_count))),
        );
        drop(chunks);
        chunk
    }

    fn existing_cell(&self, physical: usize) -> Option<Arc<RowProductChunk>> {
        let chunk_index = physical / ROWS_PER_CHUNK;
        #[cfg(test)]
        DIRECTORY_RESOLUTIONS.with(|count| count.set(count.get().saturating_add(1)));
        let chunks = self
            .chunks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        chunks.get(&chunk_index).map(Arc::clone)
    }
}

/// Logical view onto an interpreted row-product owner.
#[derive(Clone, Debug)]
pub(crate) struct RowProducts {
    owner: Arc<RowProductOwner>,
    selection: RowSelection,
}

#[derive(Debug)]
struct ResolvedRowProductChunk {
    chunk_index: usize,
    chunk: Arc<RowProductChunk>,
}

#[derive(Clone, Copy)]
struct RowProductAddress {
    physical: usize,
    chunk_index: usize,
    offset: usize,
}

/// Operation-scoped access to one logical row-product view.
///
/// The owner remains shared and immutable from the operation's perspective;
/// only the last resolved directory entry is retained here. The mutex is
/// therefore acquired when a new chunk is reached, never for each product
/// access within a chunk.
#[derive(Debug)]
pub(crate) struct RowProductsHandle {
    owner: Arc<RowProductOwner>,
    selection: RowSelection,
    current: Option<ResolvedRowProductChunk>,
}

/// One sequential operation over an array's logical rows.
///
/// The operation owns the directory cursor and is borrowed for the same
/// lifetime as the array rows. This keeps logical identity, missing emission,
/// prepared lookup, and frame-cache lookup on one path without requiring a
/// self-referential iterator or boxing row values.
pub(crate) struct ArrayRowOperation<'a> {
    array: &'a PyGeometryArray,
    products: RowProductsHandle,
    compact_rank: Option<storage::ValidityRank<'a>>,
}

#[derive(Clone, Copy)]
pub(crate) struct PresentRow<'a> {
    source: &'a PyGeometryArray,
    logical: usize,
    row: ShapeRow<'a>,
}

#[derive(Clone, Copy)]
pub(crate) enum ArrayRow<'a, T> {
    Missing { logical: usize, value: T },
    Present(PresentRow<'a>),
}

impl<'a> PresentRow<'a> {
    const fn new(source: &'a PyGeometryArray, logical: usize, row: ShapeRow<'a>) -> Self {
        Self {
            source,
            logical,
            row,
        }
    }

    pub(crate) const fn logical(self) -> usize {
        self.logical
    }

    pub(crate) const fn row(self) -> ShapeRow<'a> {
        self.row
    }
}

impl<'a> ArrayRowOperation<'a> {
    pub(crate) fn new(array: &'a PyGeometryArray) -> Self {
        Self {
            array,
            products: array.row_products.operation(),
            compact_rank: None,
        }
    }

    /// Return logical rows while making the missing output explicit at the
    /// call site. The factory avoids imposing `Clone` on output values.
    pub(crate) fn rows_with_missing<T>(
        &self,
        missing: impl Fn() -> T + Copy + 'a,
    ) -> impl ExactSizeIterator<Item = ArrayRow<'a, T>> + 'a {
        let array = self.array;
        array.logical_rows().map(move |row| match row {
            LogicalRow::Missing { logical } => ArrayRow::Missing {
                logical,
                value: missing(),
            },
            LogicalRow::Present { logical, row } => {
                ArrayRow::Present(PresentRow::new(array, logical, row))
            },
        })
    }

    /// Present-only traversal for operations that intentionally skip missing
    /// rows, such as index joins and sparse geometry collection builders.
    pub(crate) fn present_rows(&self) -> impl Iterator<Item = PresentRow<'a>> + 'a {
        let array = self.array;
        array
            .row_owner()
            .present_rows()
            .map(move |(logical, row)| PresentRow::new(array, logical, row))
    }

    /// Publish a scalar geometry from an already-resolved row. The source
    /// owner and logical identity travel with the row, so compact nullable
    /// points are never ranked a second time by a bulk caller.
    pub(crate) fn geometry(&mut self, row: PresentRow<'a>) -> crate::error::Result<PyGeometry> {
        row.source
            .geometry_from_present_row(&mut self.products, row)
    }

    /// Resolve one logical row into the owner-bound present-row value used by
    /// indexed and other arbitrary-order operations. Compact points build one
    /// directory for this operation; sequential callers should keep using
    /// [`Self::rows_with_missing`] so they can use the cheaper validity cursor.
    pub(crate) fn present_row_at(&mut self, logical: usize) -> Option<PresentRow<'a>> {
        if logical >= self.array.len() {
            return None;
        }
        if self.array.is_compact_nullable()
            && let Some(mask) = self.array.missing()
            && matches!(
                self.array.storage(),
                GeometryArrayStorage::Packed(storage::PackedStorage::Points { .. })
            )
        {
            let present = self
                .compact_rank
                .get_or_insert_with(|| mask.full_rank())
                .resolve(logical)?;
            return Some(PresentRow::new(
                self.array,
                logical,
                self.array.storage().row(present),
            ));
        }
        match self.array.logical_row(logical) {
            Some(LogicalRow::Missing { .. }) | None => None,
            Some(LogicalRow::Present { row, .. }) => {
                Some(PresentRow::new(self.array, logical, row))
            },
        }
    }

    pub(crate) fn prepared(
        &mut self,
        row: PresentRow<'a>,
    ) -> crate::error::Result<PreparedRow<'a>> {
        self.array
            .prepared_row_with(&mut self.products, row.logical, row.row, || {
                self.array.row_bounds_seed(row.logical)
            })
    }

    pub(crate) fn prepared_at(
        &mut self,
        logical: usize,
        row: ShapeRow<'a>,
    ) -> crate::error::Result<PreparedRow<'a>> {
        self.array
            .prepared_row_with(&mut self.products, logical, row, || {
                self.array.row_bounds_seed(logical)
            })
    }

    pub(crate) fn prepared_at_with_bounds(
        &mut self,
        logical: usize,
        row: ShapeRow<'a>,
        bounds: Option<Bounds>,
    ) -> crate::error::Result<PreparedRow<'a>> {
        self.array
            .prepared_row_with(&mut self.products, logical, row, || {
                BoundsSeed::Value(bounds)
            })
    }

    pub(crate) fn warm_prepared_at(
        &mut self,
        logical: usize,
        row: ShapeRow<'a>,
        bounds: Option<Bounds>,
    ) -> crate::error::Result<PreparedRow<'a>> {
        self.warm_prepared_at_with_seed(logical, row, BoundsSeed::Value(bounds))
    }

    pub(crate) fn warm_prepared_at_with_seed(
        &mut self,
        logical: usize,
        row: ShapeRow<'a>,
        bounds: BoundsSeed,
    ) -> crate::error::Result<PreparedRow<'a>> {
        self.array
            .warm_prepared_row_or_transient_with(&mut self.products, logical, row, bounds)
    }

    pub(crate) fn frame_cache(&mut self, logical: usize) -> Arc<FrameDependentCaches> {
        self.products.frame_cache(logical)
    }

    pub(crate) fn bounds_seed(&self, logical: usize) -> BoundsSeed {
        self.array.row_bounds_seed(logical)
    }

    pub(crate) fn quick_bounds_at(&mut self, logical: usize, row: ShapeRow<'a>) -> Option<Bounds> {
        if packed_row_persistent!(row)
            && let Some((chunk, offset)) = self.products.existing_cell(logical)
            && let Some(plan) = chunk.cell(offset).prepared.get()
        {
            return plan.bounds();
        }
        row.quick_bounds()
    }
}

impl RowProductsHandle {
    fn address(&self, logical: usize) -> RowProductAddress {
        let physical = self.selection.as_deref().physical(logical);
        RowProductAddress {
            physical,
            chunk_index: physical / ROWS_PER_CHUNK,
            offset: physical % ROWS_PER_CHUNK,
        }
    }

    fn resolve(&mut self, logical: usize, create: bool) -> Option<(&Arc<RowProductChunk>, usize)> {
        let addr = self.address(logical);
        if self
            .current
            .as_ref()
            .is_none_or(|current| current.chunk_index != addr.chunk_index)
        {
            let chunk = if create {
                self.owner.cell(addr.physical)
            } else {
                self.owner.existing_cell(addr.physical)?
            };
            self.current = Some(ResolvedRowProductChunk {
                chunk_index: addr.chunk_index,
                chunk,
            });
        }
        self.current
            .as_ref()
            .map(|current| (&current.chunk, addr.offset))
    }

    fn cell(&mut self, logical: usize) -> (&Arc<RowProductChunk>, usize) {
        self.resolve(logical, true).expect("cached chunk")
    }

    fn existing_cell(&mut self, logical: usize) -> Option<(&Arc<RowProductChunk>, usize)> {
        self.resolve(logical, false)
    }

    pub(crate) fn frame_cache(&mut self, logical: usize) -> Arc<FrameDependentCaches> {
        let (chunk, offset) = self.cell(logical);
        Arc::clone(
            chunk
                .cell(offset)
                .frame
                .get_or_init(|| Arc::new(FrameDependentCaches::default())),
        )
    }

    pub(crate) fn prepared_plan<E>(
        &mut self,
        logical: usize,
        shape: impl FnOnce() -> Result<Arc<ShapeData>, E>,
    ) -> Result<Arc<PreparedPlan>, E> {
        let (chunk, offset) = self.cell(logical);
        let plan = chunk
            .cell(offset)
            .prepared
            .get_or_try_init(|| shape().map(|shape| Arc::new(PreparedPlan::new(shape))))?;
        Ok(Arc::clone(plan))
    }

    pub(crate) fn cached_prepared_plan(&mut self, logical: usize) -> Option<Arc<PreparedPlan>> {
        let (chunk, offset) = self.existing_cell(logical)?;
        chunk.cell(offset).prepared.get().cloned()
    }

    pub(crate) fn install_prepared_plan(
        &mut self,
        logical: usize,
        plan: Arc<PreparedPlan>,
    ) -> Arc<PreparedPlan> {
        let (chunk, offset) = self.cell(logical);
        Arc::clone(chunk.cell(offset).prepared.get_or_init(|| plan))
    }
}

impl RowProducts {
    pub(crate) fn fresh(physical_len: usize) -> Self {
        Self {
            owner: Arc::new(RowProductOwner::new(physical_len)),
            selection: RowSelection::Identity,
        }
    }

    pub(crate) fn is_scalar_owner(&self) -> bool {
        self.owner.physical_len == 1 && matches!(self.selection, RowSelection::Identity)
    }

    pub(crate) fn operation(&self) -> RowProductsHandle {
        RowProductsHandle {
            owner: Arc::clone(&self.owner),
            selection: self.selection.clone(),
            current: None,
        }
    }

    pub(crate) fn frame_cache(&self, logical: usize) -> Arc<FrameDependentCaches> {
        self.operation().frame_cache(logical)
    }

    pub(crate) fn prepared_plan<E>(
        &self,
        logical: usize,
        shape: impl FnOnce() -> Result<Arc<ShapeData>, E>,
    ) -> Result<Arc<PreparedPlan>, E> {
        self.operation().prepared_plan(logical, shape)
    }

    pub(crate) fn cached_prepared_plan(&self, logical: usize) -> Option<Arc<PreparedPlan>> {
        self.operation().cached_prepared_plan(logical)
    }

    /// Retained products for one scalar view into this row owner. The scalar
    /// must not charge products initialized for its array siblings.
    pub(crate) fn heap_bytes_at(&self, logical: usize) -> usize {
        let mut products = self.operation();
        let retained = crate::heap_size::ARC_CONTROL_BYTES
            .saturating_add(std::mem::size_of::<RowProductOwner>());
        let Some((chunk, offset)) = products.existing_cell(logical) else {
            return retained.saturating_add(self.selection.heap_bytes());
        };
        retained
            .saturating_add(std::mem::size_of::<(usize, Arc<RowProductChunk>)>())
            .saturating_add(chunk.heap_bytes_for_cell(offset))
            .saturating_add(self.selection.heap_bytes())
    }

    pub(crate) fn install_prepared_plan(
        &self,
        logical: usize,
        plan: Arc<PreparedPlan>,
    ) -> Arc<PreparedPlan> {
        self.operation().install_prepared_plan(logical, plan)
    }

    #[cfg(test)]
    pub(crate) fn reset_directory_resolution_count() {
        DIRECTORY_RESOLUTIONS.with(|count| count.set(0));
    }

    #[cfg(test)]
    pub(crate) fn directory_resolution_count() -> usize {
        DIRECTORY_RESOLUTIONS.with(Cell::get)
    }

    #[cfg(test)]
    pub(crate) fn reset_gather_heap_size_visit_count() {
        GATHER_HEAP_SIZE_VISITS.with(|count| count.set(0));
    }

    #[cfg(test)]
    pub(crate) fn gather_heap_size_visit_count() -> usize {
        GATHER_HEAP_SIZE_VISITS.with(Cell::get)
    }

    fn selected(&self, rows: impl IntoIterator<Item = usize>) -> Self {
        let current = self.selection.as_deref();
        let physical_len = self.owner.physical_len;
        let selection = storage::row_selection_from_logical_rows(current, physical_len, rows);
        Self {
            owner: Arc::clone(&self.owner),
            selection,
        }
    }

    #[cfg(test)]
    pub(crate) fn shares_owner_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner, &other.owner) && self.selection == other.selection
    }

    #[cfg(test)]
    pub(crate) fn owner_weak(&self) -> std::sync::Weak<RowProductOwner> {
        Arc::downgrade(&self.owner)
    }

    #[cfg(test)]
    pub(crate) fn owner_strong_count(&self) -> usize {
        Arc::strong_count(&self.owner)
    }

    #[cfg(test)]
    pub(crate) fn initialized_counts(&self) -> (usize, usize, usize) {
        let mut chunks = std::collections::HashSet::new();
        let mut prepared = std::collections::HashSet::new();
        let mut frame = std::collections::HashSet::new();
        for logical in 0..self.selection.as_deref().len(self.owner.physical_len) {
            let physical = self.selection.as_deref().physical(logical);
            if let Some(chunk) = self.owner.existing_cell(physical) {
                let offset = physical % ROWS_PER_CHUNK;
                let chunk_id = Arc::as_ptr(&chunk).addr();
                chunks.insert(chunk_id);
                if chunk.cells[offset].prepared.get().is_some() {
                    prepared.insert((chunk_id, offset));
                }
                if chunk.cells[offset].frame.get().is_some() {
                    frame.insert((chunk_id, offset));
                }
            }
        }
        (chunks.len(), prepared.len(), frame.len())
    }
}

pub(crate) enum PreparedRow<'a> {
    Shared(&'a Arc<PreparedPlan>),
    Owned(Arc<PreparedPlan>),
    Transient(PreparedPlan),
}

impl Deref for PreparedRow<'_> {
    type Target = PreparedPlan;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Shared(data) => data,
            Self::Owned(data) => data,
            Self::Transient(data) => data,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum BoundsSeed {
    Unset,
    Value(Option<Bounds>),
}

impl<'a> PreparedRow<'a> {
    pub(crate) fn transient(row: ShapeRow<'a>) -> crate::error::Result<Self> {
        Self::from_row(row, BoundsSeed::Unset)
    }

    pub(crate) fn transient_with_seed(
        row: ShapeRow<'a>,
        seed: BoundsSeed,
    ) -> crate::error::Result<Self> {
        Self::from_row(row, seed)
    }

    fn from_row(row: ShapeRow<'a>, seeded_bounds: BoundsSeed) -> crate::error::Result<Self> {
        let data = match row {
            ShapeRow::Handle(handle) => {
                return Ok(Self::Shared(handle));
            },
            ShapeRow::Shape(shape) => PreparedPlan::new(ShapeData::new(shape.clone())),
            ShapeRow::Point(point) => PreparedPlan::new(ShapeData::new(Shape::Point(point))),
            ShapeRow::Packed(row) => PreparedPlan::new(ShapeData::new(row.to_shape()?)),
        };
        Ok(Self::Transient(match seeded_bounds {
            BoundsSeed::Value(bounds) => data.with_seeded_bounds(bounds),
            BoundsSeed::Unset => data,
        }))
    }

    /// Ownership boundary for durable boxed geometry; refine paths borrow this guard instead.
    pub(crate) fn into_owned_plan(self) -> Arc<PreparedPlan> {
        match self {
            Self::Shared(data) => Arc::clone(data),
            Self::Owned(data) => data,
            Self::Transient(data) => Arc::new(data),
        }
    }
}

impl HeapSize for RowProducts {
    fn heap_bytes(&self) -> usize {
        let chunk_bytes = {
            let chunks = self
                .owner
                .chunks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match self.selection.as_deref() {
                storage::RowSelectionRef::Identity => chunks
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(usize, Arc<RowProductChunk>)>())
                    .saturating_add(
                        chunks
                            .values()
                            .map(HeapSize::heap_bytes)
                            .fold(0, usize::saturating_add),
                    ),
                storage::RowSelectionRef::Window { start, len } => chunks
                    .iter()
                    .filter_map(|(&chunk_index, chunk)| {
                        let chunk_start = chunk_index.saturating_mul(ROWS_PER_CHUNK);
                        let chunk_end = chunk_start.saturating_add(chunk.cells.len());
                        let window_end = start.saturating_add(len);
                        (start < chunk_end && chunk_start < window_end).then(|| {
                            std::mem::size_of::<(usize, Arc<RowProductChunk>)>().saturating_add(
                                chunk.heap_bytes_for_window(start, len, chunk_index),
                            )
                        })
                    })
                    .fold(0, usize::saturating_add),
                storage::RowSelectionRef::Gather(rows) => {
                    let mut masks = BTreeMap::<usize, u64>::new();
                    for &row in rows {
                        #[cfg(test)]
                        record_gather_heap_size_visit();
                        let chunk_index = row / ROWS_PER_CHUNK;
                        if chunks.contains_key(&chunk_index) {
                            *masks.entry(chunk_index).or_default() |=
                                1_u64 << (row % ROWS_PER_CHUNK);
                        }
                    }
                    masks
                        .into_iter()
                        .fold(0_usize, |bytes, (chunk_index, selected)| {
                            let chunk = chunks
                                .get(&chunk_index)
                                .expect("gather mask belongs to an initialized chunk");
                            bytes
                                .saturating_add(std::mem::size_of::<(
                                    usize,
                                    Arc<RowProductChunk>,
                                )>())
                                .saturating_add(chunk.heap_bytes_for_mask(selected))
                        })
                },
            }
        };
        let retained = crate::heap_size::ARC_CONTROL_BYTES
            .saturating_add(std::mem::size_of::<RowProductOwner>())
            .saturating_add(chunk_bytes);
        retained.saturating_add(self.selection.heap_bytes())
    }
}

macro_rules! packed_row_persistent {
    ($row:expr) => {{
        use $crate::geometry::storage::ShapeRow;
        use $crate::geometry::uses_linear_plan_for_len;
        match $row {
            ShapeRow::Packed(row @ crate::geometry::storage::PackedRow::Lines { .. }) => row
                .vertex_window()
                .is_some_and(|window| !uses_linear_plan_for_len(window.len().saturating_sub(1))),
            ShapeRow::Packed(row @ crate::geometry::storage::PackedRow::Polygons { .. }) => {
                let rings = row
                    .polygon_rings()
                    .expect("packed polygon rows carry a ring range");
                let rings_non_linear = rings.clone().any(|ring| {
                    let open = row
                        .polygon_ring_window(ring)
                        .expect("ring lies in its packed polygon row")
                        .len()
                        .saturating_sub(1);
                    !uses_linear_plan_for_len(open)
                });
                rings_non_linear || !uses_linear_plan_for_len(rings.len().saturating_sub(1))
            },
            ShapeRow::Shape(_) => true,
            ShapeRow::Handle(_) | ShapeRow::Point(_) | ShapeRow::Packed(_) => false,
        }
    }};
}
pub(crate) use packed_row_persistent;

impl PyGeometryArray {
    pub(crate) fn row_operation(&self) -> ArrayRowOperation<'_> {
        ArrayRowOperation::new(self)
    }

    pub(crate) fn selected_row_products(
        &self,
        rows: impl IntoIterator<Item = usize>,
    ) -> RowProducts {
        self.row_products.selected(rows)
    }

    pub(crate) fn row_bounds_seed(&self, index: usize) -> BoundsSeed {
        self.existing_element_bounds()
            .map_or(BoundsSeed::Unset, |bounds| {
                BoundsSeed::Value(bounds.get(index).copied().flatten())
            })
    }

    #[cfg(test)]
    pub(crate) fn prepared_row<'a>(
        &'a self,
        index: usize,
        row: ShapeRow<'a>,
    ) -> crate::error::Result<PreparedRow<'a>> {
        let mut products = self.row_products.operation();
        self.prepared_row_with(&mut products, index, row, || self.row_bounds_seed(index))
    }

    pub(crate) fn prepared_row_with<'a>(
        &self,
        products: &mut RowProductsHandle,
        index: usize,
        row: ShapeRow<'a>,
        bounds: impl FnOnce() -> BoundsSeed,
    ) -> crate::error::Result<PreparedRow<'a>> {
        match row {
            ShapeRow::Handle(handle) => Ok(PreparedRow::Shared(handle)),
            ShapeRow::Shape(shape) => {
                // Seed bounds only when the array-level element-bounds cache
                // exists. Seeding `None` means "known empty" — not "unknown".
                // Mixed storage has no packed fold until first materialization,
                // so leave ShapeData's OnceLock unset and let it compute.
                let (chunk, offset) = products.cell(index);
                let handle = chunk.cell(offset).prepared.get_or_init(|| {
                    let data = PreparedPlan::new(ShapeData::new(shape.clone()));
                    if let BoundsSeed::Value(bounds) = bounds() {
                        Arc::new(data.with_seeded_bounds(bounds))
                    } else {
                        Arc::new(data)
                    }
                });
                Ok(PreparedRow::Owned(Arc::clone(handle)))
            },
            packed @ ShapeRow::Packed(_) if packed_row_persistent!(packed) => {
                let (chunk, offset) = products.cell(index);
                if let Some(plan) = chunk.cell(offset).prepared.get() {
                    return Ok(PreparedRow::Owned(Arc::clone(plan)));
                }
                // Seed bounds only for the row whose plan is initialized.
                let handle = chunk.cell(offset).prepared.get_or_try_init(|| {
                    PreparedRow::transient_with_seed(packed, bounds())
                        .map(PreparedRow::into_owned_plan)
                })?;
                Ok(PreparedRow::Owned(Arc::clone(handle)))
            },
            packed @ ShapeRow::Packed(_) => PreparedRow::transient_with_seed(packed, bounds()),
            ShapeRow::Point(point) => {
                PreparedRow::transient_with_seed(ShapeRow::Point(point), bounds())
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn warm_prepared_row_or_transient<'a>(
        &'a self,
        index: usize,
        row: ShapeRow<'a>,
        bounds: Option<Bounds>,
    ) -> crate::error::Result<PreparedRow<'a>> {
        let mut products = self.row_products.operation();
        self.warm_prepared_row_or_transient_with(
            &mut products,
            index,
            row,
            BoundsSeed::Value(bounds),
        )
    }

    pub(crate) fn warm_prepared_row_or_transient_with<'a>(
        &self,
        products: &mut RowProductsHandle,
        index: usize,
        row: ShapeRow<'a>,
        bounds: BoundsSeed,
    ) -> crate::error::Result<PreparedRow<'a>> {
        if let ShapeRow::Handle(handle) = row {
            return Ok(PreparedRow::Shared(handle));
        }
        let Some((chunk, offset)) = products.existing_cell(index) else {
            return PreparedRow::transient_with_seed(row, bounds);
        };
        chunk.cell(offset).prepared.get().map_or_else(
            || PreparedRow::transient_with_seed(row, bounds),
            |plan| Ok(PreparedRow::Owned(Arc::clone(plan))),
        )
    }

    /// Scalar geometry for a logical row: mixed rows share one array-cached
    /// [`PreparedPlan`]; packed rows build a fresh handle (same as before).
    pub(crate) fn geometry_at(&self, index: usize) -> crate::error::Result<PyGeometry> {
        let crate::array::LogicalRow::Present { row, .. } = self
            .logical_row(index)
            .expect("geometry row must be in bounds")
        else {
            unreachable!("missing rows are rejected before scalar extraction")
        };
        let mut operation = self.row_operation();
        operation.geometry(PresentRow::new(self, index, row))
    }

    fn geometry_from_present_row(
        &self,
        products: &mut RowProductsHandle,
        row: PresentRow<'_>,
    ) -> crate::error::Result<PyGeometry> {
        let frame = self.frame.clone();
        if matches!(self.storage(), GeometryArrayStorage::Mixed(_)) {
            let plan = products.prepared_plan(row.logical, || -> crate::error::Result<_> {
                Ok(Arc::new(ShapeData::new(row.row.to_shape()?)))
            })?;
            return Ok(PyGeometry::with_row_products(
                Arc::clone(plan.shape_arc()),
                frame,
                self.row_products.clone(),
                row.logical,
            ));
        }
        Ok(PyGeometry::with_row_products(
            Arc::new(ShapeData::new(row.row.to_shape()?)),
            frame,
            self.row_products.clone(),
            row.logical,
        ))
    }
}

#[cfg(test)]
mod frame_cache_row_tests {
    use super::*;
    use crate::crs::frame::crs_arc_static;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::{ChartMetric as _, CoordSeq, LineSeq, Point};
    use crate::test_support::allocation_count;

    fn points() -> PyGeometryArray {
        PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![0.0, 1.0, 2.0], vec![0.0, 1.0, 2.0], None, None).unwrap(),
            Space::default(),
        )
        .unwrap()
    }

    fn persistent_lines() -> PyGeometryArray {
        let vertices = 34;
        PyGeometryArray::packed_lines(
            CoordSeq::try_from_vecs(
                (0..vertices).map(|value| value as f64).collect(),
                vec![0.0; vertices],
                None,
                None,
            )
            .unwrap(),
            crate::array::CsrOffsetColumn::try_new(vec![0, vertices], vertices).unwrap(),
            Space::default(),
        )
        .unwrap()
    }

    fn prior_row_product_heap_bytes(products: &RowProducts) -> usize {
        let chunks = products
            .owner
            .chunks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let chunk_bytes = match products.selection.as_deref() {
            storage::RowSelectionRef::Identity => chunks
                .capacity()
                .saturating_mul(std::mem::size_of::<(usize, Arc<RowProductChunk>)>())
                .saturating_add(
                    chunks
                        .values()
                        .map(HeapSize::heap_bytes)
                        .fold(0, usize::saturating_add),
                ),
            selection @ (storage::RowSelectionRef::Window { .. }
            | storage::RowSelectionRef::Gather(_)) => {
                chunks.iter().fold(0_usize, |bytes, (&chunk_index, chunk)| {
                    let chunk_start = chunk_index.saturating_mul(ROWS_PER_CHUNK);
                    let selected = match selection {
                        storage::RowSelectionRef::Window { start, len } => {
                            start < chunk_start.saturating_add(chunk.cells.len())
                                && chunk_start < start.saturating_add(len)
                        },
                        storage::RowSelectionRef::Gather(rows) => {
                            rows.iter().any(|&row| row / ROWS_PER_CHUNK == chunk_index)
                        },
                        storage::RowSelectionRef::Identity => unreachable!(),
                    };
                    if !selected {
                        return bytes;
                    }
                    let mut retained = crate::heap_size::ARC_CONTROL_BYTES
                        .saturating_add(std::mem::size_of::<RowProductChunk>())
                        .saturating_add(
                            chunk
                                .cells
                                .capacity()
                                .saturating_mul(std::mem::size_of::<RowProductCell>()),
                        );
                    match selection {
                        storage::RowSelectionRef::Window { start, len } => {
                            let end = start.saturating_add(len);
                            let first = start.saturating_sub(chunk_start);
                            let last = end.saturating_sub(chunk_start).min(chunk.cells.len());
                            if first < last {
                                retained = chunk
                                    .cells
                                    .get(first..last)
                                    .expect("reference window is in the product chunk")
                                    .iter()
                                    .map(HeapSize::heap_bytes)
                                    .fold(retained, usize::saturating_add);
                            }
                        },
                        storage::RowSelectionRef::Gather(rows) => {
                            let mut selected = 0_u64;
                            for &row in rows {
                                if row / ROWS_PER_CHUNK == chunk_index {
                                    selected |= 1_u64 << (row % ROWS_PER_CHUNK);
                                }
                            }
                            for (offset, cell) in chunk.cells.iter().enumerate() {
                                if selected & (1_u64 << offset) != 0 {
                                    retained = retained.saturating_add(cell.heap_bytes());
                                }
                            }
                        },
                        storage::RowSelectionRef::Identity => unreachable!(),
                    }
                    bytes
                        .saturating_add(std::mem::size_of::<(usize, Arc<RowProductChunk>)>())
                        .saturating_add(retained)
                })
            },
        };
        crate::heap_size::ARC_CONTROL_BYTES
            .saturating_add(std::mem::size_of::<RowProductOwner>())
            .saturating_add(chunk_bytes)
            .saturating_add(products.selection.heap_bytes())
    }

    #[test]
    fn row_operation_keeps_dense_compact_and_duplicate_logical_identity() {
        let dense = points();
        let masked = PyGeometryArray::scatter_present_rows(
            &dense,
            storage::ValidityMask::from_vec(5, vec![false, true, false, true, false])
                .expect("validity length"),
        )
        .unwrap();
        let logical_xs = |array: &PyGeometryArray| {
            array
                .row_operation()
                .rows_with_missing(|| Option::<f64>::None)
                .map(|row| match row {
                    ArrayRow::Missing { value, .. } => value,
                    ArrayRow::Present(row) => {
                        let ShapeRow::Point(point) = row.row() else {
                            unreachable!("point fixture yields point rows");
                        };
                        Some(point.x)
                    },
                })
                .collect::<Vec<_>>()
        };

        assert_eq!(logical_xs(&masked), [
            Some(0.0),
            None,
            Some(1.0),
            None,
            Some(2.0)
        ]);
        let gathered = masked.gather_logical_rows(&[4, 2, 4, 1]).unwrap();
        assert_eq!(logical_xs(&gathered), [
            Some(2.0),
            Some(1.0),
            Some(2.0),
            None
        ]);
    }

    #[test]
    fn arbitrary_present_row_resolution_keeps_logical_and_payload_identity() {
        let source = PyGeometryArray::scatter_present_rows(
            &points(),
            storage::ValidityMask::from_vec(5, vec![false, true, false, true, false]).unwrap(),
        )
        .unwrap();
        let mut operation = source.row_operation();
        let rows = [3, 0, 3, 2];
        let actual = rows
            .iter()
            .map(|&logical| {
                operation.present_row_at(logical).map(|row| {
                    let ShapeRow::Point(point) = row.row() else {
                        unreachable!("point fixture yields point rows")
                    };
                    (row.logical(), point.x)
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, [None, Some((0, 0.0)), None, Some((2, 1.0)),]);
    }

    #[test]
    fn row_operation_does_not_prepare_missing_rows() {
        let source = PyGeometryArray::mixed_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(0.0, 0.0)),
                Shape::Point(Point::new_raw_xy(1.0, 1.0)),
                Shape::Point(Point::new_raw_xy(2.0, 2.0)),
            ],
            Space::default(),
        )
        .unwrap()
        .with_missing_mask(Some(
            storage::ValidityMask::from_vec(3, vec![false, true, false]).expect("validity length"),
        ))
        .unwrap();
        let mut operation = source.row_operation();
        for row in operation.rows_with_missing(|| ()) {
            if let ArrayRow::Present(row) = row {
                let logical = row.logical();
                drop(operation.prepared(row).expect("present fixture row"));
                drop(operation.frame_cache(logical));
            }
        }
        assert_eq!(source.row_products.initialized_counts(), (1, 2, 2));
    }

    #[test]
    fn huge_owners_are_cold_and_chunk_boundaries_are_physical() {
        for len in [1_000_000, 100_000_000] {
            let products = RowProducts::fresh(len);
            assert!(products.owner.chunks.lock().unwrap().is_empty());
            assert_eq!(
                products.heap_bytes(),
                crate::heap_size::ARC_CONTROL_BYTES + std::mem::size_of::<RowProductOwner>()
            );
        }

        let products = RowProducts::fresh(100_000_000);
        let mut handle = products.operation();
        let (chunk, offset) = handle.cell(63);
        let row_63 = (Arc::as_ptr(chunk), offset);
        assert_eq!(products.owner.chunks.lock().unwrap().len(), 1);
        let (chunk, offset) = handle.cell(64);
        let row_64 = (Arc::as_ptr(chunk), offset);
        assert_eq!(products.owner.chunks.lock().unwrap().len(), 2);
        assert_ne!(row_63.0, row_64.0);
    }

    #[test]
    fn row_product_chunks_stop_at_the_physical_end() {
        for physical_len in [1, 63, 64, 65] {
            let products = RowProducts::fresh(physical_len);
            let mut operation = products.operation();
            for physical in 0..physical_len {
                drop(operation.frame_cache(physical));
            }

            let chunks = products
                .owner
                .chunks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let expected_chunks = physical_len.div_ceil(ROWS_PER_CHUNK);
            assert_eq!(chunks.len(), expected_chunks);
            for chunk_index in 0..expected_chunks {
                let chunk_start = chunk_index.saturating_mul(ROWS_PER_CHUNK);
                let chunk = chunks
                    .get(&chunk_index)
                    .expect("each admitted chunk has a directory entry");
                assert_eq!(
                    chunk.cells.len(),
                    ROWS_PER_CHUNK.min(physical_len.saturating_sub(chunk_start)),
                    "physical length {physical_len}, chunk {chunk_index}"
                );
            }
            drop(chunks);
        }

        let empty = RowProducts::fresh(0);
        let _operation = empty.operation();
        assert!(
            empty
                .owner
                .chunks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "an empty owner has no valid row-product request"
        );
    }

    #[test]
    fn sequential_and_gathered_tail_aliases_keep_products_after_source_drop() {
        let source = RowProducts::fresh(65);
        let source_tail = source.frame_cache(64);
        let source_tail_plan = source
            .prepared_plan::<std::convert::Infallible>(64, || {
                Ok(Arc::new(ShapeData::new(Shape::Point(Point::new_raw_xy(
                    9.0, 11.0,
                )))))
            })
            .unwrap();
        let source_owner = source.owner_weak();
        let sequential = source.selected(64..65);
        let selected = source.selected([64, 0, 64]);
        drop(source);

        let sequential_tail = sequential.frame_cache(0);
        assert!(Arc::ptr_eq(&sequential_tail, &source_tail));
        let sequential_plan = sequential
            .prepared_plan::<std::convert::Infallible>(0, || panic!("warm source plan"))
            .unwrap();
        assert!(Arc::ptr_eq(&sequential_plan, &source_tail_plan));
        let mut operation = selected.operation();
        let first_tail = operation.frame_cache(0);
        let head = operation.frame_cache(1);
        let second_tail = operation.frame_cache(2);
        assert!(Arc::ptr_eq(&first_tail, &source_tail));
        assert!(Arc::ptr_eq(&first_tail, &second_tail));
        assert!(!Arc::ptr_eq(&first_tail, &head));
        let first_plan = operation
            .prepared_plan::<std::convert::Infallible>(0, || panic!("warm source plan"))
            .unwrap();
        let second_plan = operation
            .prepared_plan::<std::convert::Infallible>(2, || panic!("warm source plan"))
            .unwrap();
        assert!(Arc::ptr_eq(&first_plan, &source_tail_plan));
        assert!(Arc::ptr_eq(&first_plan, &second_plan));

        let chunks = selected
            .owner
            .chunks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(
            chunks
                .get(&0)
                .expect("head chunk remains allocated")
                .cells
                .len(),
            64
        );
        assert_eq!(
            chunks
                .get(&1)
                .expect("tail chunk remains allocated")
                .cells
                .len(),
            1
        );
        drop(chunks);
        assert!(source_owner.upgrade().is_some());

        drop(operation);
        drop(sequential);
        drop(selected);
        drop(sequential_tail);
        drop(source_tail);
        drop(source_tail_plan);
        assert!(source_owner.upgrade().is_none());
    }

    #[test]
    fn packed_scalar_size_uses_its_visible_coordinate_window() {
        let rows = 10_000;
        let array = PyGeometryArray::packed_lines(
            CoordSeq::try_from_vecs(
                (0..rows * 2).map(|value| value as f64).collect(),
                vec![0.0; rows * 2],
                None,
                None,
            )
            .unwrap(),
            crate::geometry::CsrOffsetColumn::try_new(
                (0..=rows).map(|row| row * 2).collect(),
                rows * 2,
            )
            .unwrap(),
            Space::default(),
        )
        .unwrap();
        let scalar = array.geometry_at(0).unwrap();

        assert!(
            scalar.heap_bytes() < array.heap_bytes(),
            "a packed scalar must not retain its whole parent coordinate payload"
        );
    }

    #[test]
    fn selected_row_products_do_not_charge_warmed_sibling_cells() {
        let source = RowProducts::fresh(128);
        source.frame_cache(0);
        source.frame_cache(1);
        source.frame_cache(64);
        let selected = source.selected([1, 1]);
        let unpopulated = RowProducts::fresh(128);
        let _ = unpopulated.operation().cell(1);
        unpopulated.frame_cache(1);
        let selected_without_products = unpopulated.selected([1, 1]);

        assert_eq!(
            selected.heap_bytes(),
            selected_without_products.heap_bytes(),
            "a logical row view must not charge cached products for unselected rows"
        );
    }

    #[test]
    fn row_product_size_matches_reference_and_visits_gather_once() {
        let source = RowProducts::fresh(512);
        for row in [1, 2, 63, 64, 65, 66, 127, 129, 191] {
            drop(source.frame_cache(row));
        }
        let window = source.selected(2..66);
        let gather_rows = [129, 65, 1, 129, 64, 1, 500];
        let gather = source.selected(gather_rows);
        assert!(matches!(
            window.selection.as_deref(),
            storage::RowSelectionRef::Window { start: 2, len: 64 }
        ));
        assert!(matches!(
            gather.selection.as_deref(),
            storage::RowSelectionRef::Gather(_)
        ));

        let identity_expected = prior_row_product_heap_bytes(&source);
        RowProducts::reset_gather_heap_size_visit_count();
        assert_eq!(source.heap_bytes(), identity_expected);
        assert_eq!(RowProducts::gather_heap_size_visit_count(), 0);

        let window_expected = prior_row_product_heap_bytes(&window);
        RowProducts::reset_gather_heap_size_visit_count();
        assert_eq!(window.heap_bytes(), window_expected);
        assert_eq!(RowProducts::gather_heap_size_visit_count(), 0);

        let gather_expected = prior_row_product_heap_bytes(&gather);
        RowProducts::reset_gather_heap_size_visit_count();
        assert_eq!(gather.heap_bytes(), gather_expected);
        assert_eq!(
            RowProducts::gather_heap_size_visit_count(),
            gather_rows.len()
        );
    }

    #[test]
    fn tiny_fresh_result_does_not_retain_a_huge_warmed_source_owner() {
        let source = RowProducts::fresh(100_000_000);
        let shape = Arc::new(ShapeData::new(Shape::Point(Point::new_raw_xy(7.0, 11.0))));
        let source_plan = source
            .prepared_plan::<std::convert::Infallible>(99_999_999, || Ok(Arc::clone(&shape)))
            .unwrap();
        let source_frame = source.frame_cache(99_999_999);
        let source_owner = source.owner_weak();
        let result = RowProducts::fresh(1);
        let source_counts = {
            let chunks = source.owner.chunks.lock().unwrap();
            let chunk = chunks
                .get(&(99_999_999 / ROWS_PER_CHUNK))
                .expect("warmed source chunk");
            (
                chunks.len(),
                usize::from(
                    chunk.cells[99_999_999 % ROWS_PER_CHUNK]
                        .prepared
                        .get()
                        .is_some(),
                ),
                usize::from(
                    chunk.cells[99_999_999 % ROWS_PER_CHUNK]
                        .frame
                        .get()
                        .is_some(),
                ),
            )
        };
        let result_counts = result.initialized_counts();
        let source_heap = source.heap_bytes();
        let result_heap = result.heap_bytes();

        assert_eq!(source.owner_strong_count(), 1);
        assert_eq!(result.owner_strong_count(), 1);
        assert_eq!(source_counts, (1, 1, 1));
        assert_eq!(result_counts, (0, 0, 0));
        assert!(source_heap > result_heap);
        println!(
            "row_product_diagnostic source_counts={source_counts:?} \
             result_counts={result_counts:?} source_heap={source_heap} \
             result_heap={result_heap} source_owner_strong={} \
             result_owner_strong={} source_alive_before_drop={}",
            source.owner_strong_count(),
            result.owner_strong_count(),
            source_owner.upgrade().is_some(),
        );

        drop(source_plan);
        drop(source_frame);
        drop(source);
        assert!(source_owner.upgrade().is_none());
        println!(
            "row_product_diagnostic source_alive_after_drop={}",
            source_owner.upgrade().is_some()
        );
    }

    #[test]
    fn duplicate_logical_rows_share_one_physical_cell() {
        let products = RowProducts::fresh(3).selected([2, 2]);
        let mut handle = products.operation();
        let (chunk, offset) = handle.cell(0);
        let first = (Arc::as_ptr(chunk), offset);
        let (chunk, offset) = handle.cell(1);
        let second = (Arc::as_ptr(chunk), offset);
        assert_eq!(first, second);
    }

    #[test]
    fn operation_resolves_each_sequential_chunk_once() {
        let products = RowProducts::fresh(192);
        let mut handle = products.operation();
        RowProducts::reset_directory_resolution_count();
        for row in 0..192 {
            drop(handle.frame_cache(row));
            drop(handle.frame_cache(row));
        }
        assert_eq!(RowProducts::directory_resolution_count(), 3);
    }

    #[test]
    fn prepared_and_frame_access_share_one_resolved_slot() {
        let products = RowProducts::fresh(1);
        let mut handle = products.operation();
        RowProducts::reset_directory_resolution_count();
        drop(
            handle
                .prepared_plan::<std::convert::Infallible>(0, || {
                    Ok(Arc::new(ShapeData::new(Shape::Point(Point::new_raw_xy(
                        1.0, 2.0,
                    )))))
                })
                .unwrap(),
        );
        drop(handle.frame_cache(0));
        assert_eq!(RowProducts::directory_resolution_count(), 1);
    }

    #[test]
    fn existing_only_cold_lookup_does_not_allocate() {
        let products = RowProducts::fresh(1_000_000);
        let mut handle = products.operation();
        RowProducts::reset_directory_resolution_count();
        assert!(handle.cached_prepared_plan(0).is_none());
        assert!(products.owner.chunks.lock().unwrap().is_empty());
        assert_eq!(RowProducts::directory_resolution_count(), 1);
    }

    #[test]
    fn point_selection_preserves_source_products_after_payload_rebasing() {
        use crate::py::row::RowGetItemContainer as _;

        let source = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![3.0, 7.0, 13.0], vec![5.0, 11.0, 17.0], None, None)
                .unwrap(),
            Space::default(),
        )
        .unwrap();
        let expected = source.row_products.frame_cache(1);
        let other = source.row_products.frame_cache(0);
        assert!(!Arc::ptr_eq(&expected, &other));
        for selected in [
            source.gather_logical_row_range(1..3).unwrap(),
            source.gather_logical_rows(&[1, 2]).unwrap(),
            source.slice_rows(1, 3, 1, 2).unwrap(),
            source.slice_rows(1, -1, -1, 2).unwrap(),
        ] {
            assert!(Arc::ptr_eq(
                &selected.row_products.frame_cache(0),
                &expected
            ));
            let duplicates = selected.gather_logical_rows(&[0, 0]).unwrap();
            assert!(Arc::ptr_eq(
                &duplicates.row_products.frame_cache(1),
                &expected
            ));
        }
    }

    #[test]
    fn nullable_point_windows_gathers_and_drop_missing_keep_source_products() {
        let present = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![11.0, 33.0, 44.0], vec![1.0, 3.0, 4.0], None, None)
                .unwrap(),
            Space::default(),
        )
        .unwrap();
        let source = PyGeometryArray::scatter_present_rows(
            &present,
            storage::ValidityMask::from_vec(5, vec![true, false, true, false, false])
                .expect("nullable source mask"),
        )
        .unwrap();
        let row_one = source.row_products.frame_cache(1);
        let row_three = source.row_products.frame_cache(3);
        let row_four = source.row_products.frame_cache(4);

        let window = source.gather_logical_row_range(1..5).unwrap();
        assert!(Arc::ptr_eq(&window.row_products.frame_cache(0), &row_one));
        assert!(Arc::ptr_eq(&window.row_products.frame_cache(2), &row_three));
        let nested = window.gather_logical_rows(&[2, 0, 2]).unwrap();
        assert!(Arc::ptr_eq(&nested.row_products.frame_cache(0), &row_three));
        assert!(Arc::ptr_eq(&nested.row_products.frame_cache(1), &row_one));
        assert!(Arc::ptr_eq(&nested.row_products.frame_cache(2), &row_three));
        let nested_xs = nested
            .logical_rows()
            .map(|row| {
                let LogicalRow::Present {
                    row: ShapeRow::Point(point),
                    ..
                } = row
                else {
                    panic!("nested present point selection retains point values");
                };
                point.x
            })
            .collect::<Vec<_>>();
        assert_eq!(nested_xs, [33.0, 11.0, 33.0]);

        let dropped = window.try_drop_missing().unwrap();
        assert!(Arc::ptr_eq(&dropped.row_products.frame_cache(0), &row_one));
        assert!(Arc::ptr_eq(
            &dropped.row_products.frame_cache(1),
            &row_three
        ));
        assert!(Arc::ptr_eq(&dropped.row_products.frame_cache(2), &row_four));
        drop(source);
        assert!(Arc::ptr_eq(
            &dropped.row_products.frame_cache(1),
            &row_three
        ));
        let GeometryArrayStorage::Packed(storage::PackedStorage::Points { coords, .. }) =
            dropped.storage()
        else {
            panic!("drop_missing keeps homogeneous points packed");
        };
        assert_eq!(coords.xs(), &[11.0, 33.0, 44.0]);
    }

    #[test]
    fn concurrent_packed_row_initialization_attempts_one_build() {
        const THREADS: usize = 8;

        let array = Arc::new(persistent_lines());
        let attempted_builds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let start = Arc::new(std::sync::Barrier::new(THREADS));
        let mut threads: Vec<_> = std::iter::repeat_with(|| {
            let array = Arc::clone(&array);
            let attempted_builds = Arc::clone(&attempted_builds);
            let start = Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                let mut products = array.row_products.operation();
                array
                    .prepared_row_with(&mut products, 0, array.storage().row(0), || {
                        attempted_builds.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        BoundsSeed::Unset
                    })
                    .unwrap()
                    .into_owned_plan()
            })
        })
        .take(THREADS)
        .collect();
        let first = threads
            .remove(0)
            .join()
            .expect("publication thread must finish");
        for thread in threads {
            assert!(Arc::ptr_eq(
                &first,
                &thread.join().expect("publication thread must finish")
            ));
        }
        assert_eq!(
            attempted_builds.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the bounds seed runs inside the one fallible initializer"
        );
    }

    #[test]
    fn failed_prepared_plan_build_can_be_retried() {
        let products = RowProducts::fresh(1);
        let shape = Arc::new(ShapeData::new(Shape::Point(Point::new_raw_xy(1.0, 2.0))));

        let Err(_) = products.prepared_plan::<crate::error::Error>(0, || {
            Err(crate::geometry::GeometryErrorKind::message(
                "transient prepared-plan failure",
            ))
        }) else {
            panic!("the first initializer attempt fails");
        };
        assert!(products.cached_prepared_plan(0).is_none());

        let retried = products
            .prepared_plan::<crate::error::Error>(0, || Ok(Arc::clone(&shape)))
            .expect("a failed initializer leaves the row available for retry");
        assert!(Arc::ptr_eq(retried.shape_arc(), &shape));
    }

    fn mixed_shapes() -> PyGeometryArray {
        PyGeometryArray::mixed_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(1.0, 2.0)),
                Shape::LineString(
                    LineSeq::try_new(
                        CoordSeq::try_from_vecs(vec![0.0, 1.0], vec![0.0, 1.0], None, None)
                            .unwrap(),
                    )
                    .expect("fixture line has two vertices"),
                ),
                Shape::Point(Point::new_raw_xy(3.0, 4.0)),
            ],
            Space::default(),
        )
        .unwrap()
    }

    #[test]
    fn mixed_storage_accounts_nested_shape_owners() {
        use crate::heap_size::HeapSize as _;

        let shape = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_vecs(vec![0.0, 1.0], vec![0.0, 1.0], None, None).unwrap(),
            )
            .unwrap(),
        );
        let array = PyGeometryArray::mixed_shapes(vec![shape.clone()], Space::default()).unwrap();
        let nested_owners = shape.heap_bytes().saturating_sub(shape.coordinate_bytes());
        let expected = crate::heap_size::ARC_CONTROL_BYTES
            + std::mem::size_of::<GeometryArrayStorage>()
            + shape.coordinate_bytes()
            + std::mem::size_of::<Shape>()
            + nested_owners;

        assert_eq!(array.storage().logical_heap_bytes(), expected);
    }

    #[test]
    fn mixed_geometry_at_shares_prepared_plan_shape_data_arc() {
        let array = mixed_shapes();
        let a = array.geometry_at(1).unwrap();
        let b = array.geometry_at(1).unwrap();
        assert!(
            Arc::ptr_eq(&a.shape, &b.shape),
            "arr[i] must reuse the array-side prepared plan's ShapeData Arc"
        );
        assert!(Arc::ptr_eq(&a.frame_cache(), &b.frame_cache()));
        // Different rows stay independent.
        let c = array.geometry_at(0).unwrap();
        assert!(!Arc::ptr_eq(&a.shape, &c.shape));
    }

    #[test]
    fn prepared_plan_factory_is_cold_once_and_lazy_when_warm() {
        let shape = Arc::new(ShapeData::new(Shape::Point(Point::new_raw_xy(1.0, 2.0))));
        let cold_products = RowProducts::fresh(1);
        let cold_calls = Cell::new(0);
        let cold_plan = cold_products
            .prepared_plan::<std::convert::Infallible>(0, || {
                cold_calls.set(cold_calls.get() + 1);
                Ok(Arc::clone(&shape))
            })
            .unwrap();
        assert_eq!(cold_calls.get(), 1);
        assert!(Arc::ptr_eq(cold_plan.shape_arc(), &shape));

        let warm_products = RowProducts::fresh(1);
        let warm_calls = Cell::new(0);
        let warm_plan = warm_products
            .prepared_plan::<std::convert::Infallible>(0, || {
                warm_calls.set(warm_calls.get() + 1);
                Ok(Arc::clone(&shape))
            })
            .unwrap();
        assert_eq!(warm_calls.get(), 1);
        let reused = warm_products
            .prepared_plan::<std::convert::Infallible>(0, || {
                panic!("warm prepared-plan factory was invoked")
            })
            .unwrap();
        assert!(Arc::ptr_eq(&warm_plan, &reused));
        assert_eq!(warm_calls.get(), 1);
    }

    #[test]
    fn warm_mixed_geometry_at_avoids_rebuilding_shape_data() {
        let line = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_vecs(
                    vec![0.0, 1.0],
                    vec![0.0, 1.0],
                    Some(vec![2.0, 3.0]),
                    Some(vec![4.0, 5.0]),
                )
                .unwrap(),
            )
            .expect("fixture line has XYZM vertices"),
        );
        let array = PyGeometryArray::mixed_shapes(
            vec![
                line.clone(),
                Shape::Point(Point::new_raw_xy(3.0, 4.0)),
                line.clone(),
            ],
            Space::default(),
        )
        .unwrap()
        .with_missing_mask(Some(
            storage::ValidityMask::from_vec(3, vec![false, true, false]).expect("validity length"),
        ))
        .unwrap();

        let cold = array.geometry_at(0).unwrap();
        let (_, eager_allocations) = allocation_count(|| Arc::new(ShapeData::new(line.clone())));
        let (warm, warm_allocations) = allocation_count(|| array.geometry_at(0).unwrap());
        assert!(Arc::ptr_eq(&cold.shape, &warm.shape));
        assert!(warm_allocations < eager_allocations);
    }

    #[test]
    fn clones_slices_and_scalar_extraction_share_row_slots() {
        let array = points();
        let clone = array.clone();
        assert!(Arc::ptr_eq(
            &array.row_products.frame_cache(1),
            &clone.row_products.frame_cache(1)
        ));

        let slice = array.gather_logical_rows(&[2, 0]).unwrap();
        assert!(Arc::ptr_eq(
            &array.row_products.frame_cache(2),
            &slice.row_products.frame_cache(0)
        ));
        let extracted = slice.geometry_at(0).unwrap();
        assert!(Arc::ptr_eq(
            &extracted.frame_cache(),
            &array.row_products.frame_cache(2)
        ));
    }

    #[test]
    fn array_retag_shares_storage_and_refreshes_interpretation_products() {
        let array = points();
        let retagged = array.retag_frame(
            Space::new_planar(Some(crs_arc_static("EPSG:4326")), None).expect("valid test frame"),
        );
        assert!(Arc::ptr_eq(array.storage_arc(), retagged.storage_arc()));
        for row in 0..array.len() {
            assert!(!Arc::ptr_eq(
                &array.row_products.frame_cache(row),
                &retagged.row_products.frame_cache(row)
            ));
        }
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn with_space_admits_selected_packed_polygon_regions_without_unpacking(
        #[case] model: GeometryModel,
    ) {
        use crate::geometry::types::SurfaceSide;
        use crate::py::space::PySpace;

        crate::test_support::initialize_python();
        let polygon =
            crate::io::parse_wkt("POLYGON ZM ((0 0 1 2, 0 10 3 4, 10 10 5 6, 10 0 7 8, 0 0 1 2))")
                .unwrap();
        let source = PyGeometryArray::from_storage(
            PyGeometryArray::storage_from_shapes(vec![polygon.clone(), polygon]).unwrap(),
            Space::new_planar(Some(crs_arc_static("OGC:CRS84")), None).unwrap(),
        )
        .unwrap()
        .with_missing_mask(Some(
            storage::ValidityMask::from_vec(2, vec![false, true]).unwrap(),
        ))
        .unwrap()
        .gather_logical_rows(&[0, 1, 0])
        .unwrap();
        let target = PySpace {
            value: Space::new(source.frame.frame().clone(), model).unwrap(),
        };
        let result =
            pyo3::Python::attach(|py| source.with_space(py, &target, false, None)).unwrap();
        let (
            storage::GeometryArrayStorage::Packed(storage::PackedStorage::Polygons {
                coords: source_coords,
                ..
            }),
            storage::GeometryArrayStorage::Packed(storage::PackedStorage::Polygons {
                coords: result_coords,
                ..
            }),
        ) = (source.storage(), result.storage())
        else {
            panic!("reinterpretation preserves packed polygon storage");
        };
        assert!(Arc::ptr_eq(source_coords, result_coords));
        assert_eq!(result.len(), 3);
        assert!(result.rows.missing().unwrap().is_missing(1));
        for row in [0, 2] {
            let before = source.geometry_at(row).unwrap();
            let after = result.geometry_at(row).unwrap();
            let (Shape::Polygon(before), Shape::Polygon(after)) =
                (before.shape.shape(), after.shape.shape())
            else {
                panic!("reinterpretation preserves present polygon rows");
            };
            assert_eq!(before.ring_interior(0), None);
            assert_eq!(after.ring_interior(0), Some(SurfaceSide::Left));
            assert_eq!(
                before.shell().unwrap().coords(),
                after.shell().unwrap().coords()
            );
        }
    }

    #[test]
    fn retagged_gathered_scalars_acquire_independent_interpretation_products() {
        let source = points().gather_logical_rows(&[2, 2, 1]).unwrap();
        let before = source.row_products.initialized_counts();
        let retagged = source.retag_frame(Space::planar(Frame::Crs(crs_arc_static("EPSG:4326"))));

        assert!(
            !source
                .row_products
                .shares_owner_with(&retagged.row_products)
        );
        assert_eq!(before, source.row_products.initialized_counts());
        assert_eq!(retagged.row_products.initialized_counts(), (0, 0, 0));
        let first = retagged.geometry_at(0).unwrap();
        let duplicate = retagged.geometry_at(1).unwrap();
        let source_row = source.geometry_at(0).unwrap();
        assert_eq!(first.product_row, 0);
        assert_eq!(duplicate.product_row, 1);
        assert!(!Arc::ptr_eq(&first.frame_cache(), &duplicate.frame_cache()));
        assert!(!Arc::ptr_eq(
            &first.frame_cache(),
            &source_row.frame_cache()
        ));
        assert_eq!(source.row_products.initialized_counts(), (1, 0, 1));
    }

    #[test]
    fn retags_do_not_reuse_other_interpretations_keyed_products() {
        let geodesic = geographiclib_rs::Geodesic::wgs84();
        let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(
            &geodesic,
            4,
            crate::geographic::GeographicFrame::crs84(),
        );
        let a = mixed_shapes().retag_frame(Space::planar(Frame::Crs(crs_arc_static("EPSG:4326"))));
        let prepared_a = a
            .prepared_row(1, a.storage().row(1))
            .unwrap()
            .into_owned_plan();
        let cache_a = a.row_products.frame_cache(1);
        let admission_a = crate::geometry::GeographicPrepared::try_new(
            &prepared_a,
            &cache_a,
            metric.chart_frame(),
        )
        .unwrap();
        let index_a = prepared_a
            .chart_line_index(
                &cache_a,
                "EPSG:4326",
                6_378_137.0,
                1.0 / 298.257_223_563,
                4,
                &metric,
                admission_a,
            )
            .expect("first keyed line index");

        let b = a.retag_frame(Space::planar(Frame::Crs(crs_arc_static("EPSG:4269"))));
        let prepared_b = b
            .prepared_row(1, b.storage().row(1))
            .unwrap()
            .into_owned_plan();
        let cache_b = b.row_products.frame_cache(1);
        assert!(!Arc::ptr_eq(&prepared_a, &prepared_b));
        assert!(!Arc::ptr_eq(&cache_a, &cache_b));
        let admission_b = crate::geometry::GeographicPrepared::try_new(
            &prepared_b,
            &cache_b,
            metric.chart_frame(),
        )
        .unwrap();
        let index_b = prepared_b
            .chart_line_index(
                &cache_b,
                "EPSG:4269",
                6_378_137.0,
                1.0 / 298.257_222_101,
                4,
                &metric,
                admission_b,
            )
            .expect("retagged keyed line index");
        assert!(!Arc::ptr_eq(&index_a, &index_b));

        let back_to_a = b.retag_frame(Space::planar(Frame::Crs(crs_arc_static("EPSG:4326"))));
        let cache_a2 = back_to_a.row_products.frame_cache(1);
        assert!(!Arc::ptr_eq(&cache_a, &cache_a2));
        let admission_a2 = crate::geometry::GeographicPrepared::try_new(
            &prepared_a,
            &cache_a2,
            metric.chart_frame(),
        )
        .unwrap();
        let index_a2 = prepared_a
            .chart_line_index(
                &cache_a2,
                "EPSG:4326",
                6_378_137.0,
                1.0 / 298.257_223_563,
                4,
                &metric,
                admission_a2,
            )
            .expect("restored keyed line index");
        assert!(!Arc::ptr_eq(&index_a, &index_a2));
    }

    #[test]
    fn cold_owner_allocates_chunks_only_for_touched_rows() {
        let array = points();
        assert!(array.row_products.owner.chunks.lock().unwrap().is_empty());
        drop(array.row_products.frame_cache(0));
        assert_eq!(array.row_products.owner.chunks.lock().unwrap().len(), 1);
        let gathered = array.gather_logical_rows(&[2, 0]).unwrap();
        assert!(Arc::ptr_eq(
            &array.row_products.owner,
            &gathered.row_products.owner
        ));
    }

    #[test]
    fn planar_metric_for_selected_rows_initializes_no_products() {
        let source = points();
        let array = source.gather_logical_rows(&[0, 1, 0]).unwrap();
        let probe = PreparedPlan::new(Shape::Point(Point::new_raw_xy(4.0, 4.0)));
        let mut rows = array.row_operation();

        for row in rows.present_rows() {
            let data = rows.prepared(row).unwrap();
            crate::broadcast::pair_distance_planar(1.0, &data, &probe).unwrap();
        }

        assert_eq!(array.row_products.initialized_counts(), (0, 0, 0));
    }

    #[test]
    fn duplicate_selections_share_only_admitted_frame_cells() {
        let array = points().gather_logical_rows(&[1, 1, 2, 0, 1]).unwrap();
        let first = array.row_products.frame_cache(0);
        let duplicate = array.row_products.frame_cache(1);
        let refined = array.row_products.frame_cache(2);

        assert!(Arc::ptr_eq(&first, &duplicate));
        assert!(!Arc::ptr_eq(&first, &refined));
        assert_eq!(array.row_products.initialized_counts(), (1, 0, 2));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geodesic_metric_initializes_only_refined_duplicate_row() {
        let array = points().gather_logical_rows(&[1, 1, 2]).unwrap();
        let probe = PreparedPlan::new(Shape::Point(Point::new_raw_xy(3.0, 3.0)));
        let probe_cache = FrameDependentCaches::default();
        let model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let resolved = crate::crs::ResolvedMetric::from_model(&model).unwrap();
        let crate::crs::ResolvedMetric::Geodesic(metric) = &resolved else {
            panic!("EPSG:4326 resolves geodesically")
        };

        for row in [0, 1] {
            let data = PreparedRow::transient(array.storage().row(row)).unwrap();
            crate::broadcast::pair_distance_geodesic(
                metric,
                &data,
                &array.row_products.frame_cache(row),
                &probe,
                &probe_cache,
            )
            .unwrap();
        }

        assert_eq!(array.row_products.initialized_counts(), (1, 0, 1));
    }
}

#[cfg(test)]
mod prepared_row_ownership_tests {
    use super::*;
    use crate::array::{CoordSeq, CsrOffsetColumn, PolygonLevel, RingLevel};
    use crate::geometry::space::Space;
    use crate::geometry::storage::areal::PolygonRegions;
    use crate::geometry::{Point, uses_linear_plan_for_len};

    fn lines(vertices: usize) -> PyGeometryArray {
        let coords = CoordSeq::try_from_vecs(
            (0..vertices).map(|value| value as f64).collect(),
            vec![0.0; vertices],
            None,
            None,
        )
        .unwrap();
        PyGeometryArray::packed_lines(
            coords,
            CsrOffsetColumn::try_new(vec![0, vertices], vertices).unwrap(),
            Space::default(),
        )
        .unwrap()
    }

    fn many_short_rings() -> PyGeometryArray {
        let ring_count = 34_usize;
        let mut xs = Vec::with_capacity(ring_count.saturating_mul(3));
        let mut ys = Vec::with_capacity(ring_count.saturating_mul(3));
        let mut ring_ends = Vec::with_capacity(ring_count.saturating_add(1));
        ring_ends.push(0);
        for ring in 0..ring_count {
            let x = ring as f64;
            xs.extend([x, x + 1.0, x + 1.0]);
            ys.extend([0.0, 0.0, 1.0]);
            ring_ends.push(xs.len());
        }
        let coords = CoordSeq::try_from_vecs(xs, ys, None, None).unwrap();
        PyGeometryArray::packed_polygons(
            coords.clone(),
            CsrOffsetColumn::<RingLevel>::try_new(ring_ends, coords.len()).unwrap(),
            CsrOffsetColumn::<PolygonLevel>::try_new(vec![0, ring_count], ring_count).unwrap(),
            PolygonRegions::Planar,
            Space::default(),
        )
        .unwrap()
    }

    #[test]
    fn packed_row_persistence_matches_the_execution_plan_boundary() {
        let linear = lines(3);
        assert!(uses_linear_plan_for_len(2));
        assert!(linear.row_products.owner.chunks.lock().unwrap().is_empty());
        drop(linear.prepared_row(0, linear.storage().row(0)).unwrap());
        assert!(linear.row_products.owner.chunks.lock().unwrap().is_empty());

        let nonlinear = lines(34);
        assert!(!uses_linear_plan_for_len(33));
        let first = nonlinear
            .prepared_row(0, nonlinear.storage().row(0))
            .unwrap();
        assert_eq!(nonlinear.row_products.owner.chunks.lock().unwrap().len(), 1);
        let second = nonlinear
            .prepared_row(0, nonlinear.storage().row(0))
            .unwrap();
        assert!(matches!(first, PreparedRow::Owned(_)));
        assert!(matches!(second, PreparedRow::Owned(_)));

        // A short shell with many holes is non-linear because of hole count,
        // not because any individual ring crosses the length threshold.
        let mut xs = vec![0.0, 1.0, 1.0, 0.0, 0.0];
        let mut ys = vec![0.0, 0.0, 1.0, 1.0, 0.0];
        let mut ring_offsets = vec![0_usize, 5];
        for hole in 0..33 {
            let x = 2.0 + f64::from(hole);
            xs.extend([x, x + 0.5, x + 0.5, x, x]);
            ys.extend([0.0, 0.0, 0.5, 0.5, 0.0]);
            ring_offsets.push(ring_offsets.last().copied().unwrap() + 5);
        }
        let polygons = PyGeometryArray::packed_polygons(
            CoordSeq::try_from_vecs(xs, ys, None, None).unwrap(),
            CsrOffsetColumn::<RingLevel>::try_new(ring_offsets, 170).unwrap(),
            CsrOffsetColumn::<PolygonLevel>::try_new(vec![0, 34], 34).unwrap(),
            PolygonRegions::Planar,
            Space::default(),
        )
        .unwrap();
        assert!(uses_linear_plan_for_len(4));
        assert!(!uses_linear_plan_for_len(33));
        drop(polygons.prepared_row(0, polygons.storage().row(0)).unwrap());
        assert_eq!(polygons.row_products.owner.chunks.lock().unwrap().len(), 1);
    }

    #[test]
    fn failed_packed_plan_initialization_retries_the_row_builder() {
        let source = many_short_rings();
        let mut products = source.row_products.operation();
        let seed_calls = std::cell::Cell::new(0_usize);
        for _ in 0..2 {
            let Err(_) =
                source.prepared_row_with(&mut products, 0, source.storage().row(0), || {
                    seed_calls.set(seed_calls.get().saturating_add(1));
                    BoundsSeed::Unset
                })
            else {
                panic!("short rings fail during packed plan materialization");
            };
            assert!(products.cached_prepared_plan(0).is_none());
        }
        assert_eq!(seed_calls.get(), 2);
    }

    #[test]
    fn packed_geometry_at_reuses_an_initialized_prepared_plan() {
        let array = lines(34);
        let plan = array
            .prepared_row(0, array.storage().row(0))
            .unwrap()
            .into_owned_plan();
        let geometry = array.geometry_at(0).unwrap();
        let extracted = geometry.prepared_plan();
        assert!(Arc::ptr_eq(&plan, &extracted));
        assert!(Arc::ptr_eq(
            &geometry.frame_cache(),
            &array.row_products.frame_cache(0)
        ));
    }

    #[test]
    fn transient_point_conversion_preserves_shape_and_bounds() {
        let array = PyGeometryArray::packed_points(
            CoordSeq::try_from_vecs(vec![2.0], vec![3.0], None, None).unwrap(),
            Space::default(),
        )
        .unwrap();
        let prepared = array
            .prepared_row(0, array.storage().row(0))
            .unwrap()
            .into_owned_plan();
        assert!(matches!(prepared.shape(), Shape::Point(Point { x, y, .. })
            if (x - 2.0).abs() < f64::EPSILON && (y - 3.0).abs() < f64::EPSILON));
        assert_eq!(
            prepared.bounds(),
            Some(crate::geometry::Bounds::new_raw(2.0, 3.0, 2.0, 3.0))
        );
        assert!(array.row_products.owner.chunks.lock().unwrap().is_empty());
    }

    #[test]
    fn unseeded_transient_computes_its_bounds() {
        let array = lines(3);
        let prepared = PreparedRow::transient(array.storage().row(0)).unwrap();
        assert_eq!(
            prepared.bounds(),
            Some(crate::geometry::Bounds::new_raw(0.0, 0.0, 2.0, 0.0))
        );
    }

    #[test]
    fn array_dwithin_unknown_bounds_stay_lazy() {
        let array = PyGeometryArray::mixed_shapes(
            vec![Shape::LineString(
                crate::geometry::LineSeq::try_new(
                    CoordSeq::try_from_vecs(vec![0.0, 1.0], vec![0.0, 1.0], None, None).unwrap(),
                )
                .expect("fixture line has two vertices"),
            )],
            Space::default(),
        )
        .unwrap();
        let seed = array.row_bounds_seed(0);
        assert!(matches!(seed, BoundsSeed::Unset));

        // The array dwithin lane reuses an existing plan or builds a transient
        // one. Unset must not become a cached empty bound.
        let mut rows = array.row_operation();
        let prepared = rows
            .warm_prepared_at_with_seed(0, array.storage().row(0), seed)
            .unwrap();
        assert_eq!(
            prepared.bounds(),
            Some(crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0))
        );
        assert_eq!(array.row_products.initialized_counts(), (0, 0, 0));
    }

    #[test]
    fn one_warm_packed_row_has_one_shared_owner() {
        let array = lines(34);
        let source_size = crate::HeapSize::heap_bytes(&array);
        let owned = array
            .prepared_row(0, array.storage().row(0))
            .unwrap()
            .into_owned_plan();
        let warm_size = crate::HeapSize::heap_bytes(&array);
        assert!(warm_size > source_size);
        let chunks = array.row_products.owner.chunks.lock().unwrap();
        assert!(Arc::ptr_eq(
            &owned,
            chunks.get(&0).unwrap().cells[0].prepared.get().unwrap()
        ));
        assert_eq!(chunks.len(), 1);
    }

    #[test]
    fn warm_row_preparation_reuses_the_existing_plan() {
        let array = lines(34);
        let existing = array
            .prepared_row(0, array.storage().row(0))
            .unwrap()
            .into_owned_plan();
        let mut rows = array.row_operation();
        let prepared = rows
            .warm_prepared_at_with_seed(0, array.storage().row(0), BoundsSeed::Unset)
            .unwrap();
        let PreparedRow::Owned(prepared) = prepared else {
            panic!("a warmed row returns its shared prepared plan");
        };

        assert!(Arc::ptr_eq(&existing, &prepared));
        assert_eq!(array.row_products.initialized_counts(), (1, 1, 0));
    }

    #[test]
    fn transient_non_disjoint_overlay_does_not_retain_packed_rows() {
        let left = lines(34);
        let right = lines(34);
        let cold_left = crate::HeapSize::heap_bytes(&left);
        let cold_right = crate::HeapSize::heap_bytes(&right);

        for _ in 0..5 {
            let left_row = left.storage().row(0);
            let right_row = right.storage().row(0);
            let left_bounds = left_row.quick_bounds();
            let right_bounds = right_row.quick_bounds();
            assert!(
                !left_row
                    .try_with_shape(|left| right_row.try_with_shape(|right| left.disjoint(right)))
                    .unwrap()
            );

            let left_data = left
                .warm_prepared_row_or_transient(0, left_row, left_bounds)
                .unwrap();
            let right_data = right
                .warm_prepared_row_or_transient(0, right_row, right_bounds)
                .unwrap();
            drop(
                left_data
                    .intersection(&right_data, crate::geometry::Strictness::Lenient)
                    .unwrap(),
            );
        }

        assert_eq!(crate::HeapSize::heap_bytes(&left), cold_left);
        assert_eq!(crate::HeapSize::heap_bytes(&right), cold_right);
        assert!(left.row_products.owner.chunks.lock().unwrap().is_empty());
        assert!(right.row_products.owner.chunks.lock().unwrap().is_empty());
    }

    #[test]
    fn handle_conversion_is_borrowed_not_rebuilt() {
        let shape = PreparedPlan::new(Shape::Point(Point::new_raw_xy(1.0, 2.0)));
        let source = Arc::new(shape);
        let prepared = PreparedRow::Shared(&source).into_owned_plan();
        assert!(Arc::ptr_eq(&source, &prepared));
    }
}
