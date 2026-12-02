
use super::*;

fn parse_compact_floor(
    depth: Option<&Bound<'_, PyAny>>,
    label: &str,
    parameter: &str,
    min: i64,
    max: i64,
) -> PyResult<u8> {
    let value = match depth {
        Some(value) if !value.is_none() => py_i64_required(label, value)?,
        _ => min,
    };
    checked_depth(value, label, parameter, min, max)
}

pub(super) trait CellArrayGrid: GridCell {
    fn from_validated_id(id: u64) -> Self;
    fn parse_depth(value: &Bound<'_, PyAny>) -> PyResult<u8>;
    fn parse_compact_floor(depth: Option<&Bound<'_, PyAny>>) -> PyResult<u8>;
    fn compact_cells(cells: Vec<Self>, floor: u8) -> Vec<Self> {
        cell_set::compact_with_floor(cells, floor).into_public_vec()
    }
    fn compact_ids(ids: Vec<u64>, floor: u8) -> Vec<u64> {
        let cells = ids.into_iter().map(Self::from_validated_id).collect();
        Self::compact_cells(cells, floor)
            .into_iter()
            .map(Self::public_key)
            .collect()
    }
    fn uncompact_cells(cells: Vec<Self>, depth: u8) -> crate::error::Result<Vec<Self>> {
        Ok(cell_set::uncompact(&cells, depth)?.into_public_vec())
    }
    fn uncompact_floor_token(cell: &Self) -> String;
}

enum ChildrenAdmission {
    AllMissing(ListArray),
    Present(Option<ValidityMask>),
}

enum ParentAdmission {
    AllMissing(PyCellArray),
    Present,
}

fn cell_children_groups<G: CellArrayGrid>(
    cells: &PyCellArray,
    depth: Option<u8>,
    missing: Option<ValidityMask>,
) -> Result<ListArray, CellArrayError> {
    if let Some(target) = depth
        && cells.logical_cells::<G>().any(|cell| target < cell.depth())
    {
        return Err(CellArrayError::Geometry(format!(
            "children {} must be >= cell {}",
            G::DEPTH_NAME,
            G::DEPTH_NAME
        )));
    }

    let mut builder = crate::CsrBuilder::<u64>::with_capacity(0, cells.len());
    for row in 0..cells.len() {
        if cells.is_row_missing(row) {
            builder.push_row(std::iter::empty::<u64>())?;
            continue;
        }
        let cell = G::from_validated_id(cells.id_at(row));
        let target = depth.or_else(|| {
            cell.depth()
                .checked_add(1)
                .filter(|target| *target <= G::MAX_DEPTH)
        });
        let Some(target) = target else {
            builder.push_row(std::iter::empty::<u64>())?;
            continue;
        };
        builder.push_row(
            cell.children_to(target)?
                .into_iter()
                .map(GridCell::hash_key),
        )?;
    }
    let (ids, offsets) = builder.finish();
    Ok(ListArray::from_cell_flat(
        cells.kind(),
        ids,
        offsets,
        missing,
    )?)
}

/// Compact already-validated raw H3 cell IDs directly without re-validating
/// through `h3o::CellIndex::try_from`, returning IDs in ascending `public_key`
/// (raw `u64`) order identical to `cell_set::compact_with_floor`.
fn compact_h3_raw_ids(mut ids: Vec<u64>, floor: u8) -> Vec<u64> {
    const BASE_PENTAGONS_LO: u64 = 0x8402_0040_0100_4010; // base cells 0..=63
    const BASE_PENTAGONS_HI: u64 = 0x0020_0802_0008_0100; // base cells 64..=127
    const H3_LOW_52_MASK: u64 = (1_u64 << 52) - 1;
    const H3_DIRS_MASK: u64 = 0x0000_1FFF_FFFF_FFFF;
    const H3_RES_MASK: u64 = 0xF_u64 << 52;

    #[inline]
    const fn res(id: u64) -> u8 {
        ((id >> 52) & 0xF) as u8
    }

    #[inline]
    const fn unused_mask(r: u8) -> u64 {
        (1_u64 << (15_u8.wrapping_sub(r).wrapping_mul(3))).wrapping_sub(1)
    }

    #[inline]
    const fn range_min(id: u64) -> u64 {
        let r = res(id);
        (id & !unused_mask(r)) & H3_LOW_52_MASK
    }

    #[inline]
    const fn range_max(id: u64) -> u64 {
        let r = res(id);
        ((id & !unused_mask(r)) & H3_LOW_52_MASK) | unused_mask(r)
    }

    #[inline]
    const fn is_pentagon(id: u64, r: u8) -> bool {
        let base = ((id >> 45) & 0x7F) as u32;
        let base_is_pent = if base < 64 {
            (BASE_PENTAGONS_LO >> base) & 1 != 0
        } else {
            (BASE_PENTAGONS_HI >> base.wrapping_sub(64)) & 1 != 0
        };
        if !base_is_pent {
            return false;
        }
        let unused_shift = (15_u8.wrapping_sub(r) as u32).wrapping_mul(3);
        ((id & H3_DIRS_MASK) >> unused_shift) == 0
    }

    let Some(&first) = ids.first() else {
        return ids;
    };
    let first_res = res(first);
    let uniform_res = ids.iter().all(|&id| res(id) == first_res);
    if uniform_res {
        // At a single resolution, mode, resolution, and unused trailing bits
        // are identical for every cell, so raw u64 order IS range_min order.
        ids.sort_unstable();
        ids.dedup();
    } else {
        ids.sort_unstable_by(|&a, &b| {
            range_min(a)
                .cmp(&range_min(b))
                .then_with(|| range_max(b).cmp(&range_max(a)))
        });
        ids.dedup();
    }

    let mut out: Vec<u64> = Vec::with_capacity(ids.len());
    let mut last_range_max = 0_u64;
    for id in ids {
        if !uniform_res && !out.is_empty() && range_min(id) <= last_range_max {
            // Since inputs are sorted by ascending range_min (ancestors first),
            // any overlapping successor is strictly contained in `out.last()`.
            continue;
        }
        out.push(id);
        let mut cur = id;
        let mut r = if uniform_res { first_res } else { res(cur) };
        if !uniform_res {
            last_range_max = range_max(cur);
        }
        while r > floor {
            // Both hexagon parents (digits 0..=6) and pentagon parents
            // (digits 0, 2..=6) always end their sorted child run at digit 6.
            let digit_shift = u32::from(15_u8.wrapping_sub(r)).wrapping_mul(3);
            if ((cur >> digit_shift) & 7) != 6 {
                break;
            }
            let parent_r = r.wrapping_sub(1);
            let parent_unused = unused_mask(parent_r);
            let parent = (cur & !H3_RES_MASK) | (u64::from(parent_r) << 52) | parent_unused;
            let count = if is_pentagon(parent, parent_r) {
                6_usize
            } else {
                7_usize
            };
            if out.len() < count {
                break;
            }
            let tail_start = out.len().wrapping_sub(count);
            let prefix_mask = H3_RES_MASK | (H3_LOW_52_MASK & !parent_unused);
            let expected_prefix = cur & prefix_mask;
            #[expect(
                clippy::indexing_slicing,
                reason = "out.len() >= count was checked above"
            )]
            let tail = &out[tail_start..];
            if !tail
                .iter()
                .all(|&cell| (cell & prefix_mask) == expected_prefix)
            {
                break;
            }
            out.truncate(tail_start);
            out.push(parent);
            cur = parent;
            r = parent_r;
            if !uniform_res {
                last_range_max = range_max(cur);
            }
        }
    }
    // Public order for H3Cell is ascending raw u64 (`CellIndex::public_key`).
    out.sort_unstable();
    out
}

impl CellArrayGrid for h3o::CellIndex {
    fn from_validated_id(id: u64) -> Self {
        Self::try_from(id).expect("ids validated at construction")
    }

    fn parse_depth(value: &Bound<'_, PyAny>) -> PyResult<u8> {
        super::h3::parse_h3_resolution(value).map(Into::into)
    }

    fn parse_compact_floor(depth: Option<&Bound<'_, PyAny>>) -> PyResult<u8> {
        parse_compact_floor(
            depth,
            "H3 min_resolution",
            "min_resolution",
            0,
            i64::from(H3_MAX_RESOLUTION),
        )
    }

    fn compact_ids(ids: Vec<u64>, floor: u8) -> Vec<u64> {
        compact_h3_raw_ids(ids, floor)
    }

    fn uncompact_floor_token(cell: &Self) -> String {
        cell.to_string()
    }
}

impl CellArrayGrid for CellId {
    fn from_validated_id(id: u64) -> Self {
        Self::from_raw(id).expect("ids validated at construction")
    }

    fn parse_depth(value: &Bound<'_, PyAny>) -> PyResult<u8> {
        super::s2::parse_s2_level(value)
    }

    fn parse_compact_floor(depth: Option<&Bound<'_, PyAny>>) -> PyResult<u8> {
        let value = match depth {
            Some(value) if !value.is_none() => py_i64_required("S2 min_level", value)?,
            _ => 0,
        };
        super::s2::parse_s2_min_level_value(value)
    }

    fn uncompact_floor_token(cell: &Self) -> String {
        cell.token()
    }
}

impl CellArrayGrid for Tile {
    fn from_validated_id(id: u64) -> Self {
        Self::from_id(id).expect("ids validated at construction")
    }

    fn parse_depth(value: &Bound<'_, PyAny>) -> PyResult<u8> {
        super::tiles::parse_tile_zoom(value)
    }

    fn parse_compact_floor(depth: Option<&Bound<'_, PyAny>>) -> PyResult<u8> {
        parse_compact_floor(
            depth,
            "tile min_zoom",
            "min_zoom",
            0,
            i64::from(TILE_MAX_ZOOM),
        )
    }

    fn uncompact_floor_token(cell: &Self) -> String {
        cell.quadkey()
    }
}

impl CellArrayGrid for Geohash {
    fn from_validated_id(id: u64) -> Self {
        super::grid_kind::geohash_from_identity_key(id).expect("ids validated at construction")
    }

    fn parse_depth(value: &Bound<'_, PyAny>) -> PyResult<u8> {
        super::geohash::parse_geohash_precision(value)
    }

    fn parse_compact_floor(depth: Option<&Bound<'_, PyAny>>) -> PyResult<u8> {
        parse_compact_floor(
            depth,
            "geohash min_precision",
            "min_precision",
            1,
            i64::from(GEOHASH_MAX_PRECISION),
        )
    }

    fn uncompact_floor_token(cell: &Self) -> String {
        cell.token()
    }
}

enum CellSetOp {
    Union,
    Intersection,
    Difference,
}

impl PyCellArray {
    fn set_algebra(&self, py: Python<'_>, other: &Self, op: CellSetOp) -> PyResult<Self> {
        let kind = self.kind();
        if kind != other.kind() {
            return Err(GeometryError::new_err(format!(
                "cell types must match, got {} and {}",
                kind.class_name(),
                other.kind().class_name()
            )));
        }
        let left = self.clone();
        let right = other.clone();
        Ok(py.detach(move || {
            dispatch_cell_grid!(&left, G, {
                let left_set =
                    cell_set::CanonicalCellSet::new(left.map_logical_cells::<G, _>(|cell| cell));
                let right_set =
                    cell_set::CanonicalCellSet::new(right.map_logical_cells::<G, _>(|cell| cell));
                let out = match op {
                    CellSetOp::Union => cell_set::union(left_set, right_set),
                    CellSetOp::Intersection => cell_set::intersection(&left_set, &right_set),
                    CellSetOp::Difference => cell_set::difference(&left_set, &right_set),
                };
                Self::from_ids(kind, Self::ids_from_cells(out.into_public_vec()))
            })
        }))
    }

    fn ids_from_cells<G: GridCell>(cells: Vec<G>) -> Vec<u64> {
        cells.into_iter().map(GridCell::hash_key).collect()
    }

    pub(super) fn numpy_array_kind(
        &self,
        py: Python<'_>,
        dtype: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<CellNumpyArrayKind> {
        use numpy::PyArrayDescrMethods as _;

        // Omitted dtype and explicit None both mean the grid default.
        let Some(dtype) = requested_dtype(py, dtype)? else {
            return Ok(
                if self.kind() == GridKind::GeohashCell || self.has_missing(py) {
                    CellNumpyArrayKind::Objects
                } else {
                    CellNumpyArrayKind::Ids {
                        dtype: None,
                        native: true,
                    }
                },
            );
        };
        let kind = dtype.kind();
        let itemsize = dtype.itemsize();
        if kind == b'O' {
            Ok(CellNumpyArrayKind::Objects)
        } else if kind == b'u' && itemsize == size_of::<u64>() {
            if self.kind() == GridKind::GeohashCell {
                return Err(GeometryError::new_err(
                    "geohash CellArray has string tokens, not public uint64 ids; use dtype=object or .token",
                ));
            }
            if self.has_missing(py) {
                return Err(GeometryError::new_err(
                    "masked CellArray cannot be exported as uint64",
                ));
            }
            Ok(CellNumpyArrayKind::Ids {
                native: dtype.is_native_byteorder().unwrap_or(true),
                dtype: Some(dtype.into_any().unbind()),
            })
        } else {
            Err(GeometryError::new_err(
                "dtype must be uint64, object, or None",
            ))
        }
    }

    pub(super) fn object_numpy_array(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        object_array(py, self.to_cell_list(py)?)
    }

    fn hierarchy_predicate(
        &self,
        py: Python<'_>,
        other: &Bound<'_, PyAny>,
        intersects: bool,
    ) -> PyResult<Py<PyAny>> {
        let kind = self.kind();
        let values = if let Ok(other) = other.cast::<Self>() {
            let other = other.borrow();
            if kind != other.kind() {
                return Err(GeometryError::new_err(format!(
                    "cell types must match, got {} and {}",
                    kind.class_name(),
                    other.kind().class_name()
                )));
            }
            if self.len() != other.len() {
                return Err(GeometryError::new_err(format!(
                    "cell arrays must have equal lengths, got {} and {}",
                    self.len(),
                    other.len()
                )));
            }
            let left = self;
            let right = &*other;
            py.detach(|| {
                dispatch_cell_grid!(left, G, {
                    let mut values = Vec::with_capacity(left.len());
                    for row in 0..left.len() {
                        let value = if left.is_row_missing(row) || right.is_row_missing(row) {
                            false
                        } else {
                            let left = G::from_validated_id(left.id_at(row));
                            let right = G::from_validated_id(right.id_at(row));
                            left.contains_cell(right) || (intersects && right.contains_cell(left))
                        };
                        values.push(value);
                    }
                    values
                })
            })
        } else {
            if let Some(other_kind) = grid_kind_from_value(other) {
                if kind != other_kind {
                    return Err(GeometryError::new_err(format!(
                        "cell types must match, got {} and {}",
                        kind.class_name(),
                        other_kind.class_name()
                    )));
                }
            } else if !is_raw_identity(other, kind) {
                return Err(pyo3::exceptions::PyTypeError::new_err(
                    "other must be a same-grid cell, integer id, or string token",
                ));
            }
            let other_id = kind.id_from_value(other)?;
            py.detach(|| {
                dispatch_cell_grid!(self, G, {
                    let right = G::from_validated_id(other_id);
                    let mut values = Vec::with_capacity(self.len());
                    for row in 0..self.len() {
                        let value = if self.is_row_missing(row) {
                            false
                        } else {
                            let left = G::from_validated_id(self.id_at(row));
                            left.contains_cell(right) || (intersects && right.contains_cell(left))
                        };
                        values.push(value);
                    }
                    values
                })
            })
        };
        bool_array(py, values)
    }
}

#[pyo3::pymethods]
impl PyCellArray {
    /// Return the child cells of every cell at a finer depth, as ragged rows.
    ///
    /// Parameters
    /// ----------
    /// depth : int, optional
    ///     Target depth; must not be coarser than any input cell. Defaults to
    ///     one finer than each cell's own depth.
    ///
    /// Returns
    /// -------
    /// ListArray of CellArray
    ///     One row of children per input cell, in input order. Missing input
    ///     rows yield ``None`` groups.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``depth`` is out of range for the grid or coarser than any
    ///     present cell.
    /// TypeError
    ///     If ``depth`` is not an integer or ``None``.
    /// ResourceLimitError
    ///     If the total number of generated child cells exceeds the output
    ///     budget.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> children = gm.CellArray([cell]).children(8)[0]
    /// >>> assert children is not None
    /// >>> len(children)
    /// 7
    #[pyo3(signature = (depth = None, /), text_signature = "($self, depth=None, /)")]
    pub(crate) fn children(
        &self,
        py: Python<'_>,
        depth: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ListArray> {
        let cells = self.clone();
        let depth = depth.filter(|value| !value.is_none());
        if depth.is_none() {
            return py
                .detach(|| {
                    let (missing, _) = cells.missing_mask_and_present_count();
                    dispatch_cell_grid!(&cells, G, {
                        cell_children_groups::<G>(&cells, None, missing)
                    })
                })
                .map_err(PyErr::from);
        }

        let admission = py.detach(|| {
            dispatch_cell_grid!(&cells, G, {
                let (missing, present_count) = cells.missing_mask_and_present_count();
                if present_count == 0 {
                    Ok::<_, CellArrayError>(ChildrenAdmission::AllMissing(
                        cell_children_groups::<G>(&cells, None, missing)?,
                    ))
                } else {
                    Ok(ChildrenAdmission::Present(missing))
                }
            })
        })?;
        match admission {
            ChildrenAdmission::AllMissing(groups) => Ok(groups),
            ChildrenAdmission::Present(missing) => {
                let depth = dispatch_cell_grid!(&cells, G, {
                    G::parse_depth(depth.expect("an explicit cell depth was admitted"))?
                });
                py.detach(|| {
                    dispatch_cell_grid!(&cells, G, {
                        cell_children_groups::<G>(&cells, Some(depth), missing)
                    })
                })
                .map_err(PyErr::from)
            },
        }
    }

    /// Number of descendant cells each cell has at ``depth``.
    ///
    /// The columnar mirror of the scalar ``children_count`` — the count only,
    /// without materializing the children (which ``children`` does, as ragged
    /// rows). Present-row counts are exact 64-bit signed integers; missing rows
    /// are represented by ``-1`` to preserve row alignment and stay distinct
    /// from max-depth cells with ``0`` children.
    ///
    /// Parameters
    /// ----------
    /// depth : int, optional
    ///     Target depth (resolution / level / precision / zoom). Omitted means
    ///     one step finer than each cell.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     Read-only ``int64`` ``numpy.ndarray`` of shape ``(n,)``;
    ///     missing rows are ``-1``.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``depth`` is out of range for the grid or coarser than any
    ///     present cell.
    ///
    /// See Also
    /// --------
    /// children : The descendant cells themselves, as ragged rows.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> cells = gm.CellArray([cell, neighbor])
    /// >>> cells.children_count(9).tolist()
    /// [49, 49]
    #[pyo3(signature = (depth = None, /), text_signature = "($self, depth=None, /)")]
    pub(crate) fn children_count(
        &self,
        py: Python<'_>,
        depth: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let depth = depth.filter(|value| !value.is_none());
        let target_depth = dispatch_cell_grid!(self, G, {
            match depth {
                Some(depth) if self.has_present(py) => Some(G::parse_depth(depth)?),
                _ => None,
            }
        });
        let values = py.detach(|| {
            dispatch_cell_grid!(self, G, {
                let mut present = self.logical_cells::<G>();
                let mut values = Vec::with_capacity(self.len());
                for row in 0..self.len() {
                    let value = if self.is_row_missing(row) {
                        -1_i64
                    } else {
                        let cell = present.next().expect("present cell count matches");
                        let count = cell_ops::cell_descendant_count_at_depth(cell, target_depth)?;
                        i64::try_from(count).map_err(|_| {
                            CellArrayError::Native(
                                crate::error::ResourceError::SizeOverflowContext(
                                    "descendant cell count exceeds int64 range",
                                )
                                .into(),
                            )
                        })?
                    };
                    values.push(value);
                }
                Ok::<_, CellArrayError>(values)
            })
        })?;
        int64_array(py, values)
    }

    /// Compact this cell set to the coarsest exact covering, returned in the
    /// grid's public identity order. Duplicates and descendants are absorbed;
    /// complete sibling groups merge recursively, stopping at ``depth``.
    /// Missing rows are skipped; this is a set operation over present cells.
    ///
    /// Parameters
    /// ----------
    /// depth : int, optional
    ///     Coarsest depth allowed.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``depth`` is out of range for the grid.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> cells = gm.CellArray([cell, neighbor])
    /// >>> len(cells.compact(5))
    /// 2
    #[pyo3(signature = (depth = None, /), text_signature = "($self, depth=None, /)")]
    pub(crate) fn compact(
        &self,
        py: Python<'_>,
        depth: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let kind = self.kind();
        let floor = dispatch_cell_grid!(self, G, { G::parse_compact_floor(depth)? });
        Ok(py.detach(|| {
            let ids = if self.storage.missing.is_none()
                && let Some(slice) = self.logical_contiguous_ids()
            {
                slice.to_vec()
            } else {
                (0..self.len())
                    .filter(|&logical| !self.is_row_missing(logical))
                    .map(|logical| self.id_at(logical))
                    .collect::<Vec<_>>()
            };
            dispatch_cell_grid!(self, G, {
                Self::from_ids(kind, G::compact_ids(ids, floor))
            })
        }))
    }

    /// Hierarchy-aware set union with another same-grid ``CellArray``.
    ///
    /// Contained cells are absorbed by their ancestors and complete sibling
    /// groups merge into parents. Missing rows are skipped; the result is
    /// returned in the grid's public identity order.
    ///
    /// Parameters
    /// ----------
    /// other : CellArray
    ///     Same-grid cell array to union with.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If ``other`` is not a ``CellArray``.
    /// GeometryError
    ///     If ``other`` belongs to a different grid system.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> a = gm.CellArray([gm.Tile(x=0, y=0, zoom=1)])
    /// >>> b = gm.CellArray([gm.Tile(x=1, y=0, zoom=1)])
    /// >>> len(a.union(b))
    /// 2
    pub(crate) fn union(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        let other = other
            .cast::<Self>()
            .map_err(|_| pyo3::exceptions::PyTypeError::new_err("other must be a CellArray"))?;
        self.set_algebra(py, &other.borrow(), CellSetOp::Union)
    }

    /// Hierarchy-aware set intersection with another same-grid ``CellArray``.
    ///
    /// Cells survive where the two sets overlap; ancestor/descendant overlap
    /// keeps the finer cell. Missing rows are skipped; the result is returned
    /// in the grid's public identity order.
    ///
    /// Parameters
    /// ----------
    /// other : CellArray
    ///     Same-grid cell array to intersect with.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If ``other`` is not a ``CellArray``.
    /// GeometryError
    ///     If ``other`` belongs to a different grid system.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> a = gm.CellArray([gm.Tile(x=0, y=0, zoom=0)])
    /// >>> b = gm.CellArray([gm.Tile(x=0, y=0, zoom=1)])
    /// >>> a.intersection(b) == b
    /// True
    pub(crate) fn intersection(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        let other = other
            .cast::<Self>()
            .map_err(|_| pyo3::exceptions::PyTypeError::new_err("other must be a CellArray"))?;
        self.set_algebra(py, &other.borrow(), CellSetOp::Intersection)
    }

    /// Hierarchy-aware set difference removing ``other`` from this ``CellArray``.
    ///
    /// Cells partially covered by ``other`` split into children until the
    /// remainder is exact. Missing rows are skipped; the result is returned
    /// in the grid's public identity order.
    ///
    /// Parameters
    /// ----------
    /// other : CellArray
    ///     Same-grid cell array to subtract.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///
    /// Raises
    /// ------
    /// TypeError
    ///     If ``other`` is not a ``CellArray``.
    /// GeometryError
    ///     If ``other`` belongs to a different grid system.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> parent = gm.CellArray([gm.Tile(x=0, y=0, zoom=0)])
    /// >>> child = gm.CellArray([gm.Tile(x=0, y=0, zoom=1)])
    /// >>> len(parent.difference(child))
    /// 3
    pub(crate) fn difference(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Self> {
        let other = other
            .cast::<Self>()
            .map_err(|_| pyo3::exceptions::PyTypeError::new_err("other must be a CellArray"))?;
        self.set_algebra(py, &other.borrow(), CellSetOp::Difference)
    }

    fn __or__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let Ok(other) = other.cast::<Self>() else {
            return Ok(py.NotImplemented());
        };
        Ok(self
            .set_algebra(py, &other.borrow(), CellSetOp::Union)?
            .into_pyobject(py)?
            .into_any()
            .unbind())
    }

    fn __and__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let Ok(other) = other.cast::<Self>() else {
            return Ok(py.NotImplemented());
        };
        Ok(self
            .set_algebra(py, &other.borrow(), CellSetOp::Intersection)?
            .into_pyobject(py)?
            .into_any()
            .unbind())
    }

    fn __sub__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let Ok(other) = other.cast::<Self>() else {
            return Ok(py.NotImplemented());
        };
        Ok(self
            .set_algebra(py, &other.borrow(), CellSetOp::Difference)?
            .into_pyobject(py)?
            .into_any()
            .unbind())
    }

    /// Test whether every row hierarchically contains the paired cell.
    ///
    /// Parameters
    /// ----------
    /// other : same-grid cell, integer id, string token, or CellArray
    ///     One identity broadcast to every row, or a same-length array.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     One read-only boolean per row.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``other`` has a different grid family or mismatched array length.
    /// ParseError
    ///     If a scalar token or cell id is malformed.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> gm.CellArray([cell, neighbor]).contains(cell).tolist()
    /// [True, False]
    fn contains(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.hierarchy_predicate(py, other, false)
    }

    /// Test whether every row hierarchically intersects the paired cell.
    ///
    /// Two cells intersect when either is an ancestor of the other.
    ///
    /// Parameters
    /// ----------
    /// other : same-grid cell, integer id, string token, or CellArray
    ///     One identity broadcast to every row, or a same-length array.
    ///
    /// Returns
    /// -------
    /// numpy.ndarray
    ///     One read-only boolean per row.
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``other`` has a different grid family or mismatched array length.
    /// ParseError
    ///     If a scalar token or cell id is malformed.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> gm.CellArray([cell, neighbor]).intersects(cell).tolist()
    /// [True, False]
    fn intersects(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        self.hierarchy_predicate(py, other, true)
    }

    /// The edge-adjacent cells of every cell, as ragged rows.
    ///
    /// Returns
    /// -------
    /// ListArray of CellArray
    ///     One row of neighbors per input cell, in input order. Neighbor
    ///     counts vary, so the result is a ListArray, not a rectangular
    ///     CellArray. Missing input rows yield ``None`` groups.
    #[getter]
    pub(crate) fn neighbors(&self, py: Python<'_>) -> PyResult<ListArray> {
        let kind = self.kind();
        let cells = self.clone();
        py.detach(move || {
            let (missing, _) = cells.missing_mask_and_present_count();
            dispatch_cell_grid!(&cells, G, {
                let mut builder = crate::CsrBuilder::<u64>::with_capacity(0, cells.len());
                for row in 0..cells.len() {
                    if cells.is_row_missing(row) {
                        builder.push_row(std::iter::empty::<u64>())?;
                        continue;
                    }
                    let cell = G::from_validated_id(cells.id_at(row));
                    builder.push_row(
                        GridCell::neighbors(cell)
                            .into_iter()
                            .map(GridCell::hash_key),
                    )?;
                }
                let (ids, offsets) = builder.finish();
                ListArray::from_cell_flat(kind, ids, offsets, missing)
            })
        })
        .map_err(PyErr::from)
    }

    /// Parent cell of every input cell.
    ///
    /// Parameters
    /// ----------
    /// depth : int, optional
    ///     Target depth; defaults to one coarser than each row.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``depth`` is out of range or finer than any present cell.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> neighbor = list(cell.neighbors)[0]
    /// >>> assert neighbor is not None
    /// >>> cells = gm.CellArray([cell, neighbor])
    /// >>> parent = cells.parent(6)[0]
    /// >>> assert parent is not None
    /// >>> parent.token
    /// '86283082fffffff'
    #[pyo3(signature = (depth = None, /), text_signature = "($self, depth=None, /)")]
    pub(crate) fn parent(
        &self,
        py: Python<'_>,
        depth: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let kind = self.kind();
        let depth = depth.filter(|value| !value.is_none());
        if depth.is_none() {
            return py
                .detach(|| {
                    dispatch_cell_grid!(self, G, {
                        let mut present = self.logical_cells::<G>();
                        let mut ids = Vec::with_capacity(self.len());
                        for row in 0..self.len() {
                            ids.push(if self.is_row_missing(row) {
                                0
                            } else {
                                cell_ops::cell_parent_at_depth(
                                    present.next().expect("present cell count matches"),
                                    None,
                                )?
                                .hash_key()
                            });
                        }
                        let (missing, _) = self.missing_mask_and_present_count();
                        Ok::<_, CellArrayError>(Self::from_ids_with_mask(kind, ids, missing))
                    })
                })
                .map_err(PyErr::from);
        }

        let admission = py.detach(|| {
            dispatch_cell_grid!(self, G, {
                if self.logical_cells::<G>().next().is_some() {
                    ParentAdmission::Present
                } else {
                    let (missing, _) = self.missing_mask_and_present_count();
                    ParentAdmission::AllMissing(Self::from_ids_with_mask(
                        kind,
                        vec![0; self.len()],
                        missing,
                    ))
                }
            })
        });
        let target_depth = match admission {
            ParentAdmission::AllMissing(cells) => return Ok(cells),
            ParentAdmission::Present => dispatch_cell_grid!(self, G, {
                cell_ops::parse_explicit_depth(depth, G::parse_depth)?
            }),
        };
        py.detach(|| {
            dispatch_cell_grid!(self, G, {
                let mut present = self.logical_cells::<G>();
                let mut ids = Vec::with_capacity(self.len());
                for row in 0..self.len() {
                    ids.push(if self.is_row_missing(row) {
                        0
                    } else {
                        cell_ops::cell_parent_at_depth(
                            present.next().expect("present cell count matches"),
                            target_depth,
                        )?
                        .hash_key()
                    });
                }
                let (missing, _) = self.missing_mask_and_present_count();
                Ok::<_, CellArrayError>(Self::from_ids_with_mask(kind, ids, missing))
            })
        })
        .map_err(PyErr::from)
    }

    /// Expand this cell set to a uniform depth, returned in the grid's public
    /// identity order. Expansion is bounded only by checked size arithmetic
    /// and allocator capacity; it has no fixed cell-count limit.
    /// Missing rows are skipped; this is a set operation over present cells.
    ///
    /// Parameters
    /// ----------
    /// depth : int
    ///     Target depth; no coarser than any row.
    ///
    /// Returns
    /// -------
    /// CellArray
    ///
    /// Raises
    /// ------
    /// GeometryError
    ///     If ``depth`` is out of range or coarser than any present cell.
    /// OverflowError
    ///     If the uncompacted output size exceeds capacity.
    ///
    /// Examples
    /// --------
    /// >>> import gometry as gm
    /// >>> cell = gm.H3Cell(-122.4194, 37.7749, resolution=7)
    /// >>> len(gm.CellArray([cell]).uncompact(8))
    /// 7
    #[pyo3(signature = (depth, /), text_signature = "($self, depth, /)")]
    pub(crate) fn uncompact(&self, py: Python<'_>, depth: &Bound<'_, PyAny>) -> PyResult<Self> {
        let kind = self.kind();
        let depth = dispatch_cell_grid!(self, G, { G::parse_depth(depth)? });
        py.detach(|| {
            dispatch_cell_grid!(self, G, {
                if let Some(cell) = self.logical_cells::<G>().find(|cell| cell.depth() > depth) {
                    return Err(CellArrayError::Geometry(uncompact_floor_message(
                        kind,
                        G::DEPTH_NAME,
                        G::uncompact_floor_token(&cell),
                    )));
                }
                let cells = self.map_logical_cells::<G, _>(|cell| cell);
                let ids = Self::ids_from_cells(G::uncompact_cells(cells, depth)?);
                Ok::<_, CellArrayError>(Self::from_ids(kind, ids))
            })
        })
        .map_err(PyErr::from)
    }
}
