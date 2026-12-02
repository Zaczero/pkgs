//! Packed polygon interpretation, separate from coordinate and CSR ownership.
//!
//! Planar columns have no surface flags. Geographic columns either repeat one
//! side without allocation or retain a Full bit per physical row and a side
//! per stored ring. Row selection follows the coordinate payload's CSR windows.

use std::ops::Range;

use crate::error::Result;
use crate::geometry::space::GeometryModel;
use crate::geometry::types::{PolygonRegion, SurfaceSide};
use crate::geometry::{
    CoordinateAxes, CsrOffsetColumn, CsrOffsetWindow, GeometryErrorKind, Polygon, PolygonLevel,
    RingLevel, SharedSlice,
};
use crate::heap_size::HeapSize;

/// Interpretation of a homogeneous packed polygon column.
#[derive(Clone, Debug, Default)]
pub(crate) enum PolygonRegions {
    /// Coordinate-plane fill; no geographic selection storage is retained.
    #[default]
    Planar,
    /// One selected side for every stored ring, with no Full rows.
    ///
    /// Reinterpreting a selected view does not allocate metadata for its
    /// unselected backing rows or rings.
    Uniform(SurfaceSide),
    /// Physical surface selection aligned with physical rows and stored rings.
    Surface {
        full: SharedSlice<bool>,
        sides: SharedSlice<SurfaceSide>,
    },
}

/// Ring selection borrowed from a column or repeated over an admitted row.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RingSides<'a> {
    /// A selected slice of the source column's ring-side storage.
    Stored(&'a [SurfaceSide]),
    /// One side repeated over this row's stored ring count.
    Uniform { side: SurfaceSide, count: usize },
}

impl RingSides<'_> {
    /// Number of stored rings described by this row's selection.
    pub(crate) const fn len(&self) -> usize {
        match self {
            Self::Stored(sides) => sides.len(),
            Self::Uniform { count, .. } => *count,
        }
    }

    /// Borrow one ring's side, or return absence outside the admitted row.
    pub(crate) fn get(&self, index: usize) -> Option<&SurfaceSide> {
        match self {
            Self::Stored(sides) => sides.get(index),
            Self::Uniform { side, count } => (index < *count).then_some(side),
        }
    }

    /// Visit sides in stored shell/holes order.
    pub(crate) fn iter(&self) -> impl ExactSizeIterator<Item = &SurfaceSide> + DoubleEndedIterator {
        (0..self.len()).map(|index| {
            self.get(index)
                .expect("ring side index belongs to this row")
        })
    }

    /// Whether any stored ring selects the requested side.
    pub(crate) fn contains(&self, side: SurfaceSide) -> bool {
        match self {
            Self::Stored(sides) => sides.contains(&side),
            Self::Uniform {
                side: actual,
                count,
            } => *count != 0 && *actual == side,
        }
    }
}

impl PartialEq for RingSides<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for RingSides<'_> {}

/// Interpretation of one resolved polygon row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PolygonRegionRow<'a> {
    /// A typed Empty row, with no polygon value or stored rings.
    Empty,
    /// Coordinate-plane shell and holes.
    Planar,
    /// Polygon-interior sides in stored shell/holes order.
    Surface(RingSides<'a>),
    /// The whole physical surface, with no stored rings.
    Full,
}

impl PolygonRegions {
    /// Admit coordinate-only CSR rings with polygon interior on their left.
    ///
    /// The columns already own structural admission. No coordinate-free Full
    /// is inferred from a row with no rings.
    pub(crate) const fn directed_input() -> Self {
        Self::Uniform(SurfaceSide::Left)
    }

    /// Select the output side for generated rings whose orientation is directed.
    ///
    /// Coordinate-plane polygons retain bounded fill. Chart and spherical
    /// producers publish each generated ring with its selected interior on the
    /// left; carrying that side is part of the output value, not a winding hint.
    pub(crate) const fn directed_output(model: GeometryModel) -> Self {
        match model {
            GeometryModel::Planar => Self::Planar,
            GeometryModel::Chart | GeometryModel::Spherical => Self::Uniform(SurfaceSide::Left),
        }
    }

    /// Scatter present-only selection into logical rows, sharing stored-ring sides.
    pub(crate) fn scatter_present(&self, missing: &super::ValidityMask) -> Self {
        match self {
            Self::Planar => Self::Planar,
            Self::Uniform(side) => Self::Uniform(*side),
            Self::Surface { full, sides } => Self::Surface {
                full: SharedSlice::from_vec(
                    missing
                        .cursor()
                        .map(|(_, present)| {
                            present.is_some_and(|row| {
                                *full.get(row).expect("present surface row was admitted")
                            })
                        })
                        .collect(),
                ),
                sides: sides.clone(),
            },
        }
    }
    /// Reverse all stored traversals without changing selected surface support.
    pub(crate) fn reversed(&self) -> Self {
        match self {
            Self::Planar => Self::Planar,
            Self::Uniform(side) => Self::Uniform(side.reversed()),
            Self::Surface { full, sides } => Self::Surface {
                full: full.clone(),
                sides: SharedSlice::from_vec(sides.iter().map(|side| side.reversed()).collect()),
            },
        }
    }
    /// Validate surface metadata against its coordinate and offset owners.
    pub(crate) fn try_surface(
        full: Vec<bool>,
        sides: Vec<SurfaceSide>,
        axes: CoordinateAxes,
        ring_offsets: &CsrOffsetColumn<RingLevel>,
        polygon_offsets: &CsrOffsetColumn<PolygonLevel>,
    ) -> Result<Self> {
        let rows = polygon_offsets.len().saturating_sub(1);
        let rings = ring_offsets.len().saturating_sub(1);
        if full.len() != rows || sides.len() != rings {
            return Err(GeometryErrorKind::Invalid(
                "packed surface selection does not match its polygon and ring rows".into(),
            )
            .into());
        }
        for (&is_full, window) in full.iter().zip(polygon_offsets.array_windows::<2>()) {
            if is_full && (window[0] != window[1] || axes != CoordinateAxes::XY) {
                return Err(GeometryErrorKind::Invalid(
                    "a packed Full value must have XY axes and no stored rings".into(),
                )
                .into());
            }
        }
        Ok(Self::Surface {
            full: SharedSlice::from_vec(full),
            sides: SharedSlice::from_vec(sides),
        })
    }

    /// Borrow selection after physical-row and CSR resolution.
    pub(crate) fn row(&self, physical: usize, rings: Range<usize>) -> PolygonRegionRow<'_> {
        match self {
            Self::Planar => {
                if rings.is_empty() {
                    PolygonRegionRow::Empty
                } else {
                    PolygonRegionRow::Planar
                }
            },
            Self::Uniform(side) => {
                if rings.is_empty() {
                    PolygonRegionRow::Empty
                } else {
                    PolygonRegionRow::Surface(RingSides::Uniform {
                        side: *side,
                        count: rings.len(),
                    })
                }
            },
            Self::Surface { full, sides } => {
                if *full
                    .get(physical)
                    .expect("polygon selection row was admitted")
                {
                    PolygonRegionRow::Full
                } else if rings.is_empty() {
                    PolygonRegionRow::Empty
                } else {
                    PolygonRegionRow::Surface(RingSides::Stored(
                        sides
                            .get(rings)
                            .expect("polygon selection ring window was admitted"),
                    ))
                }
            },
        }
    }

    fn window_kind(&self, window: CsrOffsetWindow<'_, PolygonLevel>) -> Option<bool> {
        match self {
            Self::Planar => (!window.values().is_empty()).then_some(false),
            Self::Uniform(_) => (!window.values().is_empty()).then_some(true),
            Self::Surface { full, .. } => (!window.values().is_empty()
                || full
                    .get(window.rows())
                    .expect("selection rows were admitted")
                    .iter()
                    .any(|&value| value))
            .then_some(true),
        }
    }

    /// Logical payload size after materializing the selected rows and rings.
    pub(crate) const fn logical_heap_bytes(&self, rows: usize, rings: usize) -> usize {
        const fn column_bytes<T>(count: usize) -> usize {
            if count == 0 {
                0
            } else {
                crate::heap_size::ARC_CONTROL_BYTES
                    .saturating_add(std::mem::size_of::<Vec<T>>())
                    .saturating_add(count.saturating_mul(std::mem::size_of::<T>()))
            }
        }
        match self {
            Self::Planar | Self::Uniform(_) => 0,
            Self::Surface { .. } => {
                column_bytes::<bool>(rows).saturating_add(column_bytes::<SurfaceSide>(rings))
            },
        }
    }
}

impl HeapSize for PolygonRegions {
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Planar | Self::Uniform(_) => 0,
            Self::Surface { full, sides } => full
                .heap_bytes_with(|_| 0)
                .saturating_add(sides.heap_bytes_with(|_| 0)),
        }
    }
}

/// Selection publisher for polygon rows. Empty prefixes do not select a model.
pub(crate) enum PolygonRegionsBuilder {
    /// No nonempty polygon has selected an interpretation yet.
    Pending {
        /// Reservation hint for physical polygon rows.
        row_capacity: usize,
        /// Reservation hint for stored rings.
        ring_capacity: usize,
    },
    Planar,
    Surface {
        full: Vec<bool>,
        sides: Vec<SurfaceSide>,
    },
}

impl PolygonRegionsBuilder {
    /// Defer surface allocation while retaining the caller's capacity hints.
    pub(crate) const fn new(row_capacity: usize, ring_capacity: usize) -> Self {
        Self::Pending {
            row_capacity,
            ring_capacity,
        }
    }

    /// Whether a native value can share the column's selected interpretation.
    pub(crate) const fn accepts_polygon(&self, polygon: &Polygon) -> bool {
        match self {
            Self::Pending { .. } => true,
            Self::Planar => !polygon.is_surface(),
            Self::Surface { .. } => polygon.is_surface(),
        }
    }

    /// Whether a row can share this column's areal interpretation.
    pub(crate) const fn accepts(&self, region: PolygonRegionRow<'_>) -> bool {
        match (self, region) {
            (Self::Pending { .. }, _)
            | (_, PolygonRegionRow::Empty)
            | (Self::Planar, PolygonRegionRow::Planar)
            | (Self::Surface { .. }, PolygonRegionRow::Surface(_) | PolygonRegionRow::Full) => true,
            (Self::Planar, PolygonRegionRow::Surface(_) | PolygonRegionRow::Full)
            | (Self::Surface { .. }, PolygonRegionRow::Planar) => false,
        }
    }

    /// Whether a contiguous source selection can append without changing models.
    pub(crate) fn accepts_window(
        &self,
        source: &PolygonRegions,
        window: CsrOffsetWindow<'_, PolygonLevel>,
    ) -> bool {
        match (self, source.window_kind(window)) {
            (Self::Pending { .. }, _) | (_, None) => true,
            (Self::Planar, Some(surface)) => !surface,
            (Self::Surface { .. }, Some(surface)) => surface,
        }
    }

    /// Append an already compatible native polygon at its physical row.
    pub(crate) fn push_polygon(&mut self, polygon: &Polygon, physical: usize) {
        debug_assert!(self.accepts_polygon(polygon));
        match &polygon.region {
            PolygonRegion::Planar { .. } => self.push(PolygonRegionRow::Planar, physical),
            PolygonRegion::Full => self.push(PolygonRegionRow::Full, physical),
            PolygonRegion::Surface { shell, holes } => {
                self.push_surface(
                    false,
                    std::iter::once(shell)
                        .chain(holes.iter())
                        .map(|ring| ring.interior),
                    physical,
                );
            },
        }
    }

    /// Append selection from a resolved packed row or a typed Empty.
    pub(crate) fn push(&mut self, region: PolygonRegionRow<'_>, physical: usize) {
        debug_assert!(self.accepts(region));
        match region {
            PolygonRegionRow::Empty => {
                if let Self::Surface { full, .. } = self {
                    debug_assert_eq!(full.len(), physical);
                    full.push(false);
                }
            },
            PolygonRegionRow::Planar => *self = Self::Planar,
            PolygonRegionRow::Full => self.push_surface(true, std::iter::empty(), physical),
            PolygonRegionRow::Surface(sides) => {
                self.push_surface(false, sides.iter().copied(), physical);
            },
        }
    }

    /// Reverse stored traversals while preserving their selected physical region.
    pub(crate) fn push_reversed(&mut self, region: PolygonRegionRow<'_>, physical: usize) {
        debug_assert!(self.accepts(region));
        match region {
            PolygonRegionRow::Surface(sides) => {
                self.push_surface(false, sides.iter().map(|side| side.reversed()), physical);
            },
            PolygonRegionRow::Empty | PolygonRegionRow::Planar | PolygonRegionRow::Full => {
                self.push(region, physical);
            },
        }
    }

    fn push_surface(
        &mut self,
        is_full: bool,
        values: impl Iterator<Item = SurfaceSide>,
        physical: usize,
    ) {
        self.initialize_surface(physical);
        let Self::Surface { full, sides } = self else {
            unreachable!("surface publication requires compatible polygon interpretation");
        };
        debug_assert_eq!(full.len(), physical);
        full.push(is_full);
        sides.extend(values);
    }

    /// Allocate surface columns and account for the preceding empty rows.
    fn initialize_surface(&mut self, physical: usize) {
        if let Self::Pending {
            row_capacity,
            ring_capacity,
        } = *self
        {
            let mut full = Vec::with_capacity(row_capacity);
            full.resize(physical, false);
            *self = Self::Surface {
                full,
                sides: Vec::with_capacity(ring_capacity),
            };
        }
    }

    /// Copy one compatible contiguous source window alongside rebased offsets.
    pub(crate) fn extend_window(
        &mut self,
        source: &PolygonRegions,
        window: CsrOffsetWindow<'_, PolygonLevel>,
        physical: usize,
    ) {
        debug_assert!(self.accepts_window(source, window));
        if let Self::Pending { .. } = self {
            match source.window_kind(window) {
                None => return,
                Some(false) => {
                    *self = Self::Planar;
                    return;
                },
                Some(true) => self.initialize_surface(physical),
            }
        }
        if let Self::Surface { full, sides } = self {
            debug_assert_eq!(full.len(), physical);
            full.reserve(window.row_count());
            sides.reserve(window.values().len());
            match source {
                PolygonRegions::Planar => {
                    full.extend(std::iter::repeat_n(false, window.row_count()));
                },
                PolygonRegions::Uniform(side) => {
                    full.extend(std::iter::repeat_n(false, window.row_count()));
                    sides.extend(std::iter::repeat_n(*side, window.values().len()));
                },
                PolygonRegions::Surface {
                    full: source_full,
                    sides: source_sides,
                } => {
                    full.extend_from_slice(
                        source_full
                            .get(window.rows())
                            .expect("source selection rows were admitted"),
                    );
                    sides.extend_from_slice(
                        source_sides
                            .get(window.values())
                            .expect("source selection rings were admitted"),
                    );
                },
            }
        }
    }

    /// Freeze metadata with the CSR owners whose rows it describes.
    pub(crate) fn finish(
        self,
        axes: CoordinateAxes,
        ring_offsets: &CsrOffsetColumn<RingLevel>,
        polygon_offsets: &CsrOffsetColumn<PolygonLevel>,
    ) -> Result<PolygonRegions> {
        match self {
            Self::Pending { .. } | Self::Planar => Ok(PolygonRegions::Planar),
            Self::Surface { full, sides } => {
                PolygonRegions::try_surface(full, sides, axes, ring_offsets, polygon_offsets)
            },
        }
    }
}
