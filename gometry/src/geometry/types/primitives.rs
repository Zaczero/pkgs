use crate::geometry::types::CoordSeq;
use crate::geometry::{FacetBvh, PointSetIndex, PreparedLinework, xy_bounds_columns};

#[derive(Clone, Copy, Debug)]
pub struct Point {
    pub x: f64,
    pub y: f64,
    pub(crate) z: f64,
    pub(crate) m: f64,
    pub(crate) axes: CoordinateAxes,
}

// Structural identity for `Point`: same coordinate axes and the same *active*
// ordinates compared by bit pattern (so NaN is deterministic and inactive Z/M
// sentinels never differ). `Eq`/`Hash` are kept consistent for value semantics
// (`Geometry.__eq__`/`__hash__`, dedup, dict keys).
impl PartialEq for Point {
    fn eq(&self, other: &Self) -> bool {
        self.axes == other.axes
            && self.x.to_bits() == other.x.to_bits()
            && self.y.to_bits() == other.y.to_bits()
            && self.z().map(f64::to_bits) == other.z().map(f64::to_bits)
            && self.m().map(f64::to_bits) == other.m().map(f64::to_bits)
    }
}

impl Eq for Point {}

impl std::hash::Hash for Point {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.axes.bits().hash(state);
        self.x.to_bits().hash(state);
        self.y.to_bits().hash(state);
        self.z().map(f64::to_bits).hash(state);
        self.m().map(f64::to_bits).hash(state);
    }
}

/// Whether a coordinate has a Z ordinate.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(crate) struct HasZ(pub bool);

/// Whether a coordinate has an M ordinate.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(crate) struct HasM(pub bool);

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(crate) struct ZOrdinate(pub Option<f64>);

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub(crate) struct MOrdinate(pub Option<f64>);

/// Which ordinates a coordinate carries.
///
/// The single source of truth for the `XY`/`XYZ`/`XYM`/`XYZM` dimensionality,
/// shared by geometry, WKT/WKB, and Arrow instead of stringly `&str` tags.
/// Encoded as a 4-variant `#[repr(u8)]` enum (Z=1, M=2) so `Option<Point>` and
/// `Shape` can reuse the 252 unused byte niches.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[expect(
    clippy::upper_case_acronyms,
    reason = "OGC coordinate dimensionality names (XY, XYZ, XYM, XYZM)"
)]
#[repr(u8)]
pub enum CoordinateAxes {
    XY = 0,
    XYZ = 1,
    XYM = 2,
    XYZM = 3,
}

impl CoordinateAxes {
    pub(crate) const fn new(z: HasZ, m: HasM) -> Self {
        match (z.0, m.0) {
            (false, false) => Self::XY,
            (true, false) => Self::XYZ,
            (false, true) => Self::XYM,
            (true, true) => Self::XYZM,
        }
    }

    pub(crate) const fn bits(self) -> u8 {
        self as u8
    }

    pub(crate) const fn with_axes(self, has_z: bool, has_m: bool) -> Self {
        Self::new(HasZ(has_z), HasM(has_m))
    }

    pub const fn has_z(self) -> bool {
        matches!(self, Self::XYZ | Self::XYZM)
    }

    pub const fn has_m(self) -> bool {
        matches!(self, Self::XYM | Self::XYZM)
    }

    /// Number of ordinates per coordinate (2 for XY … 4 for XYZM).
    pub const fn dimension(self) -> usize {
        match self {
            Self::XY => 2,
            Self::XYZ | Self::XYM => 3,
            Self::XYZM => 4,
        }
    }

    /// Raw byte width for `count` coordinates stored as `f64` ordinate columns.
    ///
    /// # Panics
    ///
    /// Panics if the byte width cannot be represented by `usize`.
    pub const fn byte_width(self, count: usize) -> usize {
        let bytes_per_coordinate = std::mem::size_of::<f64>()
            .checked_mul(self.dimension())
            .expect("coordinate byte width exceeds usize");
        count
            .checked_mul(bytes_per_coordinate)
            .expect("coordinate byte width exceeds usize")
    }

    /// Canonical tag: `"XY"`, `"XYZ"`, `"XYM"`, or `"XYZM"`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::XY => "XY",
            Self::XYZ => "XYZ",
            Self::XYM => "XYM",
            Self::XYZM => "XYZM",
        }
    }

    /// WKT dimensionality tag including the leading space: `""`, `" Z"`, `"
    /// M"`, or `" ZM"` (e.g. `POINT Z (...)`).
    pub const fn wkt_tag(self) -> &'static str {
        match self {
            Self::XY => "",
            Self::XYZ => " Z",
            Self::XYM => " M",
            Self::XYZM => " ZM",
        }
    }

    /// The axes for a single coordinate.
    pub const fn from_point(point: Point) -> Self {
        point.axes
    }

    /// Union of two layouts — Z/M present if present in either. Used to fold
    /// the shared axes of a multi-part / mixed coordinate view.
    pub const fn union(self, other: Self) -> Self {
        Self::new(
            HasZ(self.has_z() || other.has_z()),
            HasM(self.has_m() || other.has_m()),
        )
    }

    /// Intersection of two layouts — Z/M present only if present in both.
    pub const fn intersection(self, other: Self) -> Self {
        Self::new(
            HasZ(self.has_z() && other.has_z()),
            HasM(self.has_m() && other.has_m()),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bounds {
    minx: f64,
    miny: f64,
    maxx: f64,
    maxy: f64,
}

impl Bounds {
    /// Build bounds without validating ordering or finiteness. Use at audited
    /// reducer and antimeridian call sites where `minx > maxx` can be
    /// intentional.
    pub const fn new_raw(minx: f64, miny: f64, maxx: f64, maxy: f64) -> Self {
        Self {
            minx,
            miny,
            maxx,
            maxy,
        }
    }

    pub const fn minx(self) -> f64 {
        self.minx
    }

    pub const fn miny(self) -> f64 {
        self.miny
    }

    pub const fn maxx(self) -> f64 {
        self.maxx
    }

    pub const fn maxy(self) -> f64 {
        self.maxy
    }

    /// Both literal axes have the same lower and upper coordinate.
    pub(crate) const fn is_singleton(self) -> bool {
        let [x, y] = self.collapsed_axes();
        x && y
    }

    /// At least one literal axis has identical bounds. This does not admit
    /// reversed longitude limits or otherwise validate the rectangle.
    pub(crate) const fn has_collapsed_axis(self) -> bool {
        let [x, y] = self.collapsed_axes();
        x || y
    }

    #[expect(
        clippy::float_cmp,
        reason = "a literal singleton agrees at both bounds exactly, including signed zeros but excluding NaN"
    )]
    const fn collapsed_axes(self) -> [bool; 2] {
        [self.minx == self.maxx, self.miny == self.maxy]
    }

    pub const fn include_xy(&mut self, point: XY) {
        self.minx = self.minx().min(point.x);
        self.miny = self.miny().min(point.y);
        self.maxx = self.maxx().max(point.x);
        self.maxy = self.maxy().max(point.y);
    }

    /// Planar bounds folded straight off the `x`/`y` columns via the wide-lane
    /// [`column_minmax`] kernel. With `SoA` storage each ordinate column is
    /// contiguous, so the two `minpd`/`maxpd` folds need no per-vertex `Point`
    /// gather. Separate passes over `xs` and `ys` (rather than one interleaved
    /// `zip`) keep each fold's live state small and let LLVM vectorize cleanly.
    pub fn from_coords(coords: &CoordSeq) -> Option<Self> {
        if coords.is_empty() {
            return None;
        }
        let [minx, miny, maxx, maxy] = xy_bounds_columns(coords.xs(), coords.ys());
        Some(Self::new_raw(minx, miny, maxx, maxy))
    }

    pub const fn include_bounds(&mut self, other: Self) {
        self.minx = self.minx().min(other.minx());
        self.miny = self.miny().min(other.miny());
        self.maxx = self.maxx().max(other.maxx());
        self.maxy = self.maxy().max(other.maxy());
    }
}

/// Planar engine coordinate — the XY-only working currency of the
/// noding/arrangement/sweep kernels.
///
/// 16 bytes (2.5x the cache density of the ordinate-carrying [`Point`])
/// and the type-level statement that a kernel cannot depend on Z/M.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct XY {
    pub x: f64,
    pub y: f64,
}

impl XY {
    pub const fn new(x: f64, y: f64) -> Self {
        Self { x, y }
    }

    /// Lift back into the ordinate-carrying interchange (XY axes).
    pub const fn point(self) -> Point {
        Point::new_raw_xy(self.x, self.y)
    }
}

impl From<Point> for XY {
    fn from(point: Point) -> Self {
        Self {
            x: point.x,
            y: point.y,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Segment {
    pub start: XY,
    pub end: XY,
}

/// Reusable distance/dwithin working set for one shape.
///
/// Its packed linework (facet columns, which double as the vertex probe
/// source) and isolated (0-dimensional) points. Building it once lets a
/// scalar-vs-array distance reuse the fixed operand's set across every
/// element rather than rebuilding per pair (the expensive part of a large
/// fixed operand).
pub(crate) struct DistanceParts {
    pub point_only: Vec<Point>,
    /// The shape's segments flattened to packed XY columns + facet partition
    /// — what every distance phase (brute scans and BVH traversals) reads.
    pub(crate) linework: PreparedLinework,
    /// Whether every coordinate keeps squared-space kernels finite — a pure
    /// function of the immutable data, computed once on first DISTANCE use (two
    /// full column scans). LAZY because the CONTACT path (overlaps/touches/…)
    /// reads only `linework` and never needs it, so it must not tax that build.
    pub(crate) squared_safe: std::sync::OnceLock<bool>,
    /// Lazily-built facet BVH over `linework` (`None` below the build
    /// crossover) — shared by the vertex- and segment-phase branch-and-bound
    /// traversals and amortized across a scalar-vs-array batch.
    pub(crate) facet_bvh: std::sync::OnceLock<Option<FacetBvh>>,
    /// Lazily-built R-tree over `point_only` (`None` below the build crossover)
    /// — turns the nearest-points point-vs-point phase from an O(probe·points)
    /// brute scan into O(probe·log points) for point-heavy operands (multipoint
    /// targets), amortized across a scalar-vs-array batch.
    pub(crate) point_index: std::sync::OnceLock<Option<PointSetIndex>>,
}

/// Space and runtime identity shared by chart-part and line-index products.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(in crate::geometry) struct GeographicMetricKey {
    crs: Box<str>,
    semi_major_bits: u64,
    flattening_bits: u64,
    runtime_generation: u64,
}

impl GeographicMetricKey {
    pub(in crate::geometry) fn same_frame_parameters(&self, other: &Self) -> bool {
        self.crs == other.crs
            && self.semi_major_bits == other.semi_major_bits
            && self.flattening_bits == other.flattening_bits
    }

    pub(in crate::geometry) const fn runtime_generation(&self) -> u64 {
        self.runtime_generation
    }

    pub(in crate::geometry) fn new_at_generation(
        crs: &str,
        semi_major: f64,
        flattening: f64,
        runtime_generation: u64,
    ) -> Self {
        Self {
            crs: Box::from(crs),
            semi_major_bits: semi_major.to_bits(),
            flattening_bits: flattening.to_bits(),
            runtime_generation,
        }
    }
}

impl crate::HeapSize for GeographicMetricKey {
    fn heap_bytes(&self) -> usize {
        self.crs.len()
    }
}

crate::heapless!(Point, Bounds, XY, Segment);

#[cfg(test)]
mod tests {
    use super::{Bounds, CoordinateAxes};

    #[test]
    fn literal_bound_collapse_is_not_approximate_or_periodic() {
        let point = Bounds::new_raw(-0.0, 2.0, 0.0, 2.0);
        assert!(point.is_singleton());
        let line = Bounds::new_raw(1.0, 2.0, 1.0_f64.next_up(), 2.0);
        assert!(!line.is_singleton());
        assert!(line.has_collapsed_axis());
        assert!(!Bounds::new_raw(180.0, -1.0, -180.0, 1.0).has_collapsed_axis());
        assert!(!Bounds::new_raw(f64::NAN, -1.0, f64::NAN, 1.0).has_collapsed_axis());
    }

    #[test]
    #[should_panic(expected = "coordinate byte width exceeds usize")]
    fn byte_width_rejects_unrepresentable_sizes() {
        CoordinateAxes::XYZM.byte_width(usize::MAX);
    }
}
