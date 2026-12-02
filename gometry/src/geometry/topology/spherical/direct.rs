//! Direct S2 spherical point-in-region queries and binary Boolean overlays.
//!
//! Ordinary spherical geometries with well-conditioned minor arcs bypass exact
//! rational atlas construction and route directly through S2's `MutableS2ShapeIndex`
//! and `S2BooleanOperation`, retaining exact authored coordinates on unchanged
//! vertices and falling back cleanly to `OriginalCells` whenever inputs require
//! exact original-angle incidence, self-intersection repair, or Z/M ordinates.

use gometry_spherical_sys::{
    DirectBooleanOp, DirectBooleanResult, DirectOutcome, DirectPointIndex, DirectShapeInput,
    DirectVertex, Ray, Site,
};

use crate::collections::{HashSet, HashSetExt as _};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::types::{PolygonRegion, SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeqBuilder, CoordinateAxes, Coordinates as _, GeometryErrorKind, GeometryKind, LineSeq,
    Loc, OverlayOp, Point, Polygon, Ring, Shape, overlay,
};

/// Near-antipodal chord threshold (`dot <= -0.999_999`, ~179.92°).
///
/// Edges at or beyond this threshold fall back to `OriginalCells` for exact
/// antipodal admission errors and conditioning.
const MIN_DIRECT_EDGE_DOT: f64 = -0.999_999;

/// Bitwise ray key with `-0.0` normalized to `+0.0`.
#[inline]
const fn ray_key(ray: [f64; 3]) -> [u64; 3] {
    const fn canonical_bits(v: f64) -> u64 {
        if v == 0.0 {
            0.0_f64.to_bits()
        } else {
            v.to_bits()
        }
    }
    [
        canonical_bits(ray[0]),
        canonical_bits(ray[1]),
        canonical_bits(ray[2]),
    ]
}

#[inline]
fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a[0].mul_add(b[0], a[1].mul_add(b[1], a[2] * b[2]))
}

/// Owned flat representation of one spherical operand ready for direct S2 FFI.
struct OwnedDirectInput {
    loop_sites: Vec<Site>,
    loop_offsets: Vec<usize>,
    polygon_offsets: Vec<usize>,
    is_full: bool,
    line_sites: Vec<Site>,
    line_offsets: Vec<usize>,
    line_boundaries: Vec<Ray>,
    points: Vec<Site>,
}

impl OwnedDirectInput {
    fn from_shape(
        shape: &Shape,
        frame: GeographicFrame,
        compute_line_boundaries: bool,
    ) -> Result<Option<Self>> {
        let mut out = Self {
            loop_sites: Vec::new(),
            loop_offsets: vec![0],
            polygon_offsets: vec![0],
            is_full: false,
            line_sites: Vec::new(),
            line_offsets: vec![0],
            line_boundaries: Vec::new(),
            points: Vec::new(),
        };
        let mut odd_endpoints: Option<HashSet<[u64; 3]>> =
            compute_line_boundaries.then(HashSet::new);
        let mut endpoint_rays: Vec<([u64; 3], Ray)> = Vec::new();
        let mut scratch_sites: Vec<Site> = Vec::new();
        let mut scratch_keys: Vec<[u64; 3]> = Vec::new();

        if !out.collect_shape(
            shape,
            frame,
            &mut odd_endpoints,
            &mut endpoint_rays,
            &mut scratch_sites,
            &mut scratch_keys,
        )? {
            return Ok(None);
        }

        if out.is_full {
            // Closed union of the full sphere with any lower-dimensional support
            // is the full sphere itself.
            out.loop_sites.clear();
            out.loop_offsets.truncate(1);
            out.polygon_offsets.truncate(1);
            out.line_sites.clear();
            out.line_offsets.truncate(1);
            out.line_boundaries.clear();
            out.points.clear();
            return Ok(Some(out));
        }

        if let Some(odd) = odd_endpoints
            && !odd.is_empty()
        {
            out.line_boundaries.reserve(odd.len());
            let mut emitted: HashSet<[u64; 3]> = HashSet::with_capacity(odd.len());
            for (key, ray) in endpoint_rays {
                if odd.contains(&key) && emitted.insert(key) {
                    out.line_boundaries.push(ray);
                }
            }
        }
        Ok(Some(out))
    }

    fn as_borrowed(&self) -> DirectShapeInput<'_> {
        DirectShapeInput {
            loop_sites: &self.loop_sites,
            loop_offsets: &self.loop_offsets,
            polygon_offsets: &self.polygon_offsets,
            is_full: self.is_full,
            line_sites: &self.line_sites,
            line_offsets: &self.line_offsets,
            line_boundaries: &self.line_boundaries,
            points: &self.points,
        }
    }

    const fn is_empty(&self) -> bool {
        !self.is_full
            && self.loop_sites.is_empty()
            && self.line_sites.is_empty()
            && self.points.is_empty()
    }

    fn collect_shape(
        &mut self,
        shape: &Shape,
        frame: GeographicFrame,
        odd_endpoints: &mut Option<HashSet<[u64; 3]>>,
        endpoint_rays: &mut Vec<([u64; 3], Ray)>,
        scratch_sites: &mut Vec<Site>,
        scratch_keys: &mut Vec<[u64; 3]>,
    ) -> Result<bool> {
        match shape {
            Shape::Empty(..) => Ok(true),
            Shape::Point(point) => {
                let ray = frame.spherical_direction(*point)?;
                self.points.push(Site {
                    coordinates: [point.x, point.y],
                    ray,
                });
                Ok(true)
            },
            Shape::MultiPoint(multi) => {
                self.points.reserve(multi.coord_count());
                for point in multi.iter_coords() {
                    let ray = frame.spherical_direction(point)?;
                    self.points.push(Site {
                        coordinates: [point.x, point.y],
                        ray,
                    });
                }
                Ok(true)
            },
            Shape::LineString(line) => self.collect_line(
                line.as_coords(),
                frame,
                odd_endpoints,
                endpoint_rays,
                scratch_sites,
                scratch_keys,
            ),
            Shape::MultiLineString(multi) => {
                for line in multi.iter() {
                    if !self.collect_line(
                        line.as_coords(),
                        frame,
                        odd_endpoints,
                        endpoint_rays,
                        scratch_sites,
                        scratch_keys,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            Shape::Polygon(polygon) => {
                self.collect_polygon(polygon, frame, scratch_sites, scratch_keys)
            },
            Shape::MultiPolygon(multi) => {
                for polygon in multi.iter() {
                    if !self.collect_polygon(polygon, frame, scratch_sites, scratch_keys)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            Shape::GeometryCollection(collection) => {
                for member in collection {
                    if !self.collect_shape(
                        member,
                        frame,
                        odd_endpoints,
                        endpoint_rays,
                        scratch_sites,
                        scratch_keys,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            crate::geometry::Shape::Extended(extended) => {
                Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ))
            },
        }
    }

    fn collect_polygon(
        &mut self,
        polygon: &Polygon,
        frame: GeographicFrame,
        scratch_sites: &mut Vec<Site>,
        scratch_keys: &mut Vec<[u64; 3]>,
    ) -> Result<bool> {
        match &polygon.region {
            PolygonRegion::Planar { .. } => {
                // Spherical domain rejects planar polygons without selected
                // sides; delegate to SourceCatalog for the canonical error.
                Ok(false)
            },
            PolygonRegion::Full => {
                self.is_full = true;
                Ok(true)
            },
            PolygonRegion::Surface { shell, holes } => {
                // S2's lax polygon sums oriented loops; our polygon intersects
                // their selected sides. Without a proof that the excluded regions
                // are disjoint, even noncrossing holes can add occupied area
                // outside the shell. OriginalCells owns that composition.
                if !holes.is_empty()
                    || !self.collect_surface_ring(shell, frame, scratch_sites, scratch_keys)?
                {
                    return Ok(false);
                }
                // ForceBuild asks S2 for a winding reference before the crossing
                // check runs. A repeated directed edge violates its precondition.
                // Removing neighbours and turnbacks already proves triangles and
                // quadrilaterals have distinct sites; check longer open cycles here.
                if scratch_keys.len() > 4 {
                    scratch_keys.sort_unstable();
                    if !scratch_keys.is_sorted_by(|a, b| a < b) {
                        return Ok(false);
                    }
                }
                self.polygon_offsets
                    .push(self.loop_offsets.len().wrapping_sub(1));
                Ok(true)
            },
        }
    }

    fn collect_surface_ring(
        &mut self,
        surface_ring: &SurfaceRing,
        frame: GeographicFrame,
        scratch_sites: &mut Vec<Site>,
        scratch_keys: &mut Vec<[u64; 3]>,
    ) -> Result<bool> {
        let coords = surface_ring.ring.coords();
        let open_len = coords.len().saturating_sub(1);
        if open_len < 3 {
            return Ok(false);
        }
        // Validate the closing coordinate too so invalid closing vertices never bypass admission.
        let _ = frame.spherical_direction(coords.point_at(open_len))?;

        scratch_sites.clear();
        scratch_keys.clear();
        scratch_sites.reserve(open_len);
        scratch_keys.reserve(open_len);

        let reverse = surface_ring.interior == SurfaceSide::Right;
        let xs = coords.xs();
        let ys = coords.ys();
        for step in 0..open_len {
            let idx = if reverse {
                open_len.wrapping_sub(1).wrapping_sub(step)
            } else {
                step
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "idx is strictly below open_len <= coords.len() - 1"
            )]
            let point = Point::new_raw_xy(xs[idx], ys[idx]);
            let ray = frame.spherical_direction(point)?;
            let key = ray_key(ray);
            if scratch_keys.last().copied() == Some(key) {
                continue;
            }
            scratch_sites.push(Site {
                coordinates: [point.x, point.y],
                ray,
            });
            scratch_keys.push(key);
        }
        while scratch_keys.len() > 1 && scratch_keys.first() == scratch_keys.last() {
            scratch_sites.pop();
            scratch_keys.pop();
        }
        let n = scratch_sites.len();
        if n < 3 {
            return Ok(false);
        }
        // Guard against near-antipodal edges and immediate spike/retrace turnbacks.
        for i in 0..n {
            let next = if i.wrapping_add(1) == n {
                0
            } else {
                i.wrapping_add(1)
            };
            let next2 = if next.wrapping_add(1) == n {
                0
            } else {
                next.wrapping_add(1)
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "i, next, and next2 are strictly below n == scratch_sites.len()"
            )]
            if dot(scratch_sites[i].ray, scratch_sites[next].ray) <= MIN_DIRECT_EDGE_DOT
                || scratch_keys[i] == scratch_keys[next2]
            {
                return Ok(false);
            }
        }
        self.loop_sites.extend_from_slice(scratch_sites);
        self.loop_offsets.push(self.loop_sites.len());
        Ok(true)
    }

    fn collect_line(
        &mut self,
        coords: &crate::geometry::CoordSeq,
        frame: GeographicFrame,
        odd_endpoints: &mut Option<HashSet<[u64; 3]>>,
        endpoint_rays: &mut Vec<([u64; 3], Ray)>,
        scratch_sites: &mut Vec<Site>,
        scratch_keys: &mut Vec<[u64; 3]>,
    ) -> Result<bool> {
        let len = coords.len();
        if len < 2 {
            return Ok(false);
        }
        scratch_sites.clear();
        scratch_keys.clear();
        scratch_sites.reserve(len);
        scratch_keys.reserve(len);

        let xs = coords.xs();
        let ys = coords.ys();
        for idx in 0..len {
            #[expect(
                clippy::indexing_slicing,
                reason = "idx is strictly below len == coords.len()"
            )]
            let point = Point::new_raw_xy(xs[idx], ys[idx]);
            let ray = frame.spherical_direction(point)?;
            let key = ray_key(ray);
            if scratch_keys.last().copied() == Some(key) {
                continue;
            }
            scratch_sites.push(Site {
                coordinates: [point.x, point.y],
                ray,
            });
            scratch_keys.push(key);
        }
        let n = scratch_sites.len();
        if n < 2 {
            // Collapsed constant line: let OriginalCells decide residual semantics.
            return Ok(false);
        }
        for i in 0..n.wrapping_sub(1) {
            #[expect(
                clippy::indexing_slicing,
                reason = "i and i + 1 are strictly below n == scratch_sites.len()"
            )]
            if dot(scratch_sites[i].ray, scratch_sites[i.wrapping_add(1)].ray)
                <= MIN_DIRECT_EDGE_DOT
            {
                return Ok(false);
            }
            #[expect(clippy::indexing_slicing, reason = "i + 2 < n is explicitly checked")]
            if i.wrapping_add(2) < n && scratch_keys[i] == scratch_keys[i.wrapping_add(2)] {
                return Ok(false);
            }
        }
        if let Some(odd) = odd_endpoints
            && let (Some(&first_key), Some(&last_key), Some(&first_site), Some(&last_site)) = (
                scratch_keys.first(),
                scratch_keys.last(),
                scratch_sites.first(),
                scratch_sites.last(),
            )
            && first_key != last_key
        {
            for (key, site) in [(first_key, first_site), (last_key, last_site)] {
                if !odd.remove(&key) {
                    odd.insert(key);
                    endpoint_rays.push((key, Ray {
                        coordinates: site.ray,
                    }));
                }
            }
        }
        self.line_sites.extend_from_slice(scratch_sites);
        self.line_offsets.push(self.line_sites.len());
        Ok(true)
    }
}

/// Fast direct S2 point-in-region operand for immutable prepared queries.
pub(super) enum DirectSphericalPointOperand {
    Empty {
        frame: GeographicFrame,
    },
    Full {
        frame: GeographicFrame,
    },
    Indexed {
        index: DirectPointIndex,
        frame: GeographicFrame,
    },
}

impl DirectSphericalPointOperand {
    pub(super) fn try_build(shape: &Shape, frame: GeographicFrame) -> Result<Option<Self>> {
        let Some(owned) = OwnedDirectInput::from_shape(shape, frame, true)? else {
            return Ok(None);
        };
        if owned.is_full {
            return Ok(Some(Self::Full { frame }));
        }
        if owned.is_empty() {
            return Ok(Some(Self::Empty { frame }));
        }
        // SAFETY: `OwnedDirectInput::from_shape` verified finite unit rays,
        // non-antipodal edges, and monotonic CSR offsets.
        let outcome = unsafe { DirectPointIndex::build(owned.as_borrowed()) }
            .map_err(GeometryErrorKind::message)?;
        match outcome {
            DirectOutcome::Ready(index) => Ok(Some(Self::Indexed { index, frame })),
            DirectOutcome::Fallback => Ok(None),
        }
    }

    pub(super) const fn frame(&self) -> GeographicFrame {
        match *self {
            Self::Empty { frame } | Self::Full { frame } | Self::Indexed { frame, .. } => frame,
        }
    }

    pub(super) fn heap_bytes(&self) -> usize {
        match self {
            Self::Empty { .. } | Self::Full { .. } => 0,
            Self::Indexed { index, .. } => index.heap_bytes(),
        }
    }

    pub(super) fn location(&self, point: Point) -> Result<Loc> {
        let ray = self.frame().spherical_direction(point)?;
        match self {
            Self::Empty { .. } => Ok(Loc::Exterior),
            Self::Full { .. } => Ok(Loc::Interior),
            Self::Indexed { index, .. } => {
                let rays = [Ray { coordinates: ray }];
                let mut out = [0_u8; 1];
                // SAFETY: `ray` was produced by `frame.spherical_direction`.
                unsafe {
                    index.locate_batch(&rays, &mut out);
                }
                Ok(decode_loc(out[0]))
            },
        }
    }

    pub(super) fn locations(&self, points: &[Point]) -> Result<Vec<Loc>> {
        match self {
            Self::Empty { frame } => {
                for &point in points {
                    let _ = frame.spherical_direction(point)?;
                }
                Ok(vec![Loc::Exterior; points.len()])
            },
            Self::Full { frame } => {
                for &point in points {
                    let _ = frame.spherical_direction(point)?;
                }
                Ok(vec![Loc::Interior; points.len()])
            },
            Self::Indexed { index, frame } => {
                let mut rays = Vec::with_capacity(points.len());
                frame.spherical_directions(points, &mut rays)?;
                let mut raw = vec![0_u8; points.len()];
                // SAFETY: every ray in `rays` came from `frame.spherical_directions`.
                unsafe {
                    index.locate_batch(&rays, &mut raw);
                }
                Ok(raw.into_iter().map(decode_loc).collect())
            },
        }
    }
}

#[inline]
const fn decode_loc(code: u8) -> Loc {
    match code {
        1 => Loc::Boundary,
        2 => Loc::Interior,
        _ => Loc::Exterior,
    }
}

/// Attempt direct binary S2 Boolean overlay on XY-only non-strict inputs.
///
/// Returns `Ok(None)` when the inputs require `OriginalCells` fallback (e.g.
/// Z/M ordinates, strict mode, n-ary inputs, self-intersections, or exact
/// sub-ULP non-axis line/point incidence).
pub(super) fn try_direct_spherical_overlay(
    inputs: &[&Shape],
    operation: OverlayOp,
    axes: CoordinateAxes,
    strict: bool,
    frame: GeographicFrame,
) -> Result<Option<Shape>> {
    if strict || axes != CoordinateAxes::XY || inputs.len() != 2 {
        return Ok(None);
    }
    let op = match operation {
        OverlayOp::Intersection => DirectBooleanOp::Intersection,
        OverlayOp::Union => DirectBooleanOp::Union,
        OverlayOp::Difference => DirectBooleanOp::Difference,
        OverlayOp::SymmetricDifference => DirectBooleanOp::SymmetricDifference,
    };
    let &[left_shape, right_shape] = inputs else {
        return Ok(None);
    };

    let Some(left) = OwnedDirectInput::from_shape(left_shape, frame, false)? else {
        return Ok(None);
    };
    let Some(right) = OwnedDirectInput::from_shape(right_shape, frame, false)? else {
        return Ok(None);
    };

    // Preserve exact original-angle line/point incidence when neither operand is areal.
    let left_has_area = left.is_full || !left.loop_sites.is_empty();
    let right_has_area = right.is_full || !right.loop_sites.is_empty();
    if !left_has_area && !right_has_area {
        return Ok(None);
    }

    // SAFETY: both `OwnedDirectInput`s verified finite unit rays, non-antipodal
    // edges, and monotonic CSR offsets.
    let outcome =
        unsafe { DirectBooleanResult::execute(op, left.as_borrowed(), right.as_borrowed()) }
            .map_err(GeometryErrorKind::message)?;
    let DirectOutcome::Ready(result) = outcome else {
        return Ok(None);
    };
    reconstruct_shape(&result, inputs, operation, frame).map(Some)
}

#[inline]
fn decode_vertex(vertex: &DirectVertex, frame: GeographicFrame) -> Result<Point> {
    if vertex.has_coordinates != 0 {
        return Ok(Point::new_raw_xy(
            vertex.coordinates[0],
            vertex.coordinates[1],
        ));
    }
    let point = frame.point_from_spherical_direction(vertex.ray)?;
    frame
        .canonical_computed_point(point)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))
}

fn reconstruct_shape(
    result: &DirectBooleanResult,
    inputs: &[&Shape],
    operation: OverlayOp,
    frame: GeographicFrame,
) -> Result<Shape> {
    if result.is_full() {
        return Ok(Shape::Polygon(Polygon::full()));
    }

    let vertices = result.vertices();
    let ring_offsets = result.ring_offsets();
    let polygon_offsets = result.polygon_offsets();
    let line_offsets = result.line_offsets();
    let points_start = result.points_start();

    let poly_count = polygon_offsets.len().saturating_sub(1);
    let line_count = line_offsets.len().saturating_sub(1);
    let point_count = vertices.len().saturating_sub(points_start);
    let mut parts = Vec::with_capacity(
        poly_count
            .saturating_add(line_count)
            .saturating_add(point_count),
    );

    for poly_idx in 0..poly_count {
        #[expect(
            clippy::indexing_slicing,
            reason = "poly_idx + 1 < polygon_offsets.len()"
        )]
        let (r_start, r_end) = (
            polygon_offsets[poly_idx],
            polygon_offsets[poly_idx.wrapping_add(1)],
        );
        if r_start >= r_end {
            continue;
        }
        let mut rings = Vec::with_capacity(r_end.wrapping_sub(r_start));
        for ring_idx in r_start..r_end {
            #[expect(
                clippy::indexing_slicing,
                reason = "ring_idx + 1 < ring_offsets.len() by C++ CSR contract"
            )]
            let (v_start, v_end) = (
                ring_offsets[ring_idx],
                ring_offsets[ring_idx.wrapping_add(1)],
            );
            let ring_verts = vertices
                .get(v_start..v_end)
                .ok_or_else(|| GeometryErrorKind::message("invalid direct spherical ring slice"))?;
            let mut builder = CoordSeqBuilder::with_capacity(
                CoordinateAxes::XY,
                ring_verts.len().wrapping_add(1),
            );
            let mut first = None;
            for v in ring_verts {
                let pt = decode_vertex(v, frame)?;
                if first.is_none() {
                    first = Some(pt);
                }
                builder.push(pt);
            }
            if let Some(first_pt) = first {
                builder.push(first_pt);
            }
            let ring = Ring::try_from_closed(builder.finish()?)?;
            rings.push(SurfaceRing::new(ring, SurfaceSide::Left));
        }
        let shell = rings.remove(0);
        parts.push(Shape::Polygon(Polygon::surface(shell, rings)));
    }

    for line_idx in 0..line_count {
        #[expect(clippy::indexing_slicing, reason = "line_idx + 1 < line_offsets.len()")]
        let (v_start, v_end) = (
            line_offsets[line_idx],
            line_offsets[line_idx.wrapping_add(1)],
        );
        let line_verts = vertices
            .get(v_start..v_end)
            .ok_or_else(|| GeometryErrorKind::message("invalid direct spherical line slice"))?;
        let mut builder = CoordSeqBuilder::with_capacity(CoordinateAxes::XY, line_verts.len());
        for v in line_verts {
            builder.push(decode_vertex(v, frame)?);
        }
        parts.push(Shape::LineString(LineSeq::try_new(builder.finish()?)?));
    }

    if let Some(point_verts) = vertices.get(points_start..) {
        for v in point_verts {
            parts.push(Shape::Point(decode_vertex(v, frame)?));
        }
    }

    if parts.is_empty() {
        return Ok(overlay::empty_nary_overlay_shape(inputs, operation));
    }
    Shape::assemble_atomic_parts(parts, GeometryKind::Polygon, CoordinateAxes::XY)
}
