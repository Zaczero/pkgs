//! Stored-shape derived operations and their dimensional fallback rules.

use crate::NonNegative;
use crate::error::Result;
use crate::geometry::derived::{
    areal_centroid, centroid_is_empty, collection_surface_point, lineal_centroid,
    lineal_surface_point, minimum_area_rectangle, monotone_chain_hull, multipoint_surface_point,
    point_centroid, point_on_surface_line_columns, polygonal_surface_point, polylabel_point,
    shape_from_open_hull, shape_from_selected_hull,
};
use crate::geometry::{
    DirectedOptimizationResult, GeometryErrorKind, LineSeq, Point, Polygon, Ring, Shape,
    bounds_to_shape, carry_ordinates, circular_arc, directed_inradius_scaled,
};

impl Shape {
    #[expect(
        clippy::indexing_slicing,
        reason = "monotone_chain_hull returns source ordinals into this points vector"
    )]
    pub fn minimum_rotated_rectangle(&self) -> Result<Self> {
        if let Self::Point(point) = self {
            return Ok(Self::Point(*point));
        }
        let points = self.first_seen_xy_vertices()?;
        // Empty input has no rectangle: `POLYGON EMPTY` (the operation's areal
        // output type), not the untyped collection the hull yields.
        if points.is_empty() {
            return Ok(Self::empty_polygon());
        }
        let open: Vec<Point> = monotone_chain_hull(&points)
            .into_iter()
            .map(|index| points[index])
            .collect();
        drop(points);
        if open.len() < 3 {
            return carry_ordinates(
                shape_from_open_hull(&open, Self::empty_polygon)?,
                &[self],
                "minimum_rotated_rectangle",
                false,
                &crate::geometry::SourceArcContext::cartesian(),
            );
        }
        Ok(Self::Polygon(Polygon::new(
            Ring::try_from_closed(minimum_area_rectangle(&open)?)?,
            Vec::new(),
        )))
    }

    pub fn centroid(&self) -> Result<Self> {
        if matches!(self, Self::Polygon(polygon) if polygon.is_full()) {
            // Full has zero spatial moment on the supported measuring
            // surfaces. Use the geographic zero-direction convention.
            return Ok(Self::Point(Point::new_raw_xy(0.0, 0.0)));
        }
        // The centroid is always a point; an empty geometry has the empty point
        // as its centroid. The highest nonzero dimension present wins: areal
        // (polygons) over lineal (lines and polygon boundaries) over points.
        // Each dimension is a focused pass evaluated lazily in cascade order,
        // so a normal nonzero-area polygon runs only the triangle fold and
        // never pays the lineal pass's per-edge `sqrt` that its result would
        // discard. The per-dimension sums are independent and require no
        // per-call geometry conversion.
        let is_empty = if let Self::GeometryCollection(collection) = self
            && collection.depth() > 1
        {
            centroid_is_empty(self)
        } else {
            self.is_empty()
        };
        if is_empty {
            return Ok(Self::empty_point());
        }
        // Curves and surfaces, alone or in a collection, take closed-form moments over the
        // same dimension cascade.
        if self.extended_kind().is_some() {
            return circular_arc::centroid(self);
        }
        if let Some((x, y)) = areal_centroid(self)? {
            return Ok(Self::Point(Point::new(x, y)?));
        }
        if let Some((x, y)) = lineal_centroid(self)? {
            return Ok(Self::Point(Point::new(x, y)?));
        }
        if let Some((x, y)) = point_centroid(self)? {
            return Ok(Self::Point(Point::new(x, y)?));
        }
        Ok(Self::empty_point())
    }

    /// A representative point guaranteed to lie on the geometry. Polygonal
    /// input uses an interior scanline point when its rounded coordinates are
    /// covered; otherwise a source boundary point is returned. Empty geometries
    /// yield an empty geometry. Lineal candidates are ranked by the lineal
    /// centroid, whose exact replay can fail on resources.
    pub fn point_on_surface(&self) -> Result<Self> {
        if self.is_empty() {
            return Ok(Self::empty_point());
        }
        // Polygonal input takes the own scanline kernel: one half-open chord
        // scan at the bbox bisector is enough to find a representative without
        // converting the geometry or allocating per edge.
        let polygonal = match self {
            Self::Polygon(polygon) => polygonal_surface_point(std::iter::once(polygon)),
            Self::MultiPolygon(polygons) => polygonal_surface_point(polygons.as_slice().iter()),
            Self::Point(_)
            | Self::MultiPoint(_)
            | Self::LineString(_)
            | Self::MultiLineString(_)
            | Self::GeometryCollection(_)
            | Self::Empty(..) => None,
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        };
        if let Some(point) = polygonal {
            return Ok(Self::Point(point));
        }
        // Lineal and puntal representatives are own columnar kernels too — a
        // line uses an on-line candidate nearest its centroid, and a multipoint
        // uses its nearest-centroid vertex. Collections and degenerate polygons
        // take the dimensional cascade below.
        let native = match self {
            Self::Point(point) => Some(Point::new_raw_xy(point.x, point.y)),
            Self::MultiPoint(points) => multipoint_surface_point(points.xs(), points.ys()),
            Self::LineString(line) => point_on_surface_line_columns(line.xs(), line.ys()),
            Self::MultiLineString(lines) => match lines.as_slice() {
                [line] => point_on_surface_line_columns(line.xs(), line.ys()),
                _ => lineal_surface_point(
                    lines.iter().map(LineSeq::as_coords),
                    lineal_centroid(self)?,
                ),
            },
            // Mixed/nested collections and degenerate polygons (whose interior
            // the scanline could not find) fall to the same dimensional
            // cascade: highest dimension first, areal degeneracy down to its
            // boundary linework and vertices.
            Self::Polygon(_) | Self::MultiPolygon(_) | Self::GeometryCollection(_) => {
                collection_surface_point(self)?
            },
            Self::Empty(..) => None,
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        };
        Ok(native.map_or_else(Self::empty_point, Self::Point))
    }

    pub fn envelope(&self) -> Result<Self> {
        // `envelope` produces bounding boxes, so its natural output type is
        // `Polygon` — an empty input yields `POLYGON EMPTY` (the output-type
        // convention), identical on the scalar and array surfaces. A
        // *non-empty* degenerate box still collapses to its lowest-dimensional
        // form (point/line) via `bounds_to_shape`.
        self.bounds()
            .map_or_else(|| Ok(Self::empty_polygon()), bounds_to_shape)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "hull extrema and chain indices are source ordinals into admitted columns or collected points"
    )]
    #[expect(
        clippy::float_cmp,
        reason = "axis-aligned degeneracy is exact numeric coordinate equality, including signed zeros"
    )]
    pub fn convex_hull(&self) -> Result<Self> {
        // Native monotone chain over first-seen XY vertices (robust
        // orientation turns, collinear vertices dropped). Degenerate hulls
        // reduce to Point/LineString like every degenerate polygon. Surviving
        // vertices are copies of those source points, including Z/M and
        // signed-zero spelling.
        let columns: Option<&crate::geometry::CoordSeq> = match self {
            Self::LineString(line) => Some(line.as_coords()),
            Self::MultiPoint(points) => Some(points),
            Self::Point(_)
            | Self::MultiLineString(_)
            | Self::Polygon(_)
            | Self::MultiPolygon(_)
            | Self::GeometryCollection(_)
            | Self::Empty(..) => None,
            Self::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        };
        if let Some(coords) = columns
            && let Some((&x, &y)) = coords.xs().first().zip(coords.ys().first())
        {
            let order = if coords.ys().iter().all(|&value| value == y) {
                Some(coords.xs())
            } else if coords.xs().iter().all(|&value| value == x) {
                Some(coords.ys())
            } else {
                None
            };
            if let Some(order) = order {
                let (mut low, mut high) = (0, 0);
                for (index, &value) in order.iter().enumerate().skip(1) {
                    if value < order[low] {
                        low = index;
                    }
                    if value > order[high] {
                        high = index;
                    }
                }
                if low == high {
                    return Ok(Self::Point(coords.point_at(low)));
                }
                return shape_from_selected_hull(
                    &[coords.point_at(low), coords.point_at(high)],
                    Self::empty_polygon,
                );
            }
        }
        let points = self.first_seen_xy_vertices()?;
        if points.is_empty() {
            return Ok(Self::empty_polygon());
        }
        let hull: Vec<Point> = monotone_chain_hull(&points)
            .into_iter()
            .map(|index| points[index])
            .collect();
        drop(points);
        shape_from_selected_hull(&hull, Self::empty_polygon)
    }

    pub fn concave_hull(&self, concavity: f64, length_threshold: f64) -> Result<Self> {
        self.concave_hull_scaled(concavity, length_threshold, 1.0)
    }

    pub(crate) fn concave_hull_scaled(
        &self,
        concavity: f64,
        length_threshold: f64,
        scale: f64,
    ) -> Result<Self> {
        crate::geometry::planar_concave_hull_scaled(self, concavity, length_threshold, scale)
    }

    /// The west/south/east/north extreme vertices `[west, south, east,
    /// north]` (numeric X/Y; ties keep the first vertex in storage order;
    /// Z/M ride along). `None` for empty geometry.
    pub fn extremes(&self) -> Option<[Point; 4]> {
        let mut found: Option<[Point; 4]> = None;
        self.for_each_first_point_run(|point| {
            let extremes = found.get_or_insert([point; 4]);
            if point.x < extremes[0].x {
                extremes[0] = point;
            }
            if point.y < extremes[1].y {
                extremes[1] = point;
            }
            if point.x > extremes[2].x {
                extremes[2] = point;
            }
            if point.y > extremes[3].y {
                extremes[3] = point;
            }
        });
        found
    }

    pub(crate) fn polylabel_scaled(&self, tolerance: Option<f64>, scale: f64) -> Result<Self> {
        let tolerance = tolerance
            .map(|value| NonNegative::try_new("tolerance", value).map(NonNegative::get))
            .transpose()?
            .map(|value| value / scale);
        self.polygonal().ok_or(GeometryErrorKind::PolygonRequired)?;
        // The representative point of any empty polygonal input is the empty
        // point.
        if self.is_empty() {
            return Ok(Self::empty_point());
        }
        Ok(polylabel_point(self, tolerance)?.map_or_else(Self::empty_point, Self::Point))
    }

    pub(crate) fn certified_inradius(
        &self,
        tolerance: Option<f64>,
        operation: &'static str,
        scale: f64,
    ) -> Result<Option<DirectedOptimizationResult>> {
        let finite = matches!(
            self.try_for_each_first_xy_point_run(|point| {
                if point.x.is_finite() && point.y.is_finite() {
                    std::ops::ControlFlow::Continue(())
                } else {
                    std::ops::ControlFlow::Break(())
                }
            }),
            std::ops::ControlFlow::Continue(())
        );
        if !finite {
            return Err(GeometryErrorKind::unrepresentable_output(operation));
        }
        directed_inradius_scaled(self, tolerance, scale)
    }
}
