use crate::error::Result;
use crate::geographic::lonlat::geographic_admission_error;
use crate::geographic::{GeographicFrame, ScalarGeographicView};
#[cfg(test)]
use crate::geometry::overlay::ExactSourceInventory;
use crate::geometry::predicate_spec::Predicate;
use crate::geometry::relate::De9im;
use crate::geometry::source_support::PointMembership;
use crate::geometry::{
    Bounds, Coordinates as _, ExactGeographicTopology, GeographicTopologyRoute, Point,
    PreparedPlan, PreparedPointQueries, Ring, Shape, storage,
};
#[cfg(test)]
use crate::geometry::{CoordSeq, Loc, Polygon, XY, predicates};

#[derive(Clone, Copy)]
pub(crate) struct GeographicPrepared<'a> {
    plan: &'a PreparedPlan,
    view: ScalarGeographicView<'a>,
    bounds_sound: bool,
    chart_route: GeographicTopologyRoute,
}

impl<'a> GeographicPrepared<'a> {
    /// The operand's plan and frame, for a caller running the pre-topology
    /// gates before admitting this pair to a relation.
    pub(crate) const fn plan(&self) -> &'a PreparedPlan {
        self.plan
    }

    pub(crate) const fn frame(&self) -> GeographicFrame {
        self.view.frame()
    }

    pub(crate) const fn view(self) -> ScalarGeographicView<'a> {
        self.view
    }

    /// Whether the operand's raw box stands in for it in this frame.
    pub(crate) const fn bounds_sound(&self) -> bool {
        self.bounds_sound
    }

    pub(crate) const fn chart_route(&self) -> GeographicTopologyRoute {
        self.chart_route
    }

    /// Admit `plan.shape()` once per frame; later pairs reuse the admission
    /// and its box fact from the plan's frame cache.
    pub(crate) fn try_new(
        plan: &'a PreparedPlan,
        frame_cache: &'a crate::geometry::FrameDependentCaches,
        frame: GeographicFrame,
    ) -> crate::error::Result<Self> {
        if let Some((bounds_sound, chart_route)) = frame_cache.geographic_admission(frame) {
            return Ok(Self {
                plan,
                view: ScalarGeographicView::previously_admitted(frame, plan.shape()),
                bounds_sound,
                chart_route,
            });
        }
        let view = ScalarGeographicView::try_new(frame, plan.shape())
            .map_err(|diagnostic| geographic_admission_error(&diagnostic))?;
        let chart_route = crate::geometry::classify_geographic_chart(view);
        let bounds_sound = plan.bounds().is_some_and(|bounds| {
            crate::geometry::raw_coordinate_bounds_are_sound_in_frame(
                Some(plan.shape()),
                bounds,
                frame,
            )
        });
        frame_cache.record_admission(frame, bounds_sound, chart_route);
        Ok(Self {
            plan,
            view,
            bounds_sound,
            chart_route,
        })
    }
}

enum GeographicPointQueryRoute<'a> {
    Cartesian(PreparedPointQueries<'a>),
    Quotient(std::sync::Arc<ExactGeographicTopology>),
}

/// A fixed source's point membership projection, with its geographic route retained.
pub(crate) struct GeographicPointQueries<'a> {
    frame: GeographicFrame,
    membership: PointMembership,
    route: GeographicPointQueryRoute<'a>,
}

impl GeographicPointQueries<'_> {
    /// Admit one coordinate and evaluate it against the prepared source.
    pub(crate) fn query(&self, point: Point) -> Result<bool> {
        let shape = Shape::Point(point);
        ScalarGeographicView::try_new(self.frame, &shape)
            .map_err(|diagnostic| geographic_admission_error(&diagnostic))?;
        self.query_admitted(point)
    }

    fn query_admitted(&self, point: Point) -> Result<bool> {
        let longitude = self
            .frame
            .longitude()
            .canonicalize(point.x)
            .expect("the query point was admitted in the prepared geographic frame");
        let point = Point::new_raw_xy(longitude.get(), point.y);
        match &self.route {
            GeographicPointQueryRoute::Cartesian(queries) => {
                queries.membership(point, self.membership)
            },
            GeographicPointQueryRoute::Quotient(topology) => Ok(self
                .membership
                .accepts(topology.locate_point(point)?.geometry)),
        }
    }
}

impl<'a> GeographicPrepared<'a> {
    pub(crate) fn prepare_point_membership(
        self,
        expected_queries: usize,
        membership: PointMembership,
    ) -> Result<GeographicPointQueries<'a>> {
        let route = match self.chart_route {
            GeographicTopologyRoute::Cartesian => GeographicPointQueryRoute::Cartesian(
                self.plan.prepare_point_queries(expected_queries)?,
            ),
            GeographicTopologyRoute::Quotient => {
                let topology = match membership {
                    PointMembership::BoundaryInclusive => self.exact_topology()?,
                    PointMembership::Strict => {
                        self.plan.geographic_occurrence_topology(self.view)?
                    },
                };
                GeographicPointQueryRoute::Quotient(topology)
            },
        };
        Ok(GeographicPointQueries {
            frame: self.frame(),
            membership,
            route,
        })
    }

    pub(crate) fn exact_topology(self) -> Result<std::sync::Arc<ExactGeographicTopology>> {
        self.plan.geographic_exact_topology(self.view)
    }

    /// Exact set membership of an admitted point in this prepared frame.
    pub(crate) fn point_covers(self, point: Point) -> Result<bool> {
        self.point_membership(point, PointMembership::BoundaryInclusive)
    }

    pub(crate) fn point_membership(
        self,
        point: Point,
        membership: PointMembership,
    ) -> Result<bool> {
        let longitude = self
            .frame()
            .longitude()
            .canonicalize(point.x)
            .expect("the query point was admitted in the prepared geographic frame");
        let point = Point::new_raw_xy(longitude.get(), point.y);
        if self.chart_route == GeographicTopologyRoute::Cartesian {
            return self.plan.cartesian_point_membership(point, membership);
        }
        // Chart linework cannot leave its source latitude interval. Polygon
        // interiors may enclose a pole beyond their boundary vertices.
        if !self.plan.shape().has_area_parts()
            && self
                .plan
                .bounds()
                .is_some_and(|bounds| point.y < bounds.miny() || point.y > bounds.maxy())
        {
            return Ok(false);
        }
        let topology = match membership {
            PointMembership::BoundaryInclusive => self.exact_topology()?,
            PointMembership::Strict => self.plan.geographic_occurrence_topology(self.view)?,
        };
        Ok(membership.accepts(topology.locate_point(point)?.geometry))
    }
}

/// Compute the complete Cartesian relation matrix from exact source witnesses.
pub(crate) fn graph_relate_shapes(left: &Shape, right: &Shape) -> Result<De9im> {
    graph_relate_data(
        &PreparedPlan::transient(left),
        &PreparedPlan::transient(right),
    )
}

/// The geographic relation tests read: a degree frame stands in for a CRS,
/// which is why this helper never leaves the test build.
#[cfg(test)]
fn graph_relate_shapes_geographic(left: &Shape, right: &Shape) -> De9im {
    let unit =
        crate::geographic::AngularFactor::try_new("test degrees", std::f64::consts::PI / 180.0)
            .unwrap();
    let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
    let left = PreparedPlan::transient(left);
    let right = PreparedPlan::transient(right);
    let left_cache = crate::geometry::FrameDependentCaches::default();
    let right_cache = crate::geometry::FrameDependentCaches::default();
    let left_prepared =
        GeographicPrepared::try_new(&left, &left_cache, frame).expect("fixture admits");
    let right_prepared =
        GeographicPrepared::try_new(&right, &right_cache, frame).expect("fixture admits");
    graph_relate_data_geographic_q(&left_prepared, &right_prepared).unwrap()
}

pub(crate) fn graph_relate_data(left: &PreparedPlan, right: &PreparedPlan) -> Result<De9im> {
    super::evaluator::relate(left, right)
}

#[cfg(test)]
pub(crate) fn partition_relate_data(left: &PreparedPlan, right: &PreparedPlan) -> Result<De9im> {
    let inventory = ExactSourceInventory::from_rows_with_occurrences(
        [left.shape().into(), right.shape().into()].into_iter(),
    )?;
    let mut budget = crate::geometry::ExpansionBudget::new("relate", "exact partition");
    let partition = inventory.partition(&mut budget)?;
    inventory.relate(&partition)
}

pub(crate) fn graph_relate_data_geographic(
    left: GeographicPrepared<'_>,
    right: GeographicPrepared<'_>,
) -> Result<De9im> {
    debug_assert_eq!(left.frame(), right.frame());
    if left.chart_route().combine(right.chart_route()) == GeographicTopologyRoute::Cartesian {
        return graph_relate_data(left.plan(), right.plan());
    }
    graph_relate_data_geographic_q(&left, &right)
}

/// Set intersection is insensitive to repeated shared collection owners.
/// Full DE-9IM relations keep their occurrence-aware source inventory.
pub(crate) fn graph_intersects_data_geographic(
    left: &GeographicPrepared<'_>,
    right: &GeographicPrepared<'_>,
) -> Result<bool> {
    debug_assert_eq!(left.frame(), right.frame());
    if let Shape::Point(point) = left.plan().shape() {
        return right.point_covers(*point);
    }
    if let Shape::Point(point) = right.plan().shape() {
        return left.point_covers(*point);
    }
    if left.chart_route().combine(right.chart_route()) == GeographicTopologyRoute::Cartesian {
        return super::evaluator::predicate(left.plan(), right.plan(), Predicate::Intersects);
    }
    ExactGeographicTopology::from_views_as_set(
        left.frame(),
        [left.view(), right.view()].into_iter(),
    )?
    .relate_pair()
    .map(crate::geometry::De9im::is_intersects)
}

fn graph_relate_data_geographic_q(
    left: &GeographicPrepared<'_>,
    right: &GeographicPrepared<'_>,
) -> Result<De9im> {
    debug_assert_eq!(left.frame(), right.frame());
    ExactGeographicTopology::from_views(left.frame(), [left.view(), right.view()].into_iter())?
        .relate_pair()
}

/// A closed ring with real extent and a nonzero exact area.
pub(crate) fn ring_has_area(ring: &Ring) -> bool {
    ring.coord_count() >= Ring::MIN_VERTICES_CLOSED
        && !crate::geometry::ring_winding(ring).is_degenerate()
}

/// Whether `shape` is exactly the box `bounds`: a hole-free polygon whose every
/// vertex sits on the box, whose every step runs along one of its sides, which
/// reaches all four corners, and whose winding encloses the box. Extra
/// collinear vertices along a side are admitted; a degenerate box, or a ring
/// whose traversals cancel, is not.
pub(crate) fn is_axis_aligned_rectangle(shape: &Shape, bounds: Bounds) -> bool {
    is_axis_aligned_rectangle_row(storage::ShapeRow::Shape(shape), bounds)
}

/// Whether a storage row is one exactly filled axis-aligned rectangle.
pub(crate) fn is_axis_aligned_rectangle_row(row: storage::ShapeRow<'_>, bounds: Bounds) -> bool {
    let Some(mut rings) = row.polygon_rings() else {
        return false;
    };
    let Some(shell) = rings.next() else {
        return false;
    };
    if rings.next().is_some() {
        return false;
    }
    is_axis_aligned_rectangle_ring(&shell, bounds)
}

/// Single-pass fast-path intersection check between a polygon row and a filled
/// axis-aligned query rectangle `query`, reading `row.polygon_rings()` once.
///
/// Returns `Some(true)` when intersection is certified (disjoint bounds return
/// `Some(false)`):
/// - hole-free axis-aligned rectangle whose bounds intersect `query`;
/// - hole-free nondegenerate polygon whose bounds lie wholly inside `query`;
/// - holed 5-vertex rectangular shell with an exposed side touched by `query`.
///
/// Returns `None` when general exact evaluation is still needed.
#[inline]
pub(crate) fn polygon_intersects_rectangle_fast(
    row: storage::ShapeRow<'_>,
    bounds: Bounds,
    query: Bounds,
) -> Option<bool> {
    if !query.intersects(bounds) {
        return Some(false);
    }
    let mut rings = row.polygon_rings()?;
    let shell = rings.next()?;
    if let Some(first_hole) = rings.next() {
        // Polygon with holes: only a 5-vertex rectangular shell can certify
        // an exposed touched side without general evaluation.
        if shell.coord_count() != 5 || !is_axis_aligned_rectangle_ring(&shell, bounds) {
            return None;
        }
        let (use_x, low, edge) = if query.minx() <= bounds.minx() {
            (true, true, bounds.minx())
        } else if query.maxx() >= bounds.maxx() {
            (true, false, bounds.maxx())
        } else if query.miny() <= bounds.miny() {
            (false, true, bounds.miny())
        } else if query.maxy() >= bounds.maxy() {
            (false, false, bounds.maxy())
        } else {
            return None;
        };
        let side_exposed = std::iter::once(first_hole).chain(rings).all(|hole| {
            hole.xy_columns().is_some_and(|(xs, ys)| {
                let lane = if use_x { xs } else { ys };
                if low {
                    lane.iter().all(|&v| v > edge)
                } else {
                    lane.iter().all(|&v| v < edge)
                }
            })
        });
        return side_exposed.then_some(true);
    }
    // Hole-free polygon: check axis-aligned rectangle first, then wholly-inside
    // nondegenerate support.
    if is_axis_aligned_rectangle_ring(&shell, bounds) {
        return Some(true);
    }
    if query.minx() <= bounds.minx()
        && bounds.maxx() <= query.maxx()
        && query.miny() <= bounds.miny()
        && bounds.maxy() <= query.maxy()
        && !crate::geometry::ring_winding(&shell).is_degenerate()
    {
        return Some(true);
    }
    None
}

/// A query touching a rectangular shell intersects the polygon if a touched
/// side is strictly separated from every hole. Other contacts, including a
/// query wholly inside a hole, are left to ordinary polygon refinement.
pub(crate) fn exposed_box_side_intersects(
    row: storage::ShapeRow<'_>,
    bounds: Bounds,
    query: Bounds,
) -> bool {
    if !query.intersects(bounds) {
        return false;
    }
    let Some(mut rings) = row.polygon_rings() else {
        return false;
    };
    let Some(shell) = rings.next() else {
        return false;
    };
    // Longer perimeters may contain canceled retraces. Use the general
    // evaluator rather than assuming every stored segment is occupied.
    if shell.coord_count() != 5 || !is_axis_aligned_rectangle_ring(&shell, bounds) {
        return false;
    }
    // Test one touched side. Failing to certify it is not a disjoint verdict.
    let (use_x, low, edge) = if query.minx() <= bounds.minx() {
        (true, true, bounds.minx())
    } else if query.maxx() >= bounds.maxx() {
        (true, false, bounds.maxx())
    } else if query.miny() <= bounds.miny() {
        (false, true, bounds.miny())
    } else if query.maxy() >= bounds.maxy() {
        (false, false, bounds.maxy())
    } else {
        return false;
    };
    rings.all(|hole| {
        hole.xy_columns().is_some_and(|(xs, ys)| {
            let lane = if use_x { xs } else { ys };
            if low {
                lane.iter().all(|&v| v > edge)
            } else {
                lane.iter().all(|&v| v < edge)
            }
        })
    })
}

#[inline]
#[expect(
    clippy::float_cmp,
    reason = "rectangle certification compares represented coordinates with their exact bounds"
)]
fn is_axis_aligned_rectangle_ring(
    shell: &(impl crate::geometry::Coordinates + ?Sized),
    bounds: Bounds,
) -> bool {
    if bounds.has_collapsed_axis() {
        return false;
    }
    if shell.coord_count() < 5 {
        return false;
    }
    let Some((xs, ys)) = shell.xy_columns() else {
        return false;
    };
    // A closed four-edge ring visits all four corners in perimeter order
    // precisely when its two opposite ordinates alternate in each axis.
    if let ([a, b, c, d, _], [e, f, g, h, _]) = (xs, ys) {
        let across =
            |a: f64, b: f64, lo: f64, hi: f64| (a == lo && b == hi) || (a == hi && b == lo);
        return (a == b
            && c == d
            && f == g
            && h == e
            && across(*a, *c, bounds.minx(), bounds.maxx())
            && across(*e, *f, bounds.miny(), bounds.maxy()))
            || (e == f
                && g == h
                && b == c
                && d == a
                && across(*a, *b, bounds.minx(), bounds.maxx())
                && across(*e, *g, bounds.miny(), bounds.maxy()));
    }
    let mut seen = [false; 4];
    for (&x, &y) in xs
        .iter()
        .zip(ys)
        .take(shell.coord_count().saturating_sub(1))
    {
        let on_vertical = x == bounds.minx() || x == bounds.maxx();
        let on_horizontal = y == bounds.miny() || y == bounds.maxy();
        if !on_vertical && !on_horizontal {
            return false;
        }
        if on_vertical && on_horizontal {
            match (x == bounds.maxx(), y == bounds.maxy()) {
                (false, false) => seen[0] = true,
                (false, true) => seen[1] = true,
                (true, false) => seen[2] = true,
                (true, true) => seen[3] = true,
            }
        }
    }
    if xs
        .array_windows::<2>()
        .zip(ys.array_windows::<2>())
        .any(|([x0, x1], [y0, y1])| {
            !((x0 == x1 && (*x0 == bounds.minx() || *x0 == bounds.maxx()))
                || (y0 == y1 && (*y0 == bounds.miny() || *y0 == bounds.maxy())))
        })
    {
        return false;
    }
    seen.iter().all(|&corner| corner) && !crate::geometry::ring_winding(shell).is_degenerate()
}

#[cfg(test)]
mod tests;
