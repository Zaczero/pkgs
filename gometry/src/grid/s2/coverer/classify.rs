use super::rectangle::RectangularCandidate;
use super::refine::fan_size;
use super::{
    Candidate, CandidateCertificate, CellClass, CellId, CoverError, CoverStats, Productivity, Shape,
};
use crate::geographic::spherical_angles::SphericalCenterFrame;
use crate::geometry::{
    Bounds, Coordinates as _, Loc, Point, PreparedPlan, SelectedSphericalComplex, same_point,
};
use crate::grid::s2::cell::Cell;
use crate::grid::source_query::GridSourceQuery;
use crate::grid::spherical_arc::{
    Bound, CertifiedDegreeWindows, CertifiedLongitudeDegrees, DegreeWindowResult,
};

/// Source-specific classification behind the shared bounded S2 traversal.
pub(super) trait CellClassifier {
    /// An enclosing loop can prove a subtree productive, but cannot be
    /// emitted as a boundary cell if the rest of the pass exceeds budget.
    fn requires_split(&self, _level: u8) -> bool {
        false
    }

    /// Classify one finite fan; certificates preserve actual center membership.
    fn classify_ids<Ids: IntoIterator<Item = CellId>>(
        &mut self,
        ids: Ids,
        level: u8,
        capacity: usize,
        out: &mut Vec<Candidate>,
        stats: &mut CoverStats,
    ) -> Result<(), CoverError>;
}

/// Prepared once per source; all candidate facts come from its selected query.
pub(super) struct CoverContext<'a> {
    pub(super) query: GridSourceQuery<'a>,
}

fn candidate_may_intersect(
    query: &mut GridSourceQuery<'_>,
    candidate: &RectangularCandidate,
) -> crate::error::Result<bool> {
    let DegreeWindowResult::Windows(windows) = candidate.windows() else {
        return Ok(true);
    };
    let mut any = false;
    for bounds in candidate_window_bounds(windows).into_iter().flatten() {
        any = true;
        if query.may_intersect_bounds(bounds)? {
            return Ok(true);
        }
    }
    Ok(!any)
}

fn candidate_covers_bounds(
    query: &mut GridSourceQuery<'_>,
    candidate: &RectangularCandidate,
) -> crate::error::Result<bool> {
    let DegreeWindowResult::Windows(windows) = candidate.windows() else {
        return Ok(false);
    };
    let mut positive_width = false;
    for bounds in candidate_window_bounds(windows).into_iter().flatten() {
        if bounds.minx() >= bounds.maxx() {
            continue;
        }
        positive_width = true;
        if !query.covers_area_bounds(bounds)? {
            return Ok(false);
        }
    }
    Ok(positive_width)
}

fn candidate_window_bounds(windows: CertifiedDegreeWindows) -> [Option<Bounds>; 2] {
    let latitude = windows.latitude;
    let one =
        |longitude: Bound| Bounds::new_raw(longitude.lo, latitude.lo, longitude.hi, latitude.hi);
    match windows.longitude {
        CertifiedLongitudeDegrees::Full => [
            Some(Bounds::new_raw(-180.0, latitude.lo, 180.0, latitude.hi)),
            None,
        ],
        CertifiedLongitudeDegrees::One(longitude) => [Some(one(longitude)), None],
        CertifiedLongitudeDegrees::Two([west, east]) => [Some(one(west)), Some(one(east))],
    }
}

impl CellClassifier for CoverContext<'_> {
    fn classify_ids<Ids: IntoIterator<Item = CellId>>(
        &mut self,
        ids: Ids,
        level: u8,
        capacity: usize,
        out: &mut Vec<Candidate>,
        stats: &mut CoverStats,
    ) -> Result<(), CoverError> {
        classify_ids(self, ids, level, capacity, out, stats)
    }
}

/// Borrowed query state for an already-admitted spherical source.
pub(super) struct SphericalContext<'a> {
    source: &'a Shape,
    complex: &'a SelectedSphericalComplex,
    query: gometry_spherical_sys::SelectedQuery<'a>,
    arcs: std::cell::OnceCell<Box<super::points::SourceArcs>>,
    locations: Option<Box<crate::geometry::PreparedSphericalPoints>>,
    centers: Option<SphericalCenterFrame>,
    selection_level: u8,
    frontier: Option<Vec<CellId>>,
    frontier_limit: usize,
}

impl<'a> SphericalContext<'a> {
    /// Bind the same frame used to construct the outer selected source owner.
    pub(super) fn new(
        source: &'a Shape,
        complex: &'a crate::geometry::SelectedSphericalComplex,
        frame: crate::geographic::GeographicFrame,
        min_level: u8,
        rule: super::CoverRule,
    ) -> crate::error::Result<Self> {
        Ok(Self {
            source,
            complex,
            query: complex.selected_query()?,
            arcs: std::cell::OnceCell::new(),
            locations: None,
            centers: (rule == super::CoverRule::Center)
                .then(|| SphericalCenterFrame::new(frame))
                .transpose()?,
            selection_level: min_level,
            frontier: None,
            frontier_limit: 0,
        })
    }
}

impl SphericalContext<'_> {
    /// Begin a complete overlap step. If even one search-only parent could
    /// not be retained, replay from the roots rather than using a partial cut.
    pub(super) const fn begin_step(&mut self, level: u8, limit: usize) -> Option<Vec<CellId>> {
        self.selection_level = level;
        self.frontier_limit = limit;
        self.frontier.replace(Vec::new())
    }

    fn classify_loop(
        &mut self,
        rays: [gometry_spherical_sys::Ray; 4],
    ) -> crate::error::Result<CellClass> {
        use gometry_spherical_sys::QueryRelation;
        // SAFETY: all loops are four normalized, interior-left directions
        // on one open face hemisphere. Even level 30 has UV spans >= 2^-30,
        // far larger than the site displacement, so edges remain noncrossing,
        // non-antipodal and distinct. The query borrows the array synchronously.
        let relation = unsafe { self.query.classify_polygon(&rays) }
            .map_err(crate::geometry::GeometryErrorKind::native_message)?;
        Ok(match relation {
            QueryRelation::Outside => CellClass::Outside,
            QueryRelation::Interior => CellClass::Interior,
            QueryRelation::Boundary => CellClass::Boundary,
        })
    }

    fn enclosure(&mut self, cell: Cell) -> crate::error::Result<CellClass> {
        self.classify_loop(
            cell.descendant_enclosure()
                .map(|p| gometry_spherical_sys::Ray {
                    coordinates: [p.x, p.y, p.z],
                }),
        )
    }

    fn arcs(&self) -> crate::error::Result<&super::points::SourceArcs> {
        self.arcs
            .get_or_try_init(|| {
                super::points::SourceArcs::new(self.source, self.complex.spherical_frame())
                    .map(Box::new)
            })
            .map(Box::as_ref)
    }

    /// Locate an angular site written in the source frame. Rounded unit
    /// vectors can miss even an exact meridian through a cell center.
    fn location(&mut self, point: Point) -> crate::error::Result<Loc> {
        if self.locations.is_none() {
            let plan = PreparedPlan::transient(self.source);
            self.locations = Some(Box::new(
                plan.spherical_point_queries(self.complex.spherical_frame())?,
            ));
        }
        self.locations
            .as_mut()
            .expect("prepared source locations")
            .location(point)
    }

    /// Certify contacts without rebuilding a joint source/cell graph for
    /// every cell along a shared edge. Use only in the published angular
    /// frame: the general area relation re-admits corners in other frames.
    fn area_contact(&mut self, cell: Cell) -> crate::error::Result<Option<CellClass>> {
        match self.location(cell.center_lonlat())? {
            Loc::Exterior => {
                // One covered corner proves contact, and the uncovered
                // center already rules out full coverage.
                for corner in cell.vertices_lonlat() {
                    if self.location(corner)? != Loc::Exterior {
                        return Ok(Some(CellClass::Boundary));
                    }
                }
                // A short aligned edge can touch the middle of a cell edge
                // without reaching a corner. An authored site is a witness
                // only if selected by the source as well as by the cell.
                if let Some(point) = super::points::vertex_witness(self.source, cell)?
                    && self.location(point)? != Loc::Exterior
                {
                    return Ok(Some(CellClass::Boundary));
                }
            },
            Loc::Interior if self.source.polygonal().is_some() => {
                // With no input span in the connected open cell the area
                // label is constant there. Its closure covers the boundary
                // as well. A mixed collection could have an isolated center.
                if self.arcs()?.avoids_open_cell(cell)? {
                    return Ok(Some(CellClass::Interior));
                }
            },
            Loc::Interior | Loc::Boundary => {},
        }
        Ok(None)
    }

    fn resolve_boundary(&mut self, cell: Cell) -> crate::error::Result<CellClass> {
        let frame = self.complex.spherical_frame();
        // Rounded unit vectors can reverse the order of nearly coincident
        // arcs. The two nested probes settle separated cases. If contact or
        // full containment can change, compare the original angular sites.
        let inner = self.classify_loop(cell.inset().map(|p| gometry_spherical_sys::Ray {
            coordinates: [p.x, p.y, p.z],
        }))?;
        if inner == CellClass::Boundary {
            return Ok(inner);
        }
        if self.source.topological_dimension() == crate::geometry::Dimension::Curve {
            return Ok(if self.arcs()?.meets_linework(cell)? {
                CellClass::Boundary
            } else {
                CellClass::Outside
            });
        }
        if frame == crate::geographic::GeographicFrame::crs84()
            && let Some(class) = self.area_contact(cell)?
        {
            return Ok(class);
        }
        // A selected area relation needs one common original-cell graph.
        // Spell the four grid sites in its native axes, units and meridian,
        // using the same conversion as the center rule.
        let mut polygon = cell.boundary_shape()?;
        if frame != crate::geographic::GeographicFrame::crs84() {
            let native = SphericalCenterFrame::new(frame)?;
            polygon = polygon.map_points(&|point| native.native_point(point))?;
        }
        let relation = crate::geometry::spherical_relate(self.source, &polygon, frame)?;
        Ok(if relation.is_disjoint() {
            CellClass::Outside
        } else if relation.is_covers() {
            CellClass::Interior
        } else {
            CellClass::Boundary
        })
    }
}

impl CellClassifier for SphericalContext<'_> {
    fn requires_split(&self, level: u8) -> bool {
        level < self.selection_level
    }

    fn classify_ids<Ids: IntoIterator<Item = CellId>>(
        &mut self,
        ids: Ids,
        level: u8,
        capacity: usize,
        out: &mut Vec<Candidate>,
        stats: &mut CoverStats,
    ) -> Result<(), CoverError> {
        out.clear();
        if out.capacity() < capacity {
            out.reserve(capacity);
        }
        for id in ids {
            debug_assert_eq!(id.level(), level);
            stats.candidate_preparation();
            stats.raw_classify(level);
            let cell = Cell::from_id(id);
            // Forced levels include the earlier boundary levels of a
            // complete adaptive pass. Only enclosed interiors can stop early.
            let mut class = self.enclosure(cell)?;
            if level >= self.selection_level && class == CellClass::Boundary {
                // Remember the enclosing result, even if the published cell
                // subsequently resolves to Outside or Interior. Neither of
                // those two conclusions would necessarily hold for children.
                if let Some(frontier) = &mut self.frontier {
                    if frontier.len() < self.frontier_limit {
                        frontier.push(id);
                    } else {
                        self.frontier = None;
                    }
                }
                class = self.resolve_boundary(cell)?;
            }
            let center_covered = if class == CellClass::Boundary
                && level >= self.selection_level
                && let Some(centers) = &self.centers
            {
                let center = centers.native_point(cell.center_lonlat())?;
                stats.center_membership_probe();
                Some(self.location(center)? != Loc::Exterior)
            } else {
                None
            };
            out.push(Candidate::new(CandidateCertificate {
                id,
                class,
                center_covered,
            }));
        }
        Ok(())
    }
}

pub(super) fn has_segments(source: &Shape) -> bool {
    matches!(
        source.for_each_first_xy_segment_chain(|chain| {
            if chain
                .segment_pairs()
                .any(|[start, end]| !same_point(start, end))
            {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        }),
        std::ops::ControlFlow::Break(())
    )
}

/// Retain isolated sites admitted by the selected source. Closed owners
/// depend on the requested level, not on the ancestors of a leaf lookup.
pub(super) fn selected_points(
    source: &Shape,
    query: &mut GridSourceQuery<'_>,
) -> crate::error::Result<Option<Shape>> {
    if query.has_area() || has_segments(source) {
        return Ok(None);
    }

    let mut points = Vec::new();
    let result = source.try_for_each_first_xy_point_run(|point| {
        let covered = match query.covers_point(point) {
            Ok(covered) => covered,
            Err(error) => return std::ops::ControlFlow::Break(error),
        };
        if !covered {
            return std::ops::ControlFlow::Continue(());
        }
        let (longitude, latitude) = crate::grid::canonical_lonlat(point.x, point.y);
        points.push(crate::geometry::Point::new_raw_xy(longitude, latitude));
        std::ops::ControlFlow::<crate::error::Error>::Continue(())
    });
    if let std::ops::ControlFlow::Break(error) = result {
        return Err(error);
    }
    Ok(Some(Shape::multi_point(
        crate::geometry::CoordinateAxes::XY,
        crate::geometry::CoordSeq::try_from_points(&points)?,
    )))
}

/// Classify every descendant of `id` at exactly `target` level into `out`.
/// The finite fan owns its probe set: adjacent fans may repeat a point, but no
/// point result survives this call.
pub(super) fn stage_children_at(
    ctx: &mut impl CellClassifier,
    id: CellId,
    target: u8,
    reuse: Option<Productivity>,
    out: &mut Vec<Candidate>,
    stats: &mut CoverStats,
) -> Result<(), CoverError> {
    match reuse {
        Some(Productivity::Children(batch)) => {
            let fan_capacity = fan_size(id.level(), target);
            let end = id.child_end_at(target);
            let mut expected = id.child_begin_at(target);
            debug_assert_eq!(batch.candidates.len(), fan_capacity);
            debug_assert!(batch.candidates.iter().all(|candidate| {
                let matches = candidate.certificate.id == expected;
                expected = expected.next();
                matches
            }));
            debug_assert_eq!(expected, end);
            out.clear();
            if out.capacity() < fan_capacity {
                out.reserve(fan_capacity);
            }
            for candidate in batch.candidates {
                let level = candidate.certificate.id.level();
                stats.carried_certificate_hit(level);
                if candidate.productivity.is_some() {
                    stats.productive_path_reuse(level);
                }
                out.push(candidate);
            }
            stats.observe_batch(out);
            return Ok(());
        },
        Some(Productivity::Terminal) => {
            debug_assert!(false, "terminal productivity cannot refine");
        },
        None => {},
    }
    let end = id.child_end_at(target);
    let mut cursor = id.child_begin_at(target);
    let ids = std::iter::from_fn(|| {
        (cursor != end).then(|| {
            let current = cursor;
            cursor = cursor.next();
            current
        })
    });
    ctx.classify_ids(ids, target, fan_size(id.level(), target), out, stats)?;
    stats.observe_batch(out);
    Ok(())
}

pub(super) fn classify_one(
    ctx: &mut impl CellClassifier,
    id: CellId,
    stats: &mut CoverStats,
) -> Result<Candidate, CoverError> {
    let mut out = Vec::with_capacity(1);
    ctx.classify_ids(std::iter::once(id), id.level(), 1, &mut out, stats)?;
    Ok(out.pop().expect("one candidate was classified"))
}

/// Chart and Planar curve candidates use conservative rectangle certificates.
fn classify_ids(
    ctx: &mut CoverContext<'_>,
    ids: impl IntoIterator<Item = CellId>,
    level: u8,
    fan_capacity: usize,
    out: &mut Vec<Candidate>,
    stats: &mut CoverStats,
) -> Result<(), CoverError> {
    out.clear();
    out.reserve(fan_capacity);
    for id in ids {
        stats.candidate_preparation();
        let cell = Cell::from_id(id);
        debug_assert_eq!(id.level(), level);
        let rect = cell.rect_bound(&cell.vertices_lonlat());
        let rectangular = RectangularCandidate::from_bounds(rect_bounds(rect));
        stats.raw_classify(level);
        let class = if !candidate_may_intersect(&mut ctx.query, &rectangular)? {
            CellClass::Outside
        } else if candidate_covers_bounds(&mut ctx.query, &rectangular)? {
            CellClass::Interior
        } else {
            CellClass::Boundary
        };
        let center_covered = if class == CellClass::Boundary {
            let center = ctx.query.covers_point(cell.center_lonlat())?;
            stats.center_membership_probe();
            Some(center)
        } else {
            None
        };
        out.push(Candidate::new(CandidateCertificate {
            id,
            class,
            center_covered,
        }));
    }
    Ok(())
}

pub(super) const fn rect_bounds(rect: super::super::cell::LatLngRect) -> Bounds {
    Bounds::new_raw(rect.lng_lo, rect.lat_lo, rect.lng_hi, rect.lat_hi)
}
