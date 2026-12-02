use super::rectangle::RectangularCandidate;
use super::refine::fan_size;
use super::{
    Candidate, CandidateCertificate, CellClass, CellId, CoverError, CoverStats, Productivity, Shape,
};
use crate::geometry::{Bounds, Coordinates as _, SelectedSphericalComplex, same_point};
use crate::grid::s2::cell::Cell;
use crate::grid::source_query::GridSourceQuery;
use crate::grid::spherical_arc::{
    Bound, CertifiedDegreeWindows, CertifiedLongitudeDegrees, DegreeWindowResult,
};

/// Source-specific classification behind the shared bounded S2 traversal.
pub(super) trait CellClassifier {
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
    /// For a point carrier (including collapsed linework), every leaf cell
    /// containing a point admitted by the same selected query under closed
    /// spherical-cell semantics.
    pub(super) point_leaves: Option<Vec<CellId>>,
}

impl<'a> CoverContext<'a> {
    pub(super) fn prepare(
        source: &Shape,
        mut query: GridSourceQuery<'a>,
    ) -> Result<Self, crate::error::Error> {
        let point_leaves = closed_point_leaves(source, &mut query)?;
        Ok(Self {
            query,
            point_leaves,
        })
    }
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
    complex: &'a SelectedSphericalComplex,
    query: gometry_spherical_sys::SelectedQuery<'a>,
    frame: crate::geographic::GeographicFrame,
}

impl<'a> SphericalContext<'a> {
    /// Bind the same frame used to construct the outer selected source owner.
    pub(super) fn new(
        complex: &'a crate::geometry::SelectedSphericalComplex,
        frame: crate::geographic::GeographicFrame,
    ) -> crate::error::Result<Self> {
        Ok(Self {
            complex,
            query: complex.selected_query()?,
            frame,
        })
    }
}

impl CellClassifier for SphericalContext<'_> {
    fn classify_ids<Ids: IntoIterator<Item = CellId>>(
        &mut self,
        ids: Ids,
        level: u8,
        capacity: usize,
        out: &mut Vec<Candidate>,
        stats: &mut CoverStats,
    ) -> Result<(), CoverError> {
        use gometry_spherical_sys::{QueryRelation, Ray};
        out.clear();
        if out.capacity() < capacity {
            out.reserve(capacity);
        }
        for id in ids {
            debug_assert_eq!(id.level(), level);
            stats.candidate_preparation();
            stats.raw_classify(level);
            let cell = Cell::from_id(id);
            let rays = cell.vertices_point().map(|point| Ray {
                coordinates: [point.x, point.y, point.z],
            });
            // SAFETY: `vertices_point` supplies the four distinct normalized
            // corners of this S2 cell in interior-left order, with positive
            // area and non-antipodal minor-arc sides. The stack array is lent
            // only for the call; the query borrows its own selected source.
            let relation = unsafe { self.query.classify_polygon(&rays) }
                .map_err(crate::geometry::GeometryErrorKind::native_message)?;
            let (class, center_covered) = match relation {
                QueryRelation::Outside => (CellClass::Outside, None),
                QueryRelation::Interior => (CellClass::Interior, None),
                QueryRelation::Boundary => {
                    let center = cell.center_lonlat();
                    let center = self.frame.point_from_geodesic(center).map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    })?;
                    let center = Ray {
                        coordinates: self.complex.site_ray(center)?,
                    };
                    // SAFETY: the actual cell center uses that same admitted
                    // source-frame point codec, not an endpoint chord proxy.
                    let center = unsafe { self.query.covers_point(center) }
                        .map_err(crate::geometry::GeometryErrorKind::native_message)?;
                    stats.center_membership_probe();
                    (CellClass::Boundary, Some(center))
                },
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

/// Leaf owners of lower-dimensional point support under closed-cell semantics.
///
/// Only source points admitted by the selected query contribute leaves. A
/// nonzero curve or any selected area stays on the rectangle-certificate path.
fn closed_point_leaves(
    source: &Shape,
    query: &mut GridSourceQuery<'_>,
) -> crate::error::Result<Option<Vec<CellId>>> {
    if query.has_area() {
        return Ok(None);
    }
    if matches!(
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
    ) {
        return Ok(None);
    }

    let mut leaves = Vec::new();
    let result = source.try_for_each_first_xy_point_run(|point| {
        let covered = match query.covers_point(point) {
            Ok(covered) => covered,
            Err(error) => return std::ops::ControlFlow::Break(error),
        };
        if !covered {
            return std::ops::ControlFlow::Continue(());
        }
        let (longitude, latitude) = crate::grid::canonical_lonlat(point.x, point.y);
        let xyz = super::super::projection::lonlat_to_closed_owner_point(longitude, latitude);
        let leaf = CellId::from_point(xyz);
        leaves.push(leaf);
        for neighbor in leaf.edge_neighbors() {
            if Cell::from_id(neighbor).contains_point(xyz) {
                leaves.push(neighbor);
                // A corner can meet a diagonal leaf as well.  Discover it
                // from an admitted edge neighbour; this is positive-only and
                // never invents an owner from a proxy-negative result.
                for diagonal in neighbor.edge_neighbors() {
                    if diagonal != leaf && Cell::from_id(diagonal).contains_point(xyz) {
                        leaves.push(diagonal);
                    }
                }
            }
        }
        std::ops::ControlFlow::<crate::error::Error>::Continue(())
    });
    if let std::ops::ControlFlow::Break(error) = result {
        return Err(error);
    }
    leaves.sort_unstable();
    leaves.dedup();
    Ok(Some(leaves))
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

struct PendingCandidate {
    id: CellId,
    rectangular: Option<RectangularCandidate>,
    may_intersect: bool,
}

/// Classify a fresh finite fan after gathering its rectangle certificates.
fn classify_ids(
    ctx: &mut CoverContext<'_>,
    ids: impl IntoIterator<Item = CellId>,
    level: u8,
    fan_capacity: usize,
    out: &mut Vec<Candidate>,
    stats: &mut CoverStats,
) -> Result<(), CoverError> {
    out.clear();
    if out.capacity() < fan_capacity {
        out.reserve(fan_capacity);
    }
    let mut pending = Vec::with_capacity(fan_capacity);

    for id in ids {
        stats.candidate_preparation();
        let cell = Cell::from_id(id);
        debug_assert_eq!(id.level(), level);
        let vertices = cell.vertices_lonlat();
        let rect = cell.rect_bound(&vertices);
        let rectangular = ctx
            .point_leaves
            .is_none()
            .then(|| RectangularCandidate::from_bounds(rect_bounds(rect)));
        let may_intersect = match &rectangular {
            Some(candidate) => candidate_may_intersect(&mut ctx.query, candidate)?,
            None => true,
        };
        pending.push(PendingCandidate {
            id,
            rectangular,
            may_intersect,
        });
    }

    for pending in pending {
        let class = classify_candidate(
            ctx,
            pending.id,
            pending.rectangular.as_ref(),
            pending.may_intersect,
            stats,
        )?;
        let center_covered = if class == CellClass::Boundary {
            let center = ctx
                .query
                .covers_point(Cell::from_id(pending.id).center_lonlat())?;
            stats.center_membership_probe();
            Some(center)
        } else {
            None
        };
        out.push(Candidate::new(CandidateCertificate {
            id: pending.id,
            class,
            center_covered,
        }));
    }
    Ok(())
}

/// Classify one candidate using its conservative rectangle certificate.
fn classify_candidate(
    ctx: &mut CoverContext<'_>,
    id: CellId,
    rectangular: Option<&RectangularCandidate>,
    may_intersect: bool,
    stats: &mut CoverStats,
) -> crate::error::Result<CellClass> {
    stats.raw_classify(id.level());
    if let Some(leaves) = &ctx.point_leaves {
        let from = leaves.partition_point(|&leaf| leaf < id.range_min());
        return Ok(
            if leaves.get(from).is_some_and(|&leaf| leaf <= id.range_max()) {
                CellClass::Boundary
            } else {
                CellClass::Outside
            },
        );
    }
    if !may_intersect {
        return Ok(CellClass::Outside);
    }
    let rectangular = rectangular.expect("non-point candidate carries its rectangle");
    if candidate_covers_bounds(&mut ctx.query, rectangular)? {
        Ok(CellClass::Interior)
    } else {
        Ok(CellClass::Boundary)
    }
}

pub(super) const fn rect_bounds(rect: super::super::cell::LatLngRect) -> Bounds {
    Bounds::new_raw(rect.lng_lo, rect.lat_lo, rect.lng_hi, rect.lat_hi)
}
