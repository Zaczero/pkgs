//! Private spherical line/point reconstruction through native selection.
//!
//! Scope: isolated points, a single edge with marks, or a strict crossing of
//! two edges on the admitted native longitude lift.
//! A one-knot search uses proved visits, not prequalified fixture stations.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use super::cells::OriginalCells;
use super::decomposition::original::OriginalAtlas;
use super::emission::projected_field_parameter_with_work;
use super::graph::SourceFragment;
use super::graph::original::events::{EventOrigin, EventWord, OriginalEvents, RoutedLink};
use super::grid_cells::{
    ArcSlots, Carrier, ComponentStep, EventCell, ExactStation, ExactVisitStep, ExactVisits,
    Lattice, SlotStep, Visit, VisitComponents, VisitLimit, longitude_half_turn_order,
};
use crate::collections::{iter_in_direction, try_binary_location_by};
use crate::error::{ErrorKind, ResourceError, Result};
use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
use crate::geographic::{GeographicFrame, NormalArc};
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::topology::grid_retry::{CursorStep, RetryFrontier, Review};
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::{
    ChartMetric, CoordinateAxes, ExactRational, GeometryErrorKind, OverlayOp, Point, Shape,
    SourceArcContext, same_topological_coordinate,
};
use crate::work::Work;

mod area;
mod event_placements;
mod link_edits;
mod meridian_return;
mod occurrence_ledger;
mod participation;
mod shared_route;
use event_placements::EventPlacements;
use link_edits::{JointUndo, split_joint_link, split_replacements};
use occurrence_ledger::OccurrenceLedger;
use participation::{
    LinkConflict, Participation, SharedSpans, direct_participation, joint_participation,
    shared_spans, span_key,
};
use shared_route::SharedRouteAtoms;

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub(in crate::geometry) enum Reconstruction {
    Selected {
        shape: Shape,
        witness: Option<f64>,
        conflicts: usize,
    },
    Incompatible,
    Unresolved,
}

/// One operation-owned account. Every retained search entry is charged on
/// admission, and every visit/reconsideration is charged before execution.
/// Callers choose one deterministic allowance for the whole compound result.
pub(in crate::geometry) struct GridWork {
    remaining: u64,
    limit: u64,
    operation: &'static str,
}
#[cfg(test)]
std::thread_local! {
    static JOINT_RETRACTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl GridWork {
    #[cfg(test)]
    pub(in crate::geometry) fn take_joint_retractions() -> usize {
        JOINT_RETRACTIONS.with(|count| count.replace(0))
    }
    pub(in crate::geometry) const fn new(operation: &'static str, limit: u64) -> Self {
        Self {
            remaining: limit,
            limit,
            operation,
        }
    }

    #[cfg(test)]
    pub(in crate::geometry) const fn spent(&self) -> u64 {
        self.limit.wrapping_sub(self.remaining)
    }
}
impl Work for GridWork {
    type Error = crate::error::Error;
    fn charge(&mut self, ticks: u64) -> Result<()> {
        self.remaining = self.remaining.checked_sub(ticks).ok_or({
            GeometryErrorKind::GeographicGridWorkLimit {
                operation: self.operation,
                limit: self.limit,
            }
        })?;
        Ok(())
    }
    fn charge_product(&mut self, count: usize, ticks: usize) -> Result<()> {
        self.charge(
            u64::try_from(count)
                .unwrap_or(u64::MAX)
                .saturating_mul(u64::try_from(ticks).unwrap_or(u64::MAX)),
        )
    }
}

/// One exact source catalogue and native angular result. Out-of-scope branch,
/// background, or work not proved by the bounded recovery stays private.
pub(in crate::geometry) fn select<M: ChartMetric>(
    sources: SourceCatalog,
    size: (f64, f64),
    origin: (f64, f64),
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut GridWork,
) -> Result<Reconstruction> {
    let frame = sources.spherical_frame();
    let Some(grid) = Lattice::in_frame(frame, size, origin) else {
        return Ok(Reconstruction::Unresolved);
    };
    // A boundaryless catalogue has no edge or ring validity to rebuild.
    // Validate authored coordinates before classifying their snapped images.
    let has_rings = sources
        .polygons
        .iter()
        .any(|polygon| !polygon.paths.is_empty());
    if !has_rings && sources.edge_count() == 0 {
        for source in &sources.points {
            work.charge_into_error(1)?;
            frame
                .longitude()
                .canonicalize(source.point.x)
                .and_then(|_| crate::geographic::Latitude::try_new(frame, source.point.y))
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        }
    }
    let Some(latitudes) =
        sources.grid_point_latitudes(frame, PlanarGrid::new(size, origin), work)?
    else {
        return Ok(Reconstruction::Incompatible);
    };
    let result = if has_rings {
        area::select(sources, &grid, &latitudes, axes, operation, context, work)
    } else {
        reconstruct(sources, &grid, &latitudes, axes, operation, context, work)
    };
    match result {
        Err(error) if matches!(error.kind(), ErrorKind::IntegrationIncomplete { .. }) => {
            Ok(Reconstruction::Unresolved)
        },
        other => other,
    }
}

struct Mark {
    site: Point,
    witness: Option<f64>,
}

fn incomplete(missing: &'static str) -> crate::error::Error {
    ErrorKind::IntegrationIncomplete {
        component: "routed line experiment",
        missing: missing.into(),
    }
    .into()
}

/// Publish the canonical spelling only if it is also a literal grid slot.
/// The caller proves the incoming signed spelling on its own source sheet.
fn canonical_seam_site(
    frame: GeographicFrame,
    grid: &Lattice,
    site: Point,
    work: &mut impl Work,
) -> Result<Option<Point>> {
    work.charge_into_error(1)?;
    if !grid.has_signed_seam_slots(site.y, work)? {
        return Ok(None);
    }
    let canonical = frame
        .canonical_computed_point(site)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
    Ok(Some(canonical))
}

/// At the physical seam, each literal spelling retains its own inverse
/// window. Two exclusions, unlike one failed nomination, prove absence.
fn visit_site(
    frame: GeographicFrame,
    carrier: &Carrier,
    grid: &Lattice,
    site: Point,
    work: &mut impl Work,
) -> Result<Visit> {
    let visit = carrier.visit(grid, site, work)?;
    if !frame.is_literal_seam(site.x) || matches!(visit, Visit::Witness(_) | Visit::Exact(_)) {
        return Ok(visit);
    }
    let other = carrier.visit(grid, site.with_xy_raw(-site.x, site.y), work)?;
    Ok(match (visit, other) {
        (_, witness @ (Visit::Witness(_) | Visit::Exact(_))) => witness,
        (Visit::Excluded, Visit::Excluded) => Visit::Excluded,
        _ => Visit::Unresolved,
    })
}

#[derive(Clone, Copy)]
enum LinePin {
    Route([Point; 2]),
    /// Equal owned pins, with a proved visit outside their shared cell.
    Return(Point),
    Confined(Point),
}

impl LinePin {
    const fn ends(self) -> [Point; 2] {
        match self {
            Self::Route(ends) => ends,
            Self::Return(site) | Self::Confined(site) => [site; 2],
        }
    }
}

/// Certify each collapsed span independently. A fully confined member loses
/// all support; a confined span of a surviving member retains its authored
/// ends at the join, without inventing a point root or a new original edge.
fn line_pins(
    sources: &mut SourceCatalog,
    grid: &Lattice,
    work: &mut impl Work,
) -> Result<Vec<LinePin>> {
    let frame = sources.spherical_frame();
    work.charge_product_into_error(sources.edge_count(), 1)?;
    let held = !super::grid_cells::native_window_axes(frame);
    let mut pins = Vec::with_capacity(sources.edge_count());
    let mut retired = Vec::new();
    for (index, path) in sources.paths.iter().enumerate() {
        work.charge_into_error(1)?;
        if path.edges.is_empty() {
            continue;
        }
        let line = matches!(path.kind, SourcePathKind::Line { .. });
        let start = pins.len();
        let mut before = grid.snap(path.coordinates.point_at(0), work)?;
        let mut all_confined = true;
        for edge in path.edges.clone() {
            let [a, b] = path.edge_points(edge);
            let after = grid.snap(b, work)?;
            let confined = if held {
                if !grid.certifies_open_native_link([a, b], [before, after], work)? {
                    return Err(incomplete("unqualified held-angle source or image link"));
                }
                if crate::geometry::same_point(before, after) {
                    let Some(carrier) = Carrier::in_frame(frame, [a, b], work)? else {
                        return Err(incomplete("unqualified held-angle equal-image carrier"));
                    };
                    // Both original endpoints already own this literal. On
                    // a fixed meridian the native latitude is monotone; in
                    // the general case only a complete closed sweep can
                    // distinguish one component from departure and return.
                    if carrier.fixed_meridian().is_some() {
                        true
                    } else if matches!(
                        carrier.exact_visit(grid, before, [0.5; 2], work)?,
                        Visit::Excluded
                    ) {
                        // One exact outside witness between the two owned
                        // endpoints is already a departure and return.
                        false
                    } else {
                        match carrier.exact_components(
                            grid,
                            before,
                            [0., 1.].map(VisitLimit::Probe),
                            false,
                            work,
                        )? {
                            Some(visits) if visits.len() == 1 => true,
                            Some(visits) if visits.len() > 1 => false,
                            _ => {
                                return Err(incomplete(
                                    "unqualified held-angle equal-image interval",
                                ));
                            },
                        }
                    }
                } else {
                    false
                }
            } else if line
                && crate::geometry::same_point(before, after)
                && grid.admits_closed_nonpolar_pin(before)
                && ![a.x, b.x, before.x]
                    .into_iter()
                    .any(|x| frame.is_literal_seam(x))
                && let Some(carrier) = Carrier::in_frame(frame, [a, b], work)?
            {
                carrier.confined_to_site(grid, before, work)?
            } else {
                false
            };
            all_confined &= confined;
            pins.push(if confined {
                LinePin::Confined(before)
            } else if held && crate::geometry::same_point(before, after) {
                LinePin::Return(before)
            } else {
                LinePin::Route([before, after])
            });
            before = after;
        }
        if all_confined {
            work.charge_into_error(1)?;
            retired.push(index);
            pins.truncate(start);
        }
    }
    sources.retire_line_paths(&retired, work)?;
    debug_assert_eq!(pins.len(), sources.edge_count());
    Ok(pins)
}

fn reconstruct<M: ChartMetric, W: Work>(
    mut sources: SourceCatalog,
    grid: &Lattice,
    latitudes: &[Option<f64>],
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut W,
) -> Result<Reconstruction> {
    let frame = sources.spherical_frame();
    let held = !super::grid_cells::native_window_axes(frame);
    if held && !sources.polygons.is_empty() && sources.edge_count() != 0 {
        return Ok(Reconstruction::Unresolved);
    }
    let half = frame.longitude().half_period();
    let pole = frame.pole();
    work.charge_product_into_error(sources.points.len(), 1)?;
    let mut mark_images = Vec::with_capacity(sources.points.len());
    for (point, &latitude) in sources.points.iter().zip(latitudes) {
        if held {
            // A boundaryless record needs no route lift. Its principal
            // spelling can name the same site, but rounded modulo alone is
            // neither a proof of identity nor of writeability on this grid.
            if sources.edge_count() == 0
                && point.point.x.abs() > half
                && let Some(period) = frame.longitude().unit().recognized_period()
                && let Ok(alias) = frame.canonical_computed_point(point.point)
            {
                let turns = ExactRational::from_f64(point.point.x)
                    .try_subtract_with_work(&ExactRational::from_f64(alias.x), work)?
                    .try_quotient_with_work(&ExactRational::from_f64(period), work)?;
                if turns.is_integer()
                    && super::grid_cells::open_native_sites(frame, &[alias], work)?
                {
                    let site = grid.snap_point_longitude(alias, latitude, work)?;
                    if same_topological_coordinate(site.x, alias.x)
                        && super::grid_cells::open_native_sites(frame, &[site], work)?
                    {
                        mark_images.push(site);
                        continue;
                    }
                }
            }
            let site = grid.snap_point_longitude(point.point, latitude, work)?;
            if sources.edge_count() == 0 {
                // The declared native pole has ordinary exact point identity
                // even when the angular scale has no conventional period.
                if frame.is_pole_latitude(point.point.y)
                    && same_topological_coordinate(site.y, point.point.y)
                {
                    let Some(pin) = grid.pole_literal_at_grid_latitude(site.y, work)? else {
                        return Ok(Reconstruction::Unresolved);
                    };
                    if !super::grid_cells::open_native_sites(
                        frame,
                        &[pin.with_xy_raw(pin.x, 0.)],
                        work,
                    )? {
                        return Ok(Reconstruction::Unresolved);
                    }
                    mark_images.push(pin);
                    continue;
                }
                // Only a conventional longitude scale gives these two
                // authored signed literals the same exact direction.
                if frame.longitude().unit().recognized_period().is_some()
                    && frame.is_literal_seam(point.point.x)
                    && same_topological_coordinate(site.x, point.point.x)
                    && super::grid_cells::open_native_sites(
                        frame,
                        &[
                            point.point.with_xy_raw(0., point.point.y),
                            site.with_xy_raw(0., site.y),
                        ],
                        work,
                    )?
                {
                    mark_images.push(canonical_seam_site(frame, grid, site, work)?.unwrap_or(site));
                    continue;
                }
            }
            if !super::grid_cells::open_native_sites(frame, &[point.point], work)?
                || !super::grid_cells::open_native_sites(frame, &[site], work)?
            {
                return Ok(Reconstruction::Unresolved);
            }
            mark_images.push(site);
            continue;
        }
        if !(grid.admits_ringless_pin(point.point)
            || grid.admits_closed_nonpolar_pin(point.point)
            || frame.is_pole_latitude(point.point.y) && point.point.x.abs() <= half)
        {
            return Ok(Reconstruction::Unresolved);
        }
        let latitude = latitude.expect("spherical point roots are independently authored");
        if frame.is_pole_latitude(point.point.y)
            && same_topological_coordinate(latitude, point.point.y)
        {
            let Some(site) = grid.pole_literal_at_grid_latitude(latitude, work)? else {
                return Ok(Reconstruction::Unresolved);
            };
            mark_images.push(site);
            continue;
        }
        // Ingress tolerates the exterior pole ULP. The native route's
        // closed lattice does not certify that literal or a substitute.
        if latitude.abs() > pole || frame.is_pole_latitude(point.point.y) {
            return Ok(Reconstruction::Unresolved);
        }
        let mut site = grid.snap_point_longitude(point.point, Some(latitude), work)?;
        if !(grid.admits_ringless_pin(site)
            || grid.admits_closed_nonpolar_pin(site)
                && same_topological_coordinate(site.x, point.point.x)
                && frame.is_literal_seam(point.point.x))
        {
            return Ok(Reconstruction::Unresolved);
        }
        if frame.is_literal_seam(site.x)
            && point.point.x.abs() <= half
            && site.y.abs() < pole
            && point.point.y.abs() < pole
        {
            // Quotient the two exact seam spellings only when the native
            // canonical coordinate itself is a literal on this same grid.
            if let Some(canonical) = canonical_seam_site(frame, grid, site, work)? {
                site = canonical;
            } else if !same_topological_coordinate(site.x, point.point.x)
                || sources.edge_count() != 1
                || !sources
                    .edges()
                    .next()
                    .is_some_and(|[a, b]| (a.x - b.x).abs() > half)
            {
                return Ok(Reconstruction::Unresolved);
            }
        } else if site.x.abs() >= half || frame.is_literal_seam(point.point.x) {
            // An authored seam alias that rounds off the seam needs a joint
            // lift decision. Independently wrapping its image can split it.
            return Ok(Reconstruction::Unresolved);
        }
        mark_images.push(site);
    }
    let pins = line_pins(&mut sources, grid, work)?;
    if pins.is_empty() {
        let events = OriginalEvents::build_routed(frame, Vec::new(), &mark_images, work)?;
        return publish(sources, events, axes, operation, context, work, None, 0);
    }
    let joint = |sources, work: &mut W| {
        reconstruct_joint(
            sources,
            grid,
            &pins,
            &mark_images,
            axes,
            operation,
            context,
            work,
        )
    };
    let [pin] = pins.as_slice() else {
        return joint(sources, work);
    };
    if held {
        return joint(sources, work);
    }
    // line_pins retires source paths and their pins together.
    let ends = sources
        .edges()
        .next()
        .expect("a retained route pin belongs to a surviving source edge");
    let [start, end] = pin.ends();
    let unmarked_opposition =
        mark_images.is_empty() && longitude_half_turn_order(frame, start.x, end.x, work)?.is_eq();
    if unmarked_opposition
        || Carrier::needs_polar_branch(frame, ends)
        || crate::geometry::same_point(start, end)
    {
        return joint(sources, work);
    }
    let [a, b] = ends;
    let carrier = Carrier::in_frame(frame, ends, work)?
        .ok_or_else(|| incomplete("unqualified source lift"))?;
    if start.y.abs() > pole || end.y.abs() > pole {
        return Ok(Reconstruction::Incompatible);
    }
    if start.y.abs() >= pole || end.y.abs() >= pole {
        return Err(incomplete("polar route pins"));
    }
    if [start, end]
        .into_iter()
        .any(|p| !grid.admits_closed_nonpolar_pin(p))
        || (frame.is_literal_seam(a.x) && !same_topological_coordinate(start.x, a.x))
        || (frame.is_literal_seam(b.x) && !same_topological_coordinate(end.x, b.x))
        || (frame != GeographicFrame::crs84()
            && [(a, start), (b, end)].into_iter().any(|(raw, site)| {
                frame.is_literal_seam(site.x) && !same_topological_coordinate(raw.x, site.x)
            }))
    {
        return Ok(Reconstruction::Unresolved);
    }
    let wrapped = carrier.wraps();
    let span = longitude_half_turn_order(frame, start.x, end.x, work)?;
    if frame != GeographicFrame::crs84() && !carrier.admits_link([start, end], work)? {
        return Ok(Reconstruction::Unresolved);
    }
    if wrapped {
        // Retain an interior wrap on the same branch. The seam cut is
        // proof-only and the two authored seam spellings must stay aliases.
        if !span.is_gt()
            || frame.is_literal_seam(start.x)
            || frame.is_literal_seam(end.x)
            || [a, b].into_iter().any(|p| frame.is_literal_seam(p.x))
        {
            return Ok(Reconstruction::Unresolved);
        }
        if !grid.has_signed_seam_slots(start.y, work)? {
            // A genuine stored contact can name its own writable spelling.
            // The computational cut, in contrast, supplies no station.
            let [site] = mark_images.as_slice() else {
                return Ok(Reconstruction::Unresolved);
            };
            let site = *site;
            if !frame.is_literal_seam(site.x)
                || !carrier.admits_link([start, site], work)?
                || !carrier.admits_link([site, end], work)?
            {
                return Ok(Reconstruction::Unresolved);
            }
            let Some(clock) =
                authored_seam_clock(frame, [a, b], &sources, &mark_images, site, work)?
            else {
                return Ok(Reconstruction::Unresolved);
            };
            if clock.is_zero() || clock.is_one() {
                return Ok(Reconstruction::Unresolved);
            }
            let Some(events) = bind_line_word(
                frame,
                [start, end],
                &[(site, 0.5)],
                &[(site, clock)],
                None,
                &mark_images,
                work,
            )?
            else {
                return Ok(Reconstruction::Unresolved);
            };
            if !matches!(
                marked_word_contact(&events, &mark_images, work)?,
                MarkedWord::Clean
            ) {
                return Ok(Reconstruction::Unresolved);
            }
            return publish(sources, events, axes, operation, context, work, None, 0);
        }
    }
    let mut seam = frame.is_literal_seam(start.x) || frame.is_literal_seam(end.x);
    // Route obligations belong to distinct literal sites. Publication keeps
    // every point record in input order, including multiple roots at one site.
    work.charge_product_into_error(sources.points.len(), 1)?;
    let mut marks = Vec::<Mark>::with_capacity(sources.points.len());
    let mut authored_clocks = Vec::new();
    'sites: for &site in &mark_images {
        seam |= frame.is_literal_seam(site.x);
        for mark in &marks {
            work.charge_into_error(1)?;
            if crate::geometry::same_point(mark.site, site) {
                continue 'sites;
            }
        }
        let witness = match visit_site(frame, &carrier, grid, site, work)? {
            Visit::Witness(t) => Some(t),
            Visit::Exact(_) => {
                return reconstruct_joint(
                    sources,
                    grid,
                    &pins,
                    &mark_images,
                    axes,
                    operation,
                    context,
                    work,
                );
            },
            Visit::Excluded => None,
            Visit::Unresolved => return Err(incomplete("unresolved marked cell")),
        };
        if frame != GeographicFrame::crs84() && frame.is_literal_seam(site.x) && witness.is_some() {
            let Some(clock) =
                authored_seam_clock(frame, [a, b], &sources, &mark_images, site, work)?
            else {
                return Ok(Reconstruction::Unresolved);
            };
            if witness.is_some_and(|t| t == 0.0) && !clock.is_zero()
                || witness.is_some_and(|t| same_topological_coordinate(t, 1.0))
                    && clock != ExactRational::one()
            {
                return Ok(Reconstruction::Unresolved);
            }
            if wrapped {
                authored_clocks.push((site, clock));
            }
        }
        marks.push(Mark { site, witness });
    }
    // Use the certified original cap visit, not merely opposing drawn pins,
    // to admit an induced polar station. Excluded marks and competing marks
    // still belong to the ordinary marked routing/obstruction search.
    if let [
        Mark {
            site,
            witness: Some(t),
        },
    ] = marks.as_slice()
        && grid.frame_pole(*site)
        && !carrier.wraps()
        && let Some(events) = bind_induced_pole(frame, grid, [a, b], [start, end], *site, *t, work)?
    {
        return publish(sources, events, axes, operation, context, work, None, 0);
    }
    let mut required_sites = Vec::new();
    for mark in &marks {
        work.charge_into_error(1)?;
        if let Some(clock) = mark.witness.filter(|t| *t > 0.0 && *t < 1.0) {
            required_sites.push((mark.site, clock));
        }
    }
    // Touching the seam at a pin does not yet own a multi-knot lift. For an
    // interior wrap we know the complete directed order on both windows.
    let snapped_opposition = span.is_eq();
    if seam && !wrapped && !required_sites.is_empty() {
        return Ok(Reconstruction::Unresolved);
    }
    let pinned = PinnedLine {
        grid,
        carrier: &carrier,
        ends: [start, end],
        point_sites: &mark_images,
    };
    if required_sites.len() > 1 || ((wrapped || snapped_opposition) && !required_sites.is_empty()) {
        return finish_marked_chain(
            sources,
            pinned,
            required_sites,
            &authored_clocks,
            axes,
            operation,
            context,
            work,
        );
    }
    let required = required_sites.first().copied();
    if required.is_some_and(|(site, _)| {
        !grid.admits_crossing_span([start, site]) || !grid.admits_crossing_span([site, end])
    }) {
        return Ok(Reconstruction::Unresolved);
    }
    // One initial chord plus the three slots in the finite trial cursor.
    let mut conflicts = 0_usize;
    // Stable conflict selection across operand and point ordering.
    let predicates = Predicates::new()?;
    let review = |station: Option<(Point, f64)>, work: &mut W| -> Result<Option<&Mark>> {
        work.charge_into_error(1)?;
        let mut conflict = None;
        for mark in &marks {
            work.charge_into_error(1)?;
            let point = predicates.original_with_work(frame, mark.site, work)?;
            let check = |a, b, work: &mut _| -> Result<bool> {
                if !seam && !wrapped && !grid.admits_crossing_span([a, b]) {
                    return Err(incomplete("trial link leaves the native lift"));
                }
                Work::charge_into_error(work, 1)?;
                let [a, b] = [
                    predicates.original_with_work(frame, a, work)?,
                    predicates.original_with_work(frame, b, work)?,
                ];
                let [a, b] = [&a, &b].map(Direction::Original);
                if predicates.plane_is_zero_with_work(a, b, work)?
                    && !predicates.same_direction_with_work(a, b, work)?
                {
                    return Err(incomplete("undefined trial link"));
                }
                predicates.on_minor_arc_with_work(a, b, Direction::Original(&point), work)
            };
            let incident = match station {
                None => check(start, end, work)?,
                Some((site, _)) => check(start, site, work)? || check(site, end, work)?,
            };
            if incident != mark.witness.is_some()
                && conflict.is_none_or(|before: &Mark| {
                    (mark.site.x, mark.site.y) < (before.site.x, before.site.y)
                })
            {
                conflict = Some(mark);
            }
        }
        Ok(conflict)
    };
    if let Some(conflict) = review(required, work)? {
        conflicts = conflicts.wrapping_add(1);
        if required.is_some() {
            // A failed chord does not ask us to replace its mandatory
            // station. Preserve that station, and refine only the open
            // original interval of the offending child as for longer words.
            return finish_marked_chain(
                sources,
                pinned,
                required_sites,
                &authored_clocks,
                axes,
                operation,
                context,
                work,
            );
        }
        if conflict.witness.is_none() && carrier.has_only_pinned_sites(grid, start, end, work)? {
            return Ok(Reconstruction::Incompatible);
        }
        if seam || wrapped {
            return Ok(Reconstruction::Unresolved);
        }
        let extent = edge_extent(frame, carrier.source_endpoints(), work)?;
        let mut pending = trial_frontier(grid, &carrier, conflict.site, work)?;
        let accepted = pending.resolve(
            work,
            |cursor, work| trial_visit(cursor, grid, &carrier, [start, end], [0., 1.], work),
            |_| (),
            |((), knot), _, work| {
                if !carrier.admits_link([start, knot.0], work)?
                    || !carrier.admits_link([knot.0, end], work)?
                {
                    return Ok(Review::Decline);
                }
                match review(Some(knot), work) {
                    Ok(None) => {},
                    Ok(Some(_)) => {
                        conflicts = conflicts.wrapping_add(1);
                        return Ok(Review::Decline);
                    },
                    // No defined minor arc for this trial is not a proof
                    // that a different original-backed knot cannot work.
                    Err(error)
                        if matches!(error.kind(), ErrorKind::IntegrationIncomplete { .. }) =>
                    {
                        return Ok(Review::Decline);
                    },
                    Err(error) => return Err(error),
                }
                let Some(events) = bind_line_word(
                    frame,
                    [start, end],
                    &[knot],
                    &[],
                    Some(extent),
                    &mark_images,
                    work,
                )?
                else {
                    return Ok(Review::Decline);
                };
                if matches!(
                    marked_word_contact(&events, &mark_images, work)?,
                    MarkedWord::Clean
                ) {
                    Ok(Review::Accept((events, knot.1)))
                } else {
                    Ok(Review::Decline)
                }
            },
        )?;
        return match accepted {
            Some((events, witness)) => publish(
                sources,
                events,
                axes,
                operation,
                context,
                work,
                Some(witness),
                conflicts,
            ),
            None => Ok(Reconstruction::Unresolved),
        };
    }
    // Review the compact obstruction first, but do not publish an ordinary
    // source as a polar fold just because its pins rounded to opposition.
    if snapped_opposition || (seam && !wrapped && !carrier.admits_link([start, end], work)?) {
        return Ok(Reconstruction::Unresolved);
    }
    let mut ends = [start, end];
    for end in &mut ends {
        if frame.is_literal_seam(end.x) {
            let Some(canonical) = canonical_seam_site(frame, grid, *end, work)? else {
                return Ok(Reconstruction::Unresolved);
            };
            *end = canonical;
        }
    }
    finish_selection(
        sources,
        PinnedLine { ends, ..pinned },
        required.as_slice(),
        conflicts,
        axes,
        operation,
        context,
        work,
    )
}

/// Certify a simple ordered drawing before native marked-contact review.
/// Strict longitude steps have disjoint interiors; a repeated ordinary
/// column can only progress monotonically on its meridian. Wrapped words
/// still require strict progress on the signed longitude lift.
fn ordered_marked_chain(
    frame: GeographicFrame,
    start: Point,
    end: Point,
    stations: &[(Point, f64)],
    wrapped: bool,
    work: &mut impl Work,
) -> Result<bool> {
    let mut before = 0.;
    let mut ordered = true;
    let sites = stations.iter().map(|&(site, t)| {
        ordered &= before < t && t < 1.;
        before = t;
        site
    });
    Ok(ordered_marked_geometry(frame, [start, end], sites, wrapped, work)? && ordered)
}

fn ordered_marked_geometry(
    frame: GeographicFrame,
    [start, end]: [Point; 2],
    sites: impl Iterator<Item = Point>,
    wrapped: bool,
    work: &mut impl Work,
) -> Result<bool> {
    let half = frame.longitude().half_period();
    if start.x.abs() >= half
        || end.x.abs() >= half
        || wrapped && !longitude_half_turn_order(frame, start.x, end.x, work)?.is_gt()
    {
        return Ok(false);
    }
    // The unsplit endpoint chord is not drawn. On the ordinary sheet,
    // monotone longitude and short adjacent links are sufficient even when
    // the total longitude span of the marked word exceeds a half turn.
    let meridian = same_topological_coordinate(start.x, end.x);
    // Compare lifted longitude by sheet first; adding 360 to a binary64
    // longitude would risk losing exactly the separation we need to prove.
    let coordinate = |p: Point| (wrapped && p.x < 0.0, if meridian { p.y } else { p.x });
    let direction = coordinate(start).partial_cmp(&coordinate(end));
    let mut before = start;
    let mut within_column = None;
    for after in sites.chain(std::iter::once(end)) {
        work.charge_into_error(1)?;
        if !matches!(
            direction,
            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Greater)
        ) || (!wrapped && !longitude_half_turn_order(frame, before.x, after.x, work)?.is_lt())
            || (meridian && !same_topological_coordinate(after.x, start.x))
            || after.y.abs() >= frame.pole()
        {
            return Ok(false);
        }
        let advance = coordinate(before).partial_cmp(&coordinate(after));
        if advance == direction {
            within_column = None;
        } else if !wrapped && !meridian && advance.is_some_and(std::cmp::Ordering::is_eq) {
            let latitude = before.y.total_cmp(&after.y);
            if same_topological_coordinate(before.y, after.y)
                || within_column.is_some_and(|prior| prior != latitude)
            {
                return Ok(false);
            }
            within_column = Some(latitude);
        } else {
            return Ok(false);
        }
        before = after;
    }
    Ok(true)
}

/// One original line carrier and the proposed pins on its selected grid.
struct PinnedLine<'a> {
    /// Grid that issued the candidate pins and mark images.
    grid: &'a Lattice,
    /// Original directed carrier that owns membership and clocks.
    carrier: &'a Carrier,
    /// Candidate endpoint spelling in source order.
    ends: [Point; 2],
    /// Candidate point images in original point-record order.
    point_sites: &'a [Point],
}

/// Preserve the admitted marked word and repair its offending link. The
/// small nomination is tried before the exact ordinary-lift domain.
fn finish_marked_chain<M: ChartMetric>(
    sources: SourceCatalog,
    PinnedLine {
        grid,
        carrier,
        ends,
        point_sites,
    }: PinnedLine<'_>,
    mut required: Vec<(Point, f64)>,
    authored_clocks: &[(Point, ExactRational)],
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut impl Work,
) -> Result<Reconstruction> {
    let unknown = Ok(Reconstruction::Unresolved);
    let frame = sources.spherical_frame();
    // The source witnesses order the required word, regardless of how many
    // marks brought it here. Check the complete drawing's contacts after
    // proving geometry; a shared column can carry a mandatory point.
    if required.len() > 1 {
        try_sort_by_with_work(&mut required, work, |a, b, _| Ok(a.1.total_cmp(&b.1)))?;
    }
    let mut alternative = false;
    if authored_clocks.is_empty() && !carrier.wraps() && carrier.exact_short_lift() {
        for &[(left, _), (right, _)] in required.array_windows() {
            work.charge_into_error(1)?;
            if same_topological_coordinate(left.x, right.x) {
                alternative = true;
                break;
            }
        }
    }
    let mut canonical = None;
    let mut anchors = Vec::new();
    let mut cheap = true;
    if alternative {
        let [a, b] = carrier.source_endpoints();
        if (b.x - a.x) * frame.longitude_orientation_sign() < 0. {
            canonical = Carrier::in_frame(frame, [b, a], work)?;
            if canonical.is_none() {
                return unknown;
            }
        }
        let physical = canonical.as_ref().unwrap_or(carrier);
        let fixed = marked_original_anchors(
            &sources,
            grid,
            physical,
            canonical.is_some(),
            &required,
            point_sites,
            work,
        )?;
        alternative = fixed.is_some();
        anchors = fixed.unwrap_or_default();
        // If a real original event participates, bind its fixed ray rather
        // than a probe merely in its cell. The shared assignment still tries
        // inexpensive induced witnesses before enumerating exact components.
        cheap = anchors.is_empty();
        if alternative
            && cheap
            && let Some(reverse) = &canonical
        {
            for (site, t) in &mut required {
                match visit_site(frame, reverse, grid, *site, work)? {
                    Visit::Witness(p) if 0. < p && p < 1. => *t = 1. - p,
                    Visit::Witness(_) | Visit::Exact(_) | Visit::Excluded | Visit::Unresolved => {
                        cheap = false;
                        break;
                    },
                }
            }
            if cheap {
                try_sort_by_with_work(&mut required, work, |a, b, _| Ok(a.1.total_cmp(&b.1)))?;
            }
        }
    }
    let exact = |required: &[(Point, f64)], work: &mut _| {
        if !alternative {
            return Ok(None);
        }
        let extent = edge_extent(frame, carrier.source_endpoints(), work)?;
        if let Some(events) = assign_marked_columns(
            frame,
            grid,
            canonical.as_ref().unwrap_or(carrier),
            ends,
            canonical.is_some(),
            required,
            point_sites,
            &anchors,
            Some(extent),
            work,
        )? {
            return Ok(Some(events));
        }
        assign_marked_columns(
            frame,
            grid,
            canonical.as_ref().unwrap_or(carrier),
            ends,
            canonical.is_some(),
            required,
            point_sites,
            &anchors,
            None,
            work,
        )
    };
    let publish_exact = |sources, required: &[(Point, f64)], repairs, work: &mut _| {
        let Some(events) = exact(required, work)? else {
            return Ok(Reconstruction::Unresolved);
        };
        publish(
            sources, events, axes, operation, context, work, None, repairs,
        )
    };
    if !cheap || !ordered_marked_chain(frame, ends[0], ends[1], &required, carrier.wraps(), work)? {
        return publish_exact(sources, &required, 0, work);
    }
    let extent = edge_extent(frame, carrier.source_endpoints(), work)?;
    let Some(events) = bind_line_word(
        sources.spherical_frame(),
        ends,
        &required,
        authored_clocks,
        Some(extent),
        point_sites,
        work,
    )?
    else {
        return unknown;
    };
    let (link, conflict) = match marked_word_contact(&events, point_sites, work)? {
        MarkedWord::Clean => {
            return publish(sources, events, axes, operation, context, work, None, 0);
        },
        MarkedWord::Point { link, site } => (link, site),
        MarkedWord::Unresolved => return publish_exact(sources, &required, 0, work),
    };
    if carrier.wraps() {
        return unknown; // Trial neighbors do not yet own a periodic repair.
    }
    // One required-word link separates these endpoint sequences.
    let (before, after) = required.split_at(link);
    let lo = before.last().map_or(0.0, |site| site.1);
    let hi = after.first().map_or(1.0, |site| site.1);
    // Each sibling splits the same offending link in the unmodified
    // required word. A successful review transfers its native event graph.
    work.charge_into_error(1)?;
    required.reserve(1);
    let mut pending = trial_frontier(grid, carrier, conflict, work)?;
    let accepted = pending.resolve(
        work,
        |cursor, work| trial_visit(cursor, grid, carrier, ends, [lo, hi], work),
        |_| (),
        |((), (site, clock)), _, work| {
            if !(lo < clock && clock < hi) {
                return Ok(Review::Decline);
            }
            required.insert(link, (site, clock));
            if ordered_marked_chain(
                sources.spherical_frame(),
                ends[0],
                ends[1],
                &required,
                false,
                work,
            )? && let Some(events) = bind_line_word(
                sources.spherical_frame(),
                ends,
                &required,
                &[],
                Some(extent),
                point_sites,
                work,
            )? && matches!(
                marked_word_contact(&events, point_sites, work)?,
                MarkedWord::Clean
            ) {
                return Ok(Review::Accept(events));
            }
            required.remove(link);
            Ok(Review::Decline)
        },
    )?;
    if let Some(events) = accepted {
        return publish(sources, events, axes, operation, context, work, None, 1);
    }
    let base = events
        .routed_view()
        .expect("bound original marked word")
        .links();
    let events = complete_marked_interval(
        sources.spherical_frame(),
        grid,
        carrier,
        base,
        link,
        [lo, hi].map(VisitLimit::Probe),
        conflict,
        point_sites,
        work,
    )?;
    if let Some(events) = events {
        return publish(sources, events, axes, operation, context, work, None, 1);
    }
    publish_exact(sources, &required, 1, work)
}

/// Pick one generated edge sample among genuine coalesced original contacts.
/// Neither input order nor the edge's direction breaks an angular distance tie.
fn closest_original_contact(
    original: &OriginalEvents,
    frame: GeographicFrame,
    site: Point,
    contacts: impl IntoIterator<Item = u32>,
    work: &mut impl Work,
) -> Result<u32> {
    let mut contacts = contacts.into_iter();
    let mut winner = contacts.next().expect("nonempty original contacts");
    let mut contacts = contacts.peekable();
    if contacts.peek().is_some() {
        let p = original.predicates();
        let literal = p.original_with_work(frame, site, work)?;
        for candidate in contacts {
            let [a, b] = [original.direction(candidate), original.direction(winner)];
            let order =
                p.compare_central_angles_with_work(Direction::Original(&literal), a, b, work)?;
            if order.is_lt() || order.is_eq() && p.compare_directions_with_work(a, b, work)?.is_lt()
            {
                winner = candidate;
            }
        }
    }
    Ok(winner)
}

/// A physical visit with separate original positions on its incident links.
/// Singles have equal bounds; a run spans only a certified connected fibre.
#[derive(Clone)]
struct MarkedVisit {
    bounds: [ExactStation; 2],
    // A field request is separate from the clock on either exposed link.
    donor: Option<(u32, f64)>,
}

impl MarkedVisit {
    fn single(station: ExactStation) -> Self {
        Self {
            bounds: [station.clone(), station],
            donor: None,
        }
    }
}

/// Read immutable visits from the original event word. A physical visit can
/// absorb contiguous events only while the entire interval stays in its cell.
/// Their authored Point records remain distinct; the links retain the outer
/// clocks. Only a whole one-edge source enters this assignment.
fn marked_original_anchors<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    canonical: &Carrier,
    reversed: bool,
    required: &[(Point, f64)],
    point_sites: &[Point],
    work: &mut W,
) -> Result<Option<Vec<(Point, MarkedVisit)>>> {
    use super::graph::SourceSection;
    let frame = sources.spherical_frame();
    let original = OriginalEvents::build_with_work(sources, work)?;
    let Some(word) = original.words().first() else {
        return Ok(None);
    };
    if !matches!(word.source(), SourceFragment::Edge {
        source: 0,
        section: SourceSection::Whole
    }) {
        return Ok(None);
    }
    let [_, interior @ .., _] = word.visits() else {
        return Ok(None);
    };
    let mut anchors = Vec::<(Point, MarkedVisit)>::new();
    let mut seen = BTreeSet::new();
    let mut last_event = None;
    for &event in iter_in_direction(interior.iter(), !reversed) {
        let mut mapped = None;
        let mut authored = None;
        for origin in original.event_at_id(event).origins() {
            work.charge_into_error(1)?;
            let EventOrigin::Point { source } = *origin else {
                return Ok(None);
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "genuine point events retain their original point-site ordinals"
            )]
            let site = point_sites[source];
            if mapped.is_some_and(|old| !crate::geometry::same_point(old, site)) {
                return Ok(None);
            }
            mapped = Some(site);
            authored = Some(sources.admitted_point_record(source).point);
        }
        let Some(site) = mapped else {
            return Ok(None);
        };
        work.charge_product_into_error(required.len(), 1)?;
        if !required
            .iter()
            .any(|&(mark, _)| crate::geometry::same_point(mark, site))
        {
            return Ok(None);
        }
        let point = authored.expect("authored contact");
        let station = canonical.original_station(original.direction(event), work)?;
        if let Some((previous, visit)) = anchors.last_mut()
            && crate::geometry::same_point(*previous, site)
        {
            let [entry, exit] = &mut visit.bounds;
            let (prior, prior_point) = last_event.expect("previous event");
            if !confined_authored_interval(
                frame,
                grid,
                canonical,
                site,
                [prior_point, point],
                [VisitLimit::Wall(exit), VisitLimit::Wall(&station)],
                work,
            )? {
                return Ok(None);
            }
            let (winner, fraction) = visit.donor.unwrap_or((prior, entry.fraction));
            let winner_is_new =
                closest_original_contact(&original, frame, site, [winner, event], work)? == event;
            visit.donor = Some(if winner_is_new {
                (event, station.fraction)
            } else {
                (winner, fraction)
            });
            *exit = station;
            last_event = Some((event, point));
            continue;
        }
        charge_lookup(seen.len(), work)?;
        if !seen.insert(crate::geometry::PointKey::new(site)) {
            return Ok(None);
        }
        anchors.push((site, MarkedVisit::single(station)));
        last_event = Some((event, point));
    }
    Ok(Some(anchors))
}

/// Prove confinement between owned original point contacts. Cheap subarc
/// bounds also cover axial carriers outside the ordinary exact wall factory.
fn confined_authored_interval(
    frame: GeographicFrame,
    grid: &Lattice,
    carrier: &Carrier,
    site: Point,
    points: [Point; 2],
    bounds: [VisitLimit<'_>; 2],
    work: &mut impl Work,
) -> Result<bool> {
    if let Some(subarc) = Carrier::in_frame(frame, points, work)?
        && subarc.confined_to_site(grid, site, work)?
    {
        return Ok(true);
    }
    confined_original_interval(grid, carrier, site, bounds, work)
}

/// Prove whole-cell ownership between already certified closed event images.
/// Fixed meridians are monotone in latitude. Otherwise both owned vertices
/// must lie in a single connected component of the complete closed sweep.
fn confined_original_interval(
    grid: &Lattice,
    carrier: &Carrier,
    site: Point,
    bounds: [VisitLimit<'_>; 2],
    work: &mut impl Work,
) -> Result<bool> {
    if carrier.fixed_meridian().is_some() {
        return carrier.confined_to_meridian(grid, site.x, work);
    }
    if carrier.monotone_interval_owned(grid, site, bounds, work)? {
        return Ok(true);
    }
    Ok(carrier
        .exact_components(grid, site, bounds, false, work)?
        .is_some_and(|components| components.len() == 1))
}

/// Settle alternative visits for independently required marks on an ordinary
/// source sheet. Distinct column fibres cannot interleave. Within each column
/// a simple required-only word has just two possible latitude orders; for
/// either order the first compatible component leaves the largest suffix.
/// Different column orders can change their joining links, so the whole
/// product is reviewed natively, not each column in isolation.
fn assign_marked_columns<W: Work>(
    frame: GeographicFrame,
    grid: &Lattice,
    canonical: &Carrier,
    ends: [Point; 2],
    reversed: bool,
    required: &[(Point, f64)],
    point_sites: &[Point],
    anchors: &[(Point, MarkedVisit)],
    probe_extent: Option<DirectedExtent>,
    work: &mut W,
) -> Result<Option<OriginalEvents>> {
    let sign = frame.longitude_orientation_sign();
    work.charge_product_into_error(required.len(), 1)?;
    let mut marks = required.iter().map(|&(p, _)| p).collect::<Vec<_>>();
    try_sort_by_with_work(&mut marks, work, |a, b, _| {
        Ok((sign * a.x)
            .total_cmp(&(sign * b.x))
            .then(a.y.total_cmp(&b.y)))
    })?;
    let mut columns = Vec::new();
    for column in marks.chunk_by(|a, b| same_topological_coordinate(a.x, b.x)) {
        work.charge_product_into_error(column.len(), 1)?;
        let mut visits = Vec::with_capacity(column.len());
        for &site in column {
            work.charge_product_into_error(anchors.len(), 1)?;
            if let Some((_, station)) = anchors
                .iter()
                .find(|(p, _)| crate::geometry::same_point(*p, site))
            {
                visits.push((site, vec![station.clone()]));
                continue;
            }
            // Distinct column fibres cannot interleave. Fixed events in a
            // shared column remain singleton choices in the ordered run;
            // comparing their exact rays there partitions the shared fibre.
            let mut bounds = [VisitLimit::Probe(0.), VisitLimit::Probe(1.)];
            let mut barriers = [None, None];
            work.charge_product_into_error(anchors.len(), 1)?;
            for (
                p,
                MarkedVisit {
                    bounds: [entry, exit],
                    ..
                },
            ) in anchors
            {
                let order = (sign * p.x).partial_cmp(&(sign * site.x));
                if order.is_some_and(std::cmp::Ordering::is_lt) {
                    barriers[0] = Some(exit);
                }
                if order.is_some_and(std::cmp::Ordering::is_gt) {
                    barriers[1] = Some(entry);
                    break;
                }
            }
            for (limit, anchor) in bounds.iter_mut().zip(barriers) {
                if let Some(anchor) = anchor {
                    *limit = VisitLimit::Wall(anchor);
                }
            }
            let stations = if let Some(extent) = probe_extent {
                let mut probes = canonical.nominate_visit_probes(grid, site, work)?;
                if probes.iter().all(Option::is_none)
                    && let Visit::Witness(t) = visit_site(frame, canonical, grid, site, work)?
                {
                    probes[0] = Some(t);
                }
                let mut stations = Vec::new();
                for t in probes.into_iter().flatten() {
                    work.charge_into_error(1)?;
                    if let Some(fraction) = angular_fraction(extent, t) {
                        let station = canonical.exact_probe(t, fraction, work)?;
                        if let Some(lo) = barriers[0]
                            && !canonical.wall_to_wall(lo, &station, work)?.is_lt()
                        {
                            continue;
                        }
                        if let Some(hi) = barriers[1]
                            && !canonical.wall_to_wall(&station, hi, work)?.is_lt()
                        {
                            continue;
                        }
                        stations.push(station);
                    }
                }
                stations
            } else {
                let Some(stations) = canonical.exact_components(grid, site, bounds, false, work)?
                else {
                    return Ok(None);
                };
                stations
            };
            visits.push((
                site,
                stations.into_iter().map(MarkedVisit::single).collect(),
            ));
        }
        let mut options = Vec::new();
        for falling in [false, true]
            .into_iter()
            .take(if column.len() == 1 { 1 } else { 2 })
        {
            let mut word = Vec::<(Point, MarkedVisit)>::new();
            for (site, candidates) in iter_in_direction(visits.iter(), !falling) {
                work.charge_into_error(1)?;
                let before = word.len();
                for candidate @ MarkedVisit {
                    bounds: [entry, _], ..
                } in candidates
                {
                    work.charge_into_error(1)?;
                    if let Some((
                        _,
                        MarkedVisit {
                            bounds: [_, exit], ..
                        },
                    )) = word.last()
                        && !canonical.wall_to_wall(exit, entry, work)?.is_lt()
                    {
                        continue;
                    }
                    word.push((*site, candidate.clone()));
                    break;
                }
                if word.len() == before {
                    break;
                }
            }
            if word.len() == column.len() {
                work.charge_into_error(1)?;
                options.push(word);
            }
        }
        if options.is_empty() {
            return Ok(None);
        }
        work.charge_into_error(1)?;
        columns.push(options);
    }
    work.charge_product_into_error(columns.len(), 1)?;
    let mut choice = vec![0_usize; columns.len()];
    loop {
        work.charge_product_into_error(marks.len(), 1)?;
        let mut word = columns
            .iter()
            .zip(&choice)
            .flat_map(|(words, &i)| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each nonempty column's choice cursor resets at the end of that column"
                )]
                let word = &words[i];
                word.iter().map(|(p, visit)| {
                    let [a, b] = visit.bounds.each_ref().map(|s| s.fraction);
                    (
                        *p,
                        if reversed { [b, a] } else { [a, b] },
                        visit.donor.map(|(_, fraction)| fraction),
                    )
                })
            })
            .collect::<Vec<_>>();
        if reversed {
            word.reverse();
        }
        if ordered_marked_geometry(frame, ends, word.iter().map(|&(p, ..)| p), false, work)?
            && let Some(events) = bind_clocked_line_visits(
                frame,
                ends,
                word.iter().copied(),
                point_sites,
                |_, t, w| {
                    let clock = ExactRational::from_f64(t);
                    if reversed {
                        ExactRational::one()
                            .try_subtract_with_work(&clock, w)
                            .map(Some)
                    } else {
                        Ok(Some(clock))
                    }
                },
                work,
            )?
            && matches!(
                marked_word_contact(&events, point_sites, work)?,
                MarkedWord::Clean
            )
        {
            return Ok(Some(events));
        }
        let mut advanced = false;
        for (pick, words) in choice.iter_mut().zip(&columns).rev() {
            work.charge_into_error(1)?;
            // The current choice was below this column's length.
            *pick = pick.wrapping_add(1);
            if *pick < words.len() {
                advanced = true;
                break;
            }
            *pick = 0;
        }
        // Required-only choices do not cover routes with optional knots.
        if !advanced {
            return Ok(None);
        }
    }
}

/// Complete the fixed marked interval without changing its point authority.
/// The original probes are certified source rays, not angular field clocks.
fn complete_marked_interval<W: Work>(
    frame: GeographicFrame,
    grid: &Lattice,
    carrier: &Carrier,
    base: &[RoutedLink],
    link: usize,
    bounds: [VisitLimit<'_>; 2],
    focus: Point,
    point_sites: &[Point],
    work: &mut W,
) -> Result<Option<OriginalEvents>> {
    #[expect(
        clippy::indexing_slicing,
        reason = "the marked-word conflict names an admitted link in the base drawing"
    )]
    let [a, b] = base[link].points;
    let direction = a.x.total_cmp(&b.x);
    if direction.is_eq() {
        return Ok(None);
    }
    let mut reserved = BTreeSet::new();
    for &point in point_sites {
        charge_lookup(reserved.len(), work)?;
        reserved.insert(crate::geometry::PointKey::new(point));
    }
    let review = |choices: &[(Point, ExactStation)], indices: &[usize], work: &mut W| {
        let mut drawing = clone_links(base, work)?;
        for (offset, &index) in indices.iter().enumerate() {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "search choices are enrolled ordinals in this fixed station list"
            )]
            let (site, station) = &choices[index];
            split_joint_link(
                &mut drawing,
                &JointEdit {
                    // Each earlier insertion split exactly this same base link once.
                    index: link.wrapping_add(offset),
                    site: *site,
                    clock: station.fraction,
                    station: SourceStation::Wall(station.clone()),
                },
                work,
            )?;
        }
        let events = OriginalEvents::build_routed(frame, drawing, point_sites, work)?;
        Ok::<_, crate::error::Error>(
            matches!(
                marked_word_contact(&events, point_sites, work)?,
                MarkedWord::Clean
            )
            .then_some(events),
        )
    };
    let mut cursor = ExactVisits::new(carrier, grid, bounds, focus, work)?;
    let mut eligible = Vec::new();
    loop {
        let step = cursor.next(
            carrier,
            grid,
            |site| a.x.total_cmp(&site.x) == direction && site.x.total_cmp(&b.x) == direction,
            work,
        )?;
        let (site, stations) = match step {
            ExactVisitStep::Components(site, stations) => (site, stations),
            // Exhausted and unsupported are not geometric impossibility; a
            // combination of proved siblings may still verify either way.
            ExactVisitStep::Complete | ExactVisitStep::Unsupported => break,
        };
        charge_lookup(reserved.len(), work)?;
        if reserved.contains(&crate::geometry::PointKey::new(site)) {
            continue;
        }
        for station in stations {
            work.charge_into_error(1)?;
            let index = eligible.len();
            eligible.push((site, station));
            if carrier.admits_link([a, site], work)?
                && carrier.admits_link([site, b], work)?
                && let Some(events) = review(&eligible, &[index], work)?
            {
                return Ok(Some(events));
            }
        }
    }
    try_sort_by_with_work(&mut eligible, work, |a, b, w| {
        carrier.wall_to_wall(&a.1, &b.1, w)
    })?;
    // Depth-first ordered subsequences. Check only actual adjacent links;
    // an unchosen shortcut does not have to be admissible.
    let mut chosen = Vec::<usize>::new();
    let mut next = 0_usize;
    loop {
        work.charge_into_error(1)?;
        let index = next;
        let Some((site, _)) = eligible.get(index) else {
            let Some(last) = chosen.pop() else {
                return Ok(None);
            };
            next = last.wrapping_add(1);
            continue;
        };
        next = index.wrapping_add(1);
        #[expect(
            clippy::indexing_slicing,
            reason = "the chosen prefix contains only visited entries in the fixed eligible list"
        )]
        let previous = chosen.last().map_or(a, |&i| eligible[i].0);
        if previous.x.total_cmp(&site.x) != direction
            || !carrier.admits_link([previous, *site], work)?
        {
            continue;
        }
        chosen.push(index);
        if !carrier.admits_link([*site, b], work)? {
            continue;
        }
        if chosen.len() > 1
            && let Some(events) = review(&eligible, &chosen, work)?
        {
            return Ok(Some(events));
        }
    }
}

type TrialCursor = std::array::IntoIter<Option<Point>, 3>;

fn trial_frontier(
    grid: &Lattice,
    carrier: &Carrier,
    conflict: Point,
    work: &mut impl Work,
) -> Result<RetryFrontier<TrialCursor>> {
    let mut pending = RetryFrontier::new();
    pending.push(
        trial_sites(grid, carrier, conflict, work)?.into_iter(),
        work,
    )?;
    Ok(pending)
}

fn trial_visit(
    cursor: &mut impl Iterator<Item = Option<Point>>,
    grid: &Lattice,
    carrier: &Carrier,
    ends: [Point; 2],
    clock: [f64; 2],
    work: &mut impl Work,
) -> Result<CursorStep<(Point, f64)>> {
    let Some(site) = cursor.next() else {
        return Ok(CursorStep::Drained);
    };
    let Some(site) = site else {
        return Ok(CursorStep::Yield);
    };
    if ends
        .into_iter()
        .any(|pin| crate::geometry::same_point(pin, site))
    {
        return Ok(CursorStep::Yield);
    }
    Ok(match carrier.visit_in(grid, site, clock, work)? {
        Visit::Witness(clock) => CursorStep::Proposal((site, clock)),
        // Neither an excluded visit nor an undecided cell excludes a
        // distinct sibling drawing. Unresolved remains local to this cell.
        Visit::Exact(_) | Visit::Excluded | Visit::Unresolved => CursorStep::Yield,
    })
}

/// A local site keeps its component cursor alive across native review.
/// The old bracket probe remains an acceleration when isolation is incomplete.
struct JointVisitCursor {
    sites: std::array::IntoIter<Option<Point>, 4>,
    active: Option<(Point, VisitComponents, bool)>,
    exact_pending: Option<(Point, std::vec::IntoIter<ExactStation>)>,
    exact_deferred: std::collections::VecDeque<Point>,
    clock: [f64; 2],
    lazy: Option<LazySites>,
    seen: BTreeSet<crate::geometry::PointKey>,
}

enum LazySites {
    Seed(Point),
    ExactSeed(Point),
    Live(ArcSlots),
    // Only the rare complete search needs the large exact cursor state.
    Exact(Box<ExactVisits>),
}

/// Scope of a drained cursor. Nomination streams never own absence proof.
enum IntervalDrain {
    NominationOnly,
    Complete,
    Unsupported,
}

enum JointVisitStep {
    Proposal(Point, Visit),
    Yield,
    Drain(IntervalDrain),
}

impl JointVisitCursor {
    fn step(
        &mut self,
        grid: &Lattice,
        carrier: &Carrier,
        ends: [Point; 2],
        limits: Option<[VisitLimit<'_>; 2]>,
        reserved_sites: Option<&BTreeMap<crate::geometry::PointKey, usize>>,
        work: &mut impl Work,
    ) -> Result<JointVisitStep> {
        if let Some((site, stations)) = &mut self.exact_pending {
            if let Some(station) = stations.next() {
                work.charge_into_error(1)?;
                return Ok(JointVisitStep::Proposal(*site, Visit::Exact(station)));
            }
            self.exact_pending = None;
        }
        if let Some((site, cursor, yielded)) = &mut self.active {
            let literal = *site;
            let step = cursor.next(carrier, grid, work)?;
            if let ComponentStep::Visit(component) = step {
                *yielded = true;
                return Ok(JointVisitStep::Proposal(
                    literal,
                    Visit::Witness(component.witness),
                ));
            }
            let undecided = matches!(step, ComponentStep::Unresolved);
            let needs_exact = cursor.needs_exact;
            let yielded = *yielded;
            self.active = None;
            if undecided && !yielded {
                let visit = carrier.visit_in(grid, literal, self.clock, work)?;
                if needs_exact && !matches!(visit, Visit::Excluded) {
                    work.charge_into_error(1)?;
                    self.exact_deferred.push_back(literal);
                }
                return Ok(match visit {
                    Visit::Excluded => JointVisitStep::Yield,
                    hit @ (Visit::Witness(_) | Visit::Exact(_) | Visit::Unresolved) => {
                        JointVisitStep::Proposal(literal, hit)
                    },
                });
            }
            if undecided && needs_exact {
                work.charge_into_error(1)?;
                self.exact_deferred.push_back(literal);
            }
            return Ok(JointVisitStep::Yield);
        }
        let site = if let Some(fast) = self.sites.next() {
            fast
        } else {
            // Preserve the ordinary nominations and their field clocks.
            // Only after the fast set has drained expose untried exact visits.
            if let Some(deferred) = self.exact_deferred.pop_front() {
                let limits = limits.unwrap_or_else(|| self.clock.map(VisitLimit::Probe));
                if let Some(stations) =
                    carrier.exact_components(grid, deferred, limits, false, work)?
                {
                    self.exact_pending = Some((deferred, stations.into_iter()));
                }
                return Ok(JointVisitStep::Yield);
            }
            let Some(lazy) = &mut self.lazy else {
                return Ok(JointVisitStep::Drain(IntervalDrain::NominationOnly));
            };
            match lazy {
                LazySites::Seed(focus) => {
                    *lazy = LazySites::Live(carrier.arc_slots(grid, *focus, self.clock, work)?);
                    return Ok(JointVisitStep::Yield);
                },
                LazySites::ExactSeed(focus) => {
                    let Some(bounds) = limits else {
                        return Ok(JointVisitStep::Drain(IntervalDrain::Unsupported));
                    };
                    if !carrier.exact_short_lift() {
                        return Ok(JointVisitStep::Drain(IntervalDrain::Unsupported));
                    }
                    *lazy = LazySites::Exact(Box::new(ExactVisits::new(
                        carrier, grid, bounds, *focus, work,
                    )?));
                    return Ok(JointVisitStep::Yield);
                },
                LazySites::Live(cursor) => match cursor.next(carrier, grid, work)? {
                    SlotStep::Literal(site) => {
                        if carrier.wraps()
                            && grid.frame().is_literal_seam(site.x)
                            && let Some(bounds) = limits
                            && let Some(canonical) =
                                canonical_seam_site(grid.frame(), grid, site, work)?
                        {
                            let key = crate::geometry::PointKey::new(canonical);
                            if let Some(reserved) = reserved_sites {
                                charge_lookup(reserved.len(), work)?;
                                if reserved.contains_key(&key) {
                                    return Ok(JointVisitStep::Yield);
                                }
                            }
                            charge_lookup(self.seen.len(), work)?;
                            if self.seen.contains(&key) {
                                return Ok(JointVisitStep::Yield);
                            }
                            if let Some(stations) =
                                carrier.exact_seam_visits(grid, canonical, bounds, work)?
                            {
                                self.seen.insert(key);
                                self.exact_pending = Some((canonical, stations.into_iter()));
                                return Ok(JointVisitStep::Yield);
                            }
                        }
                        Some(site)
                    },
                    SlotStep::Yield => return Ok(JointVisitStep::Yield),
                    // Neither domain completion nor incomplete proof here
                    // settles any other ray, interval, or candidate drawing.
                    SlotStep::Exhausted | SlotStep::Unresolved => {
                        return Ok(JointVisitStep::Drain(IntervalDrain::NominationOnly));
                    },
                },
                LazySites::Exact(cursor) => {
                    let step = cursor.next(
                        carrier,
                        grid,
                        |site| {
                            !ends
                                .into_iter()
                                .any(|end| crate::geometry::same_point(site, end))
                        },
                        work,
                    )?;
                    match step {
                        ExactVisitStep::Components(site, stations) => {
                            if let Some(reserved) = reserved_sites {
                                charge_lookup(reserved.len(), work)?;
                                if reserved.contains_key(&crate::geometry::PointKey::new(site)) {
                                    return Ok(JointVisitStep::Yield);
                                }
                            }
                            self.exact_pending = Some((site, stations.into_iter()));
                            return Ok(JointVisitStep::Yield);
                        },
                        // This is completion of this fixed interval only.
                        ExactVisitStep::Complete => {
                            return Ok(JointVisitStep::Drain(IntervalDrain::Complete));
                        },
                        // Unsupported fibres cannot grant absence authority.
                        ExactVisitStep::Unsupported => {
                            return Ok(JointVisitStep::Drain(IntervalDrain::Unsupported));
                        },
                    }
                },
            }
        };
        if let Some(site) = site
            && !ends
                .into_iter()
                .any(|p| crate::geometry::same_point(p, site))
        {
            let key = crate::geometry::PointKey::new(site);
            if let Some(reserved) = reserved_sites {
                charge_lookup(reserved.len(), work)?;
                if reserved.contains_key(&key) {
                    return Ok(JointVisitStep::Yield);
                }
            }
            charge_lookup(self.seen.len(), work)?;
            if !self.seen.insert(key) {
                return Ok(JointVisitStep::Yield);
            }
            if !super::grid_cells::native_window_axes(grid.frame())
                && crate::geometry::same_point(ends[0], ends[1])
                && let hit @ Visit::Exact(_) = carrier.exact_visit(
                    grid,
                    site,
                    [self.clock[0].midpoint(self.clock[1]); 2],
                    work,
                )?
            {
                // Existing turn midpoint nomination, now with an exact
                // original singleton receipt instead of a complete sweep
                // of a fibre that need not be exhausted for this turn.
                // If native review declines it, keep the other components
                // of this exact fibre available to the same retry cursor.
                work.charge_into_error(1)?;
                self.exact_deferred.push_back(site);
                return Ok(JointVisitStep::Proposal(site, hit));
            }
            if limits.is_some()
                && !super::grid_cells::native_window_axes(grid.frame())
                && let Some(t) = carrier.strict_inner_probe(grid, site, self.clock, work)?
            {
                // The common exact edit gate still proves that this
                // nomination lies strictly between the live source rays.
                work.charge_into_error(1)?;
                self.exact_deferred.push_back(site);
                return Ok(JointVisitStep::Proposal(site, Visit::Witness(t)));
            }
            self.active = Some((
                site,
                carrier.visit_components(grid, site, self.clock, work)?,
                false,
            ));
        }
        Ok(JointVisitStep::Yield)
    }
}

/// Local latitude neighbors of the source-supported midpoint proposal.
fn trial_sites(
    grid: &Lattice,
    carrier: &Carrier,
    conflict: Point,
    work: &mut impl Work,
) -> Result<[Option<Point>; 3]> {
    work.charge_into_error(1)?;
    let midpoint = grid.snap(carrier.midpoint_proposal()?, work)?;
    let pivot = if grid.frame_pole(conflict) {
        midpoint
    } else {
        midpoint.with_xy_raw(conflict.x, midpoint.y)
    };
    let [lower, upper] = grid.latitude_neighbors(pivot, work)?;
    Ok([Some(pivot), lower, upper])
}

/// Authority over a complete trial word, before selection can publish it.
enum MarkedWord {
    Clean,
    Point { link: usize, site: Point },
    Unresolved,
}

/// A native extra event is a repair target only when it is an interior
/// authored point. An unexplained visit cannot authorize publication.
fn marked_word_contact(
    events: &OriginalEvents,
    points: &[Point],
    work: &mut impl Work,
) -> Result<MarkedWord> {
    let mut conflict = None::<(usize, Point)>;
    let mut clean = true;
    let mut link = 0_usize;
    for word in events.words() {
        work.charge_into_error(1)?;
        if !matches!(word.source(), SourceFragment::Edge { .. }) {
            continue;
        }
        let visits = word.visits();
        if visits.len() != 2 {
            clean = false;
        }
        for &node in visits.iter().skip(1).take(visits.len().saturating_sub(2)) {
            for origin in events.event_at_id(node).origins() {
                work.charge_into_error(1)?;
                if let EventOrigin::Point { source } = *origin {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "original events retain the point ordinal from the roster supplied to noding"
                    )]
                    let point = points[source];
                    if conflict
                        .is_none_or(|(_, previous)| (point.x, point.y) < (previous.x, previous.y))
                    {
                        conflict = Some((link, point));
                    }
                }
            }
        }
        // Each routed edge contributes at most one word to this sequence.
        link = link.wrapping_add(1);
    }
    Ok(match (conflict, clean) {
        (Some((link, site)), _) => MarkedWord::Point { link, site },
        (None, true) => MarkedWord::Clean,
        (None, false) => MarkedWord::Unresolved,
    })
}

type Owners = Vec<usize>;
type SiteOwners = BTreeMap<crate::geometry::PointKey, Owners>;

/// Directed source position kept apart from field interpolation.
#[derive(Clone)]
pub(in crate::geometry::topology::spherical) enum SourceStation {
    Probe(f64),
    Event(u32),
    Wall(ExactStation),
}
impl crate::HeapSize for SourceStation {
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Wall(station) => station.heap_bytes(),
            Self::Probe(_) | Self::Event(_) => 0,
        }
    }
}

impl SourceStation {
    fn limit<'a>(&'a self, original: &'a OriginalEvents) -> VisitLimit<'a> {
        match self {
            Self::Probe(t) => VisitLimit::Probe(*t),
            Self::Event(id) => VisitLimit::Direction(original.direction(*id)),
            Self::Wall(station) => VisitLimit::Wall(station),
        }
    }
    fn compare_wall(
        &self,
        station: &ExactStation,
        original: &OriginalEvents,
        carrier: &Carrier,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        Ok(match self {
            Self::Probe(t) => carrier.wall_to_probe(station, *t, work)?,
            Self::Event(id) => carrier.wall_to_direction(station, original.direction(*id), work)?,
            Self::Wall(other) => carrier.wall_to_wall(station, other, work)?,
        }
        .reverse())
    }
}

#[derive(Clone)]
enum InducedStation {
    Probe { time: f64, fraction: f64 },
    Wall(ExactStation),
}
impl InducedStation {
    fn source_station(self) -> SourceStation {
        match self {
            Self::Probe { time, .. } => SourceStation::Probe(time),
            Self::Wall(station) => SourceStation::Wall(station),
        }
    }
    const fn fraction(&self) -> f64 {
        match self {
            Self::Probe { fraction, .. } => *fraction,
            Self::Wall(s) => s.fraction,
        }
    }
    fn compare(
        &self,
        other: &Self,
        carrier: &Carrier,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        match (self, other) {
            (Self::Probe { time: a, .. }, Self::Probe { time: b, .. }) => Ok(a.total_cmp(b)),
            (Self::Wall(a), Self::Wall(b)) => carrier.wall_to_wall(a, b, work),
            (Self::Wall(a), Self::Probe { time, .. }) => carrier.wall_to_probe(a, *time, work),
            (Self::Probe { time, .. }, Self::Wall(b)) => {
                Ok(carrier.wall_to_probe(b, *time, work)?.reverse())
            },
        }
    }
}

/// Direct joint drawing of the admitted minor arcs from their original words.
/// Bind each original event before reconstructing whole directed words.
/// Shared intervals take their own source-backed route authority.
/// Original support and native participation must agree before selection.
fn reconstruct_joint<M: ChartMetric>(
    sources: SourceCatalog,
    grid: &Lattice,
    pins: &[LinePin],
    point_sites: &[Point],
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut impl Work,
) -> Result<Reconstruction> {
    type Key = crate::geometry::PointKey;

    let unresolved = Ok(Reconstruction::Unresolved);
    let frame = sources.spherical_frame();
    let half = frame.longitude().half_period();
    let pole = frame.pole();
    let count = sources.edge_count();
    work.charge_product_into_error(count, 2)?;
    let edges = sources.edges().collect::<Vec<_>>();
    let mut carriers = Vec::with_capacity(count);
    for &edge in &edges {
        let Some(carrier) = Carrier::for_line(frame, edge, work)? else {
            return unresolved;
        };
        carriers.push(carrier);
    }
    let carrier_for = |source: usize| routed_carrier(&carriers, source);
    #[expect(
        clippy::indexing_slicing,
        reason = "the event ledger names the same original edge roster"
    )]
    let edge_for = |source: usize| edges[source];
    let original = OriginalEvents::build_with_work(&sources, work)?;
    let Some(ledger) = OccurrenceLedger::prepare(&original, count, point_sites.len(), work)? else {
        return unresolved;
    };
    let words = ledger.edge_words();
    let mut overlap = BTreeSet::new();
    for atom in original.atoms().atoms() {
        work.charge_into_error(1)?;
        if !matches!(atom.geometry, super::atoms::AtomGeometry::Span(_)) {
            continue;
        }
        let contributors = original.atoms().occurrences(atom);
        if contributors.len() < 2 {
            continue;
        }
        for &use_id in contributors {
            let (_, word) = original.occurrence_with_word(use_id);
            if let SourceFragment::Edge { source, .. } = word.source() {
                charge_lookup(overlap.len(), work)?;
                overlap.insert(source);
            }
        }
    }
    let mut axial_pins = !overlap.is_empty();
    if axial_pins {
        for pin in pins {
            let [a, b] = pin.ends();
            if longitude_half_turn_order(frame, a.x, b.x, work)?.is_eq() {
                axial_pins = false;
                break;
            }
        }
    }
    if axial_pins
        && carriers
            .iter()
            .all(|c| c.pole_end().is_none() && c.through_pole().is_none())
        && pins.iter().all(|pin| {
            let [a, b] = pin.ends();
            !crate::geometry::same_point(a, b)
        })
        && let Some(events) = axis_shared_arcs(
            &sources,
            grid,
            &edges,
            &ledger,
            &original,
            point_sites,
            carriers.iter().any(Carrier::wraps),
            work,
        )?
    {
        return publish(sources, events, axes, operation, context, work, None, 0);
    }

    // A pin is owned by its original event ID. It cannot be borrowed by
    // another source event merely because both publish at the same site.
    work.charge_product_into_error(ledger.event_count(), 2)?;
    let mut placements = EventPlacements::new(&ledger);
    for ((edge, literal), word) in edges.iter().copied().zip(pins).zip(words) {
        let [first, last] = word.ends();
        if first == last && !matches!(literal, LinePin::Confined(_)) {
            return unresolved;
        }
        for ((raw, mut site), node) in edge.into_iter().zip(literal.ends()).zip([first, last]) {
            if site.y.abs() > pole {
                return Ok(Reconstruction::Incompatible);
            }
            let original_pole = frame.is_pole_latitude(raw.y);
            if original_pole || frame.is_pole_latitude(site.y) {
                if !original_pole || !same_topological_coordinate(raw.y, site.y) {
                    return unresolved;
                }
                let Some(literal) = grid.pole_literal(site.y, work)? else {
                    return unresolved;
                };
                site = literal;
            } else {
                if !grid.admits_closed_nonpolar_pin(site)
                    || (frame.is_literal_seam(raw.x) || frame.is_literal_seam(site.x))
                        && !same_topological_coordinate(raw.x, site.x)
                {
                    return unresolved;
                }
                if frame.is_literal_seam(site.x) {
                    let Some(canonical) = canonical_seam_site(frame, grid, site, work)? else {
                        return unresolved;
                    };
                    site = canonical;
                }
            }
            if !placements.bind_literal(node, site) {
                return unresolved;
            }
        }
    }

    // An original point word may itself supply an interior station. Bind
    // only its own physical event; a detached point cannot donate the pin.
    for (id, &site) in ledger.roots().zip(point_sites) {
        work.charge_into_error(1)?;
        if ledger.owners(id as usize).is_empty() {
            continue;
        }
        if !placements.bind_literal(id, site) {
            return unresolved;
        }
    }
    let events = ledger.event_interiors().zip(original.events());
    for (id, (((owners, is_interior), event), (slot, ray_slot))) in
        events.zip(placements.rows_mut()).enumerate()
    {
        work.charge_into_error(1)?;
        if !is_interior {
            continue;
        }
        let ray = original.direction(id as u32);
        if slot.is_none() {
            for &source in owners {
                let Some(latitude) = carrier_for(source).through_pole() else {
                    continue;
                };
                let predicates = original.predicates();
                let polar =
                    predicates.original_with_work(frame, Point::new_raw_xy(0., latitude), work)?;
                if predicates.same_direction_with_work(Direction::Original(&polar), ray, work)? {
                    let Some(literal) = grid.pole_literal(latitude, work)? else {
                        return unresolved;
                    };
                    *slot = Some(literal);
                    break;
                }
            }
        }
        if slot.is_none() {
            let mut strict = false;
            for origin in event.origins() {
                work.charge_into_error(1)?;
                strict |= matches!(origin, EventOrigin::Crossing { .. });
            }
            if !strict {
                return unresolved;
            }
            let Some(mut site) = grid.nominate_event_site(ray, work)? else {
                return unresolved;
            };
            if !grid.admits_closed_nonpolar_pin(site) {
                return unresolved;
            }
            if frame.is_literal_seam(site.x) {
                if !grid.certifies_seam_event(ray, site, work)? {
                    return unresolved;
                }
                site = site.with_xy_raw(-half, site.y);
                *slot = Some(site);
            } else {
                let mut lift = [-half, half];
                for &source in owners {
                    work.charge_into_error(1)?;
                    let [a, b] = carrier_for(source).window_for(site.x);
                    lift = [lift[0].max(a), lift[1].min(b)];
                }
                let conventional = super::grid_cells::native_window_axes(frame);
                let cell = if conventional {
                    grid.event_cell(original.predicates(), ray, lift, site, work)?
                } else {
                    grid.held_event_cell(original.predicates(), ray, lift, site, work)?
                };
                if cell != EventCell::Certified {
                    if !conventional {
                        return unresolved;
                    }
                    let Some(owned) = grid.axis_crossing_site(
                        original.predicates(),
                        ray,
                        owners.iter().copied().map(edge_for),
                        work,
                    )?
                    else {
                        return unresolved;
                    };
                    site = owned;
                }
                *slot = Some(site);
            }
        }
        let Some(direction) = original.predicates().fixed_event_nomination(ray, work)? else {
            return unresolved;
        };
        *ray_slot = Some(direction);
    }

    // Nominate shared runs from each original event interval, not a
    // quotient of the events that happen to land on the same literal.
    let mut candidate_runs = BTreeMap::<_, Vec<(usize, [Point; 2])>>::new();
    for (source, word) in words.iter().map(EventWord::visits).enumerate() {
        for &[start, end] in word.array_windows() {
            work.charge_into_error(1)?;
            let [Some(a), Some(b)] = [start, end].map(|id| placements.site(id)) else {
                return unresolved;
            };
            if crate::geometry::same_point(a, b)
                || word.len() != 2 && !same_topological_coordinate(a.x, b.x)
            {
                continue;
            }
            charge_lookup(candidate_runs.len(), work)?;
            candidate_runs
                .entry(span_key(a, b))
                .or_default()
                .push((source, [a, b]));
        }
    }
    let mut forced = SharedSpans::new();
    'runs: for (key, intervals) in candidate_runs {
        if intervals.len() < 2 {
            continue;
        }
        work.charge_product_into_error(intervals.len(), 1)?;
        let mut owners = Vec::with_capacity(intervals.len());
        for (source, [a, b]) in intervals {
            let carrier = carrier_for(source);
            if owners.last() == Some(&source)
                || carrier.wraps()
                || frame.is_literal_seam(a.x)
                || frame.is_literal_seam(b.x)
                || !(carrier.fixed_meridian_support(grid, [a, b], work)?
                    || ledger.edge_word(source).visits().len() == 2
                        && carrier.has_only_pinned_sites(grid, a, b, work)?)
            {
                continue 'runs;
            }
            owners.push(source);
        }
        charge_lookup(forced.len(), work)?;
        forced.insert(key, owners);
    }

    // Every entry already carries its own forward endpoint or certified
    // original event station. Grouping combines their mandatory routed
    // participation, not their original contact identities. The per-source
    // words below still select clocks and reject a noncontiguous return.
    let mut groups = BTreeMap::<_, Vec<usize>>::new();
    for (id, site) in placements.sites().iter().enumerate() {
        work.charge_into_error(1)?;
        if let Some(site) = site {
            charge_lookup(groups.len(), work)?;
            groups
                .entry(crate::geometry::PointKey::new(*site))
                .or_default()
                .push(id);
        }
    }
    let mut joint_sites = SiteOwners::new();
    let mut by_site = BTreeMap::<_, (Owners, bool)>::new();
    for (key, ids) in groups {
        let mut union = BTreeSet::new();
        let seam = frame.is_literal_seam(f64::from_bits(key.x));
        let mut authored_seam = seam;
        for &id in &ids {
            if authored_seam {
                // Endpoint binding already verified each original spelling
                // and both literal signed slots before canonicalization.
                let mut endpoint = false;
                for origin in original.event_at_id(id as u32).origins() {
                    work.charge_into_error(1)?;
                    endpoint |= matches!(origin, EventOrigin::Endpoint { .. });
                }
                authored_seam = endpoint;
            }
            for &source in ledger.owners(id) {
                charge_lookup(union.len(), work)?;
                union.insert(source);
            }
        }
        if seam && ids.len() > 1 && !authored_seam {
            // A generated seam event or a computational cut is not an
            // authored endpoint port. Do not use this proof to join them.
            return unresolved;
        }
        let len = union.len();
        work.charge_product_into_error(len, 2)?;
        let owners = union.into_iter().collect::<Owners>();
        if len > 1 {
            charge_lookup(joint_sites.len(), work)?;
            joint_sites.insert(key, owners.clone());
        }
        charge_lookup(by_site.len(), work)?;
        by_site.insert(key, (owners, authored_seam));
    }
    work.charge_product_into_error(point_sites.len(), 1)?;
    let mut point_masks = Vec::with_capacity(point_sites.len());
    let mut induced = BTreeMap::<crate::geometry::PointKey, Vec<(usize, InducedStation)>>::new();
    let mut return_fibres = BTreeMap::new();
    for (source, &point) in point_sites.iter().enumerate() {
        let at_pole = frame.is_pole_latitude(point.y);
        if at_pole
            && !same_topological_coordinate(sources.admitted_point_record(source).point.y, point.y)
        {
            return unresolved;
        }
        charge_lookup(by_site.len(), work)?;
        let (owners, authored_seam) = by_site
            .get(&crate::geometry::PointKey::new(point))
            .map_or((&[][..], false), |(owners, authored_seam)| {
                (owners.as_slice(), *authored_seam)
            });
        work.charge_product_into_error(owners.len(), 1)?;
        if frame.is_literal_seam(point.x)
            && !authored_seam
            && frame != GeographicFrame::crs84()
            && owners != ledger.owners(ledger.root(source) as usize)
        {
            return unresolved;
        }
        // Original event owners take precedence. A newly induced owner must
        // supply its own source-cell witness and directed field clock; a
        // native chord passing through the literal establishes neither.
        if !owners.is_empty() || at_pole {
            point_masks.push(owners.to_vec());
            continue;
        }
        let key = crate::geometry::PointKey::new(point);
        charge_lookup(induced.len(), work)?;
        let visits = match induced.entry(key) {
            Entry::Occupied(cached) => cached.into_mut(),
            Entry::Vacant(slot) => {
                let mut visits = Vec::new();
                for (owner, ((carrier, &edge), &pin)) in
                    carriers.iter().zip(&edges).zip(pins).enumerate()
                {
                    work.charge_into_error(1)?;
                    if let LinePin::Return(base) = pin
                        && let &[first, last] = ledger.edge_word(owner).visits()
                    {
                        // Both owned endpoint images have this column; monotone
                        // native longitude excludes every other column.
                        if !same_topological_coordinate(point.x, base.x) {
                            continue;
                        }
                        let bounds =
                            [first, last].map(|id| VisitLimit::Direction(original.direction(id)));
                        let Some((mut components, clock)) = meridian_return::canonical_fibre(
                            frame, edge, carrier, grid, point, bounds, work,
                        )?
                        else {
                            return unresolved;
                        };
                        if let Some(first) = components.first() {
                            if !(0. < first.fraction && first.fraction < 1.) {
                                return unresolved;
                            }
                            work.charge_into_error(1)?;
                            visits.push((owner, InducedStation::Wall(first.clone())));
                            charge_lookup(return_fibres.len(), work)?;
                            return_fibres
                                .insert((owner, key), (std::mem::take(&mut components), clock));
                        }
                        continue;
                    }
                    match visit_site(frame, carrier, grid, point, work)? {
                        Visit::Excluded => {},
                        Visit::Witness(t)
                            if t > 0.
                                && t < 1.
                                && !frame.is_literal_seam(point.x)
                                && carrier.pole_end().is_none()
                                && carrier.through_pole().is_none() =>
                        {
                            let Some(clock) = angular_fraction(edge_extent(frame, edge, work)?, t)
                            else {
                                return unresolved;
                            };
                            work.charge_into_error(1)?;
                            visits.push((owner, InducedStation::Probe {
                                time: t,
                                fraction: clock,
                            }));
                        },
                        Visit::Exact(station) if station.fraction > 0. && station.fraction < 1. => {
                            work.charge_into_error(1)?;
                            visits.push((owner, InducedStation::Wall(station)));
                        },
                        Visit::Witness(_) | Visit::Exact(_) | Visit::Unresolved => {
                            return unresolved;
                        },
                    }
                }
                slot.insert(visits)
            },
        };
        work.charge_product_into_error(visits.len(), 1)?;
        point_masks.push(visits.iter().map(|(source, _)| *source).collect());
    }

    let Some(mut expected_spans) = shared_spans(&original, |id| placements.site(id), work)? else {
        return unresolved;
    };
    for (key, owners) in forced {
        charge_lookup(expected_spans.len(), work)?;
        if let Some(authored) = expected_spans.get(&key) {
            for source in authored {
                charge_lookup(owners.len(), work)?;
                if owners.binary_search(source).is_err() {
                    return unresolved;
                }
            }
        }
        expected_spans.insert(key, owners);
    }
    let mut induced_by_source = BTreeMap::<usize, Vec<(Point, InducedStation)>>::new();
    for (key, visits) in induced {
        if visits.len() > 1 {
            charge_lookup(joint_sites.len(), work)?;
            work.charge_product_into_error(visits.len(), 1)?;
            joint_sites.insert(key, visits.iter().map(|(owner, _)| *owner).collect());
        }
        let site = Point::new_raw_xy(f64::from_bits(key.x), f64::from_bits(key.y));
        for (owner, clock) in visits {
            charge_lookup(induced_by_source.len(), work)?;
            induced_by_source
                .entry(owner)
                .or_default()
                .push((site, clock));
        }
    }
    for (&source, word) in &mut induced_by_source {
        let carrier = carrier_for(source);
        try_sort_by_with_work(word, work, |a, b, work| a.1.compare(&b.1, carrier, work))?;
    }
    let partition_shared = !induced_by_source.is_empty() && !expected_spans.is_empty();
    // Match the entire directed subdivision in a common orientation before
    // transferring a shared atom's owner set to any child.
    let mut partitions = BTreeMap::<[Key; 2], (usize, Vec<[Key; 2]>)>::new();
    let links_len = words
        .iter()
        .map(|word| word.visits().len().wrapping_sub(1).max(1))
        .sum();
    work.charge_product_into_error(links_len, 1)?;
    let mut links = Vec::with_capacity(links_len);
    let mut run_donors = BTreeMap::<(usize, Key), ExactRational>::new();
    let mut turns = Vec::new();
    let original_site = |id| placements.site(id);
    for (source, ((word, carrier), (&edge, &pin))) in words
        .iter()
        .zip(&carriers)
        .zip(edges.iter().zip(pins))
        .enumerate()
    {
        let [first, last] = word.ends();
        let word = word.visits();
        let stations = if induced_by_source.is_empty() {
            None
        } else {
            charge_lookup(induced_by_source.len(), work)?;
            induced_by_source.remove(&source)
        };
        let mut induced = stations.unwrap_or_default();
        let mut next_induced = 0;
        let mut recurrence_repeats = BTreeSet::new();
        let meridian = if let Some(pole_end) = carrier.pole_end() {
            let nonpolar_id = if pole_end == 0 { last } else { first };
            let Some(site) = original_site(nonpolar_id) else {
                return unresolved;
            };
            Some(site)
        } else {
            None
        };
        let through_ports = if let Some(latitude) = carrier.through_pole() {
            let [Some(start), Some(end)] = [first, last].map(original_site) else {
                return unresolved;
            };
            if !longitude_half_turn_order(frame, start.x, end.x, work)?.is_eq()
                || Carrier::minor_arc_pole(frame, [start, end], work)? != Some(latitude)
            {
                return unresolved;
            }
            Some([start, end])
        } else {
            None
        };
        if carrier.wraps() {
            let [original_start, _] = edge;
            let [Some(start), Some(end)] = [first, last].map(original_site) else {
                return unresolved;
            };
            if frame.is_literal_seam(start.x)
                || frame.is_literal_seam(end.x)
                || longitude_half_turn_order(frame, start.x, end.x, work)?.is_lt()
                || (start.x > 0.0) != (original_start.x > 0.0)
                || !grid.has_signed_seam_slots(start.y, work)?
            {
                return unresolved;
            }
        }
        let [a, b] = pin.ends();
        let return_pin = crate::geometry::same_point(a, b);
        let mut before: Option<(Point, ExactRational, SourceStation)> = None;
        let mut seen = BTreeSet::new();
        let mut certified_return = if return_pin
            && !induced.is_empty()
            && let &[first, last] = word
        {
            let prepared = if matches!(pin, LinePin::Return(_)) {
                let mut visits = Vec::new();
                let mut donors = Vec::new();
                for (marker, _) in &induced {
                    work.charge_into_error(1)?;
                    charge_lookup(return_fibres.len(), work)?;
                    let Some((components, clock)) =
                        return_fibres.remove(&(source, Key::new(*marker)))
                    else {
                        return unresolved;
                    };
                    work.charge_product_into_error(components.len(), 1)?;
                    visits.extend(
                        components
                            .into_iter()
                            .map(|s| (*marker, InducedStation::Wall(s))),
                    );
                    if let Some(clock) = clock {
                        donors.push((*marker, clock));
                    }
                }
                meridian_return::finish(
                    meridian_return::MeridianReturn {
                        range: 0..induced.len(),
                        visits,
                        donors,
                    },
                    carrier,
                    a,
                    work,
                )?
            } else {
                meridian_return::prepare(
                    frame,
                    edge,
                    carrier,
                    grid,
                    a,
                    [first, last].map(|id| original.direction(id)),
                    &induced,
                    axes.has_z() || axes.has_m(),
                    work,
                )?
            };
            let Some(prepared) = prepared else {
                return unresolved;
            };
            if prepared.range != (0..induced.len()) {
                return unresolved;
            }
            meridian_return::install(
                prepared,
                source,
                0,
                &mut induced,
                &mut recurrence_repeats,
                &mut run_donors,
                work,
            )?;
            Some(1)
        } else {
            None
        };
        let mut remaining = word;
        while let [first_event, rest @ ..] = remaining {
            let first_event = *first_event;
            work.charge_into_error(1)?;
            let Some(site) = placements.site(first_event) else {
                return unresolved;
            };
            let key = crate::geometry::PointKey::new(site);
            charge_lookup(seen.len(), work)?;
            let index = word.len().wrapping_sub(remaining.len());
            let after_first = index.wrapping_add(1);
            let mut run_length = 1_usize;
            for &event in rest {
                if placements
                    .site(event)
                    .is_none_or(|p| crate::geometry::PointKey::new(p) != key)
                {
                    break;
                }
                work.charge_into_error(1)?;
                run_length = run_length.wrapping_add(1);
            }
            if certified_return == Some(after_first) {
                // Preserve the two original endpoint visits even when their
                // physical images agree. The ordered return stations occupy
                // the interval between them in the ordinary link writer.
                run_length = 1;
            }
            let (run, mut tail) = remaining.split_at(run_length);
            let ends_word = tail.is_empty();
            if !seen.insert(key)
                && certified_return != Some(index)
                && !(return_pin && ends_word && crate::geometry::same_point(a, site))
            {
                return unresolved;
            }
            if index == 0 && ends_word {
                if next_induced != induced.len() {
                    return unresolved;
                }
                if !matches!(pin, LinePin::Confined(_)) {
                    // Keep the complete interval as an unfilled planner link.
                    // No native review can see it before a visit splits it.
                    work.charge_into_error(1)?;
                    turns.push(source);
                }
                links.push(RoutedLink {
                    source,
                    points: [site; 2],
                    stations: [
                        Some(SourceStation::Probe(0.)),
                        Some(SourceStation::Probe(1.)),
                    ],
                    parameters: [ExactRational::zero(), ExactRational::one()],
                });
                break;
            }
            if matches!(pin, LinePin::Confined(_)) {
                return unresolved;
            }
            let last_event = *run.last().expect("each run begins at an admitted event");
            let mut clock_event = first_event;
            let clock = if index == 0 {
                ExactRational::zero()
            } else if ends_word {
                clock_event = last_event;
                ExactRational::one()
            } else {
                let winner =
                    closest_original_contact(&original, frame, site, run.iter().copied(), work)?;
                clock_event = winner;
                let Some(ray) = placements.ray(winner) else {
                    return unresolved;
                };
                projected_field_parameter_with_work(frame, edge, [0.0, 1.0], || Ok(ray), work)?
            };
            let (entry, exit, entry_clock, exit_clock) = if run.len() > 1
                && index != 0
                && !ends_word
                && !carrier.wraps()
                && grid.ordinary_area_pin(site)
                && carrier.pole_end().is_none()
                && carrier.through_pole().is_none()
            {
                let [entry, exit] = [first_event, last_event];
                let point = |event: u32, work: &mut _| -> Result<Option<Point>> {
                    for origin in original.event_at_id(event).origins() {
                        Work::charge_into_error(work, 1)?;
                        if let EventOrigin::Point { source } = *origin {
                            return Ok(Some(sources.admitted_point_record(source).point));
                        }
                    }
                    Ok(None)
                };
                if let (Some(first), Some(last)) = (point(entry, work)?, point(exit, work)?) {
                    let directions = [entry, exit].map(|id| original.direction(id));
                    let bounds = directions.map(VisitLimit::Direction);
                    let confined = confined_authored_interval(
                        frame,
                        grid,
                        carrier,
                        site,
                        [first, last],
                        bounds,
                        work,
                    )?;
                    let exit = if confined {
                        exit
                    } else {
                        charge_lookup(overlap.len(), work)?;
                        if run.len() != 2 || overlap.contains(&source) {
                            return unresolved;
                        }
                        let Some(prepared) = meridian_return::prepare(
                            frame,
                            edge,
                            carrier,
                            grid,
                            site,
                            directions,
                            induced.split_at(next_induced).1,
                            axes.has_z() || axes.has_m(),
                            work,
                        )?
                        else {
                            return unresolved;
                        };
                        meridian_return::install(
                            prepared,
                            source,
                            next_induced,
                            &mut induced,
                            &mut recurrence_repeats,
                            &mut run_donors,
                            work,
                        )?;
                        // Process each authored contact as a distinct visit.
                        // Only this paired return may reopen its physical node.
                        tail = rest;
                        certified_return = Some(after_first);
                        entry
                    };
                    let parameter = |event, work: &mut _| -> Result<ExactRational> {
                        if event == clock_event {
                            return clock.try_clone_with_work(work);
                        }
                        let Some(ray) = placements.ray(event) else {
                            return Err(incomplete("missing original contact ray"));
                        };
                        projected_field_parameter_with_work(frame, edge, [0., 1.], || Ok(ray), work)
                    };
                    charge_lookup(run_donors.len(), work)?;
                    run_donors.insert((source, key), clock.try_clone_with_work(work)?);
                    (entry, exit, parameter(entry, work)?, parameter(exit, work)?)
                } else {
                    (
                        clock_event,
                        clock_event,
                        clock.try_clone_with_work(work)?,
                        clock,
                    )
                }
            } else {
                (
                    clock_event,
                    clock_event,
                    clock.try_clone_with_work(work)?,
                    clock,
                )
            };
            if let Some((last, time, first_station)) = before.take() {
                let mut previous = (last, time, first_station);
                let first_link = links.len();
                loop {
                    let marker = if let Some((marker, station)) = induced.get(next_induced) {
                        let marker = *marker;
                        let parameter = ExactRational::from_f64(station.fraction());
                        let order = match station {
                            InducedStation::Wall(wall) => {
                                carrier.wall_to_direction(wall, original.direction(entry), work)?
                            },
                            InducedStation::Probe { .. } => {
                                parameter.try_cmp_with_work(&entry_clock, work)?
                            },
                        };
                        if order.is_lt() {
                            work.charge_into_error(1)?;
                            charge_lookup(seen.len(), work)?;
                            if !seen.insert(Key::new(marker)) {
                                charge_lookup(recurrence_repeats.len(), work)?;
                                if !recurrence_repeats.remove(&next_induced) {
                                    return unresolved;
                                }
                            }
                            next_induced = next_induced.wrapping_add(1);
                            Some((marker, parameter, station.clone().source_station()))
                        } else if order.is_eq() {
                            return unresolved;
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let final_link = marker.is_none();
                    let (next, parameter, station) = match marker {
                        Some(station) => station,
                        None => (
                            site,
                            entry_clock.try_clone_with_work(work)?,
                            SourceStation::Event(entry),
                        ),
                    };
                    let [a, b] = [previous.0, next];
                    let admissible = if let Some(ports) = through_ports {
                        carrier.admits_through_subspan([a, b], ports)
                    } else if let Some(port) = meridian {
                        carrier.admits_polar_subspan([a, b], port)
                    } else {
                        carrier.admits_link([a, b], work)?
                    };
                    let opposed = !admissible
                        && meridian.is_none()
                        && through_ports.is_none()
                        && longitude_half_turn_order(frame, a.x, b.x, work)?.is_eq();
                    let ordered = match (&previous.2, &station) {
                        (before, SourceStation::Wall(hit)) => {
                            before.compare_wall(hit, &original, carrier, work)?.is_lt()
                        },
                        (SourceStation::Wall(hit), after) => {
                            after.compare_wall(hit, &original, carrier, work)?.is_gt()
                        },
                        _ => previous.1.try_cmp_with_work(&parameter, work)?.is_lt(),
                    };
                    if (!admissible && !opposed) || !ordered {
                        return unresolved;
                    }
                    let tip = if final_link {
                        None
                    } else {
                        Some(parameter.try_clone_with_work(work)?)
                    };
                    links.push(RoutedLink {
                        source,
                        points: [a, b],
                        stations: [Some(previous.2), Some(station.clone())],
                        parameters: [previous.1, parameter],
                    });
                    match tip {
                        None => break,
                        Some(next_time) => previous = (b, next_time, station),
                    }
                }
                if partition_shared {
                    let parent = span_key(last, site);
                    charge_lookup(expected_spans.len(), work)?;
                    if let Some(owners) = expected_spans.get(&parent) {
                        charge_lookup(owners.len(), work)?;
                        if owners.binary_search(&source).is_ok() {
                            let (_, links) = links.split_at(first_link);
                            work.charge_product_into_error(links.len(), 1)?;
                            let mut chain = links
                                .iter()
                                .map(|link| span_key(link.points[0], link.points[1]))
                                .collect::<Vec<_>>();
                            if Key::new(last) != parent[0] {
                                chain.reverse();
                            }
                            charge_lookup(partitions.len(), work)?;
                            let (count, prior) = partitions
                                .entry(parent)
                                .or_insert_with(|| (0, chain.clone()));
                            work.charge_product_into_error(chain.len(), 1)?;
                            if owners.get(*count) != Some(&source) || *prior != chain {
                                return unresolved;
                            }
                            *count = count.wrapping_add(1);
                        }
                    }
                }
            }
            before = Some((site, exit_clock, SourceStation::Event(exit)));
            remaining = tail;
        }
        if next_induced != induced.len() {
            return unresolved;
        }
    }
    for (parent, (owner_count, children)) in partitions {
        charge_lookup(expected_spans.len(), work)?;
        let owners = expected_spans.remove(&parent).expect("proved parent atom");
        if owner_count != owners.len() {
            return unresolved;
        }
        for child in children {
            charge_lookup(expected_spans.len(), work)?;
            work.charge_product_into_error(owners.len(), 1)?;
            if expected_spans.insert(child, owners.clone()).is_some() {
                return unresolved;
            }
        }
    }
    // Unfilled turns and opposed links enter the planner before native
    // construction, which assumes every input link has a defined branch.
    let direct;
    let (initial, conflicts) = if turns.is_empty() {
        match review_link_branches(frame, &carriers, &links, work)? {
            Participation::Accepted => {
                direct = OriginalEvents::build_routed(frame, links, point_sites, work)?;
                let drawing = direct.routed_view().expect("native routed drawing");
                let conflicts = match joint_participation(
                    drawing,
                    &joint_sites,
                    &point_masks,
                    &expected_spans,
                    work,
                )? {
                    Participation::Accepted => {
                        let direct = bind_joint_run_donors(direct, &run_donors, work)?;
                        return publish(sources, direct, axes, operation, context, work, None, 0);
                    },
                    Participation::Located(conflicts) => conflicts,
                    Participation::Unresolved => return unresolved,
                };
                (drawing.links(), conflicts)
            },
            Participation::Located(conflicts) => (links.as_slice(), conflicts),
            Participation::Unresolved => return unresolved,
        }
    } else {
        (links.as_slice(), Vec::new())
    };
    let (events, repairs) = match repair_joint_links(
        frame,
        grid,
        &carriers,
        initial,
        &original,
        &conflicts,
        &turns,
        JointSupport::Lines(&expected_spans),
        |links, work| {
            let events =
                OriginalEvents::build_routed(frame, clone_links(links, work)?, point_sites, work)?;
            let drawing = events.routed_view().expect("native routed drawing");
            let review =
                joint_participation(drawing, &joint_sites, &point_masks, &expected_spans, work)?;
            Ok(if matches!(review, Participation::Accepted) {
                Ok(events)
            } else {
                Err(review)
            })
        },
        work,
    )? {
        JointSearch::Found(events, repairs) => (events, repairs),
        JointSearch::CoveredNoSplit => {
            // Only the sole whole live occurrence has no other mutable or
            // mandatory stations. Ordinary signed pins need no alias quotient;
            // their exact half turn keeps them physically distinct. Even
            // repeating either pin cannot define the antipodal minor arc.
            if let ([link], [LinePin::Route([a, b])], [carrier], [word]) =
                (initial, pins, carriers.as_slice(), words)
                && point_sites.is_empty()
                && !carrier.wraps()
                && let [
                    Some(SourceStation::Event(first)),
                    Some(SourceStation::Event(last)),
                ] = &link.stations
                && word.visits() == [*first, *last]
                && grid.ordinary_area_pin(*a)
                && grid.ordinary_area_pin(*b)
                && same_topological_coordinate(a.y, -b.y)
                && longitude_half_turn_order(frame, a.x, b.x, work)?.is_eq()
            {
                return Ok(Reconstruction::Incompatible);
            }
            return unresolved;
        },
        JointSearch::Unsupported | JointSearch::Unlocated | JointSearch::Unproved => {
            return unresolved;
        },
    };
    let events = bind_joint_run_donors(events, &run_donors, work)?;
    publish(
        sources, events, axes, operation, context, work, None, repairs,
    )
}

/// Retain a real visit to a legal polar slot even when the original
/// nonpolar minor arc does not pass through the pole itself. The drawn
/// endpoints must independently select the same polar branch; there is
/// no authority here to nominate a new gauge or split an antipodal link.
fn bind_induced_pole(
    frame: GeographicFrame,
    grid: &Lattice,
    original: [Point; 2],
    ends: [Point; 2],
    site: Point,
    t: f64,
    work: &mut impl Work,
) -> Result<Option<OriginalEvents>> {
    if !longitude_half_turn_order(frame, ends[0].x, ends[1].x, work)?.is_eq()
        || Carrier::minor_arc_pole(frame, ends, work)? != Some(site.y)
    {
        return Ok(None);
    }
    let reversed = original[0].x > original[1].x;
    let (edge, t) = if reversed {
        let edge = [original[1], original[0]];
        let Some(carrier) = Carrier::in_frame(frame, edge, work)? else {
            return Ok(None);
        };
        let Visit::Witness(t) = carrier.visit(grid, site, work)? else {
            return Ok(None);
        };
        (edge, t)
    } else {
        (original, t)
    };
    if !(0. < t && t < 1.) {
        return Ok(None);
    }
    let Some(fraction) = angular_fraction(edge_extent(frame, edge, work)?, t) else {
        return Ok(None);
    };
    let clock = ExactRational::from_f64(if reversed { 1. - fraction } else { fraction });
    let Some(events) = bind_line_word(
        frame,
        ends,
        &[(site, t)],
        &[(site, clock)],
        None,
        &[site],
        work,
    )?
    else {
        return Ok(None);
    };
    Ok(matches!(
        marked_word_contact(&events, &[site], work)?,
        MarkedWord::Clean
    )
    .then_some(events))
}

/// A field receipt belongs to an original edge and a physical literal, not
/// to one of the candidate fragments exposing that edge at the literal.
type SourceSiteClocks = BTreeMap<(usize, crate::geometry::PointKey), ExactRational>;

/// Combine independent field receipts. Only exact disagreement about the
/// same original edge at the same physical site blocks the candidate.
fn merge_source_site_clocks(
    base: &SourceSiteClocks,
    additional: &mut SourceSiteClocks,
    work: &mut impl Work,
) -> Result<bool> {
    for (&key, clock) in base {
        charge_lookup(additional.len(), work)?;
        match additional.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => {
                if !entry.get().try_cmp_with_work(clock, work)?.is_eq() {
                    return Ok(false);
                }
            },
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(clock.try_clone_with_work(work)?);
            },
        }
    }
    Ok(true)
}

/// Resolve field overrides against the accepted links, not temporary planner
/// indices: an adjacent interval may have been split during exact retry.
fn bind_joint_run_donors(
    mut events: OriginalEvents,
    donors: &SourceSiteClocks,
    work: &mut impl Work,
) -> Result<OriginalEvents> {
    if donors.is_empty() {
        return Ok(events);
    }
    let mut clocks = BTreeMap::new();
    let drawing = events.routed_view().expect("accepted joint drawing");
    for (id, (link, word)) in drawing
        .links()
        .iter()
        .zip(drawing.graph().words())
        .enumerate()
    {
        for &node in word.visits() {
            charge_lookup(donors.len(), work)?;
            let Some(Ok([x, y])) = drawing.graph().routed_xy(node) else {
                // Only a certified literal can carry a field receipt.
                continue;
            };
            let key = crate::geometry::PointKey::new(Point::new_raw_xy(x, y));
            if let Some(clock) = donors.get(&(link.source, key)) {
                charge_lookup(clocks.len(), work)?;
                clocks.insert((node, id), clock.try_clone_with_work(work)?);
            }
        }
    }
    events.retain_field_clocks(clocks);
    Ok(events)
}

fn clone_links(links: &[RoutedLink], work: &mut impl Work) -> Result<Vec<RoutedLink>> {
    work.charge_product_into_error(links.len(), 1)?;
    links.iter().map(|link| clone_link(link, work)).collect()
}

fn clone_link(link: &RoutedLink, work: &mut impl Work) -> Result<RoutedLink> {
    let [start, end] = &link.parameters;
    Ok(RoutedLink {
        source: link.source,
        points: link.points,
        stations: link.stations.clone(),
        parameters: [
            start.try_clone_with_work(work)?,
            end.try_clone_with_work(work)?,
        ],
    })
}

/// One insertion in a directed original occurrence. The clock is the exact
/// binary64 value used to construct the routed angular parameter, not a
/// coordinate, component ordinal in a clipped window, or rounded wall clock.
struct JointEdit {
    index: usize,
    site: Point,
    clock: f64,
    station: SourceStation,
}

/// An admitted planner step and the earlier step to which its indices refer.
struct JointPath {
    parent: Option<usize>,
    edits: JointBatch<JointChoice>,
}

/// Append-only edit history shared by classification, retraction and replay.
#[derive(Default)]
struct JointPaths(Vec<JointPath>);

impl JointPaths {
    /// Retain the accepted step and issue its operation-local number.
    fn append(&mut self, path: JointPath) -> usize {
        let id = self.0.len();
        self.0.push(path);
        id
    }

    /// Visit the retained parent chain in newest-first order without copying edits.
    #[expect(
        clippy::indexing_slicing,
        reason = "path numbers and parent links are issued by this append-only history"
    )]
    fn lineage(&self, head: Option<usize>) -> impl Iterator<Item = &JointPath> {
        let mut next = head;
        std::iter::from_fn(move || {
            let step = &self.0[next?];
            next = step.parent;
            Some(step)
        })
    }
}

/// One reversible planner step. A shared split is applied in descending
/// link order, then undone in reverse, so all indices refer to the same
/// pre-edit drawing. The singleton path allocates no companion storage.
struct JointBatch<T> {
    first: T,
    rest: Vec<T>,
}

impl<T> JointBatch<T> {
    fn iter(&self) -> impl DoubleEndedIterator<Item = &T> {
        std::iter::once(&self.first).chain(&self.rest)
    }
}

/// One proposed insertion and its canonical replay key.
struct JointChoice {
    edit: JointEdit,
    source: usize,
    position: usize,
}

type ChoiceWord = Vec<(usize, usize, [u64; 2])>;

/// Retry state at one live drawing, including any forced original turns.
struct JointFrame<'a> {
    path: Option<usize>,
    breadth: JointBreadth,
    /// In a forced turn, the remaining source roster after this one. An
    /// empty tail still denotes a forced turn, not ordinary conflict search.
    after_turn: Option<&'a [usize]>,
    conflicts: Vec<LinkConflict>,
    pending: RetryFrontier<(usize, JointVisitCursor)>,
}

/// A projected field clock can nominate a split only strictly inside its link.
/// Compare the lower bound first, since the comparison itself consumes work.
fn projected_clock_is_inside(
    [lower, upper]: &[ExactRational; 2],
    clock: &ExactRational,
    work: &mut impl Work,
) -> Result<bool> {
    Ok(lower.try_cmp_with_work(clock, work)?.is_lt()
        && clock.try_cmp_with_work(upper, work)?.is_lt())
}

/// The same exact gate applies to newly nominated and retained wall visits.
/// The rounded field projection is not used to order the sublink.
fn exact_edit_is_inside(
    [lower, upper]: [&SourceStation; 2],
    station: &ExactStation,
    original: &OriginalEvents,
    carrier: &Carrier,
    work: &mut impl Work,
) -> Result<bool> {
    Ok(lower
        .compare_wall(station, original, carrier, work)?
        .is_lt()
        && upper
            .compare_wall(station, original, carrier, work)?
            .is_gt())
}

/// Axis supporting a common subdivision of independently forced occurrences.
#[derive(Clone, Copy)]
enum SharedAxis {
    Meridian(f64),
    Equator,
}

impl SharedAxis {
    const fn along(self, point: Point) -> f64 {
        match self {
            Self::Meridian(_) => point.y,
            Self::Equator => point.x,
        }
    }

    fn contains(self, point: Point) -> bool {
        match self {
            Self::Meridian(x) => same_topological_coordinate(point.x, x),
            Self::Equator => point.y == 0.,
        }
    }
}

/// Certify one occurrence, then retain its source stations at the supplied
/// interior knots in original traversal order.
fn subdivide_shared_link(
    axis: SharedAxis,
    original: &OriginalEvents,
    grid: &Lattice,
    carrier: &Carrier,
    mut link: RoutedLink,
    knots: impl IntoIterator<Item = Point>,
    work: &mut impl Work,
) -> Result<Option<Vec<RoutedLink>>> {
    let supported = match axis {
        SharedAxis::Meridian(_) => carrier.fixed_meridian_support(grid, link.points, work)?,
        SharedAxis::Equator => {
            let mut pins = link.points;
            if pins[0].x > pins[1].x {
                pins.reverse();
            }
            carrier.forces_equatorial_span(grid, pins, work)?
        },
    };
    if !supported {
        return Ok(None);
    }
    let mut children = Vec::new();
    for site in knots {
        work.charge_into_error(1)?;
        let [a, b] = link.points;
        let [a, b] = [a, b].map(|p| axis.along(p));
        let k = axis.along(site);
        if !(axis.contains(site) && a.min(b) < k && k < a.max(b)) {
            return Ok(None);
        }
        let [Some(lo), Some(hi)] = link.stations.each_ref().map(Option::as_ref) else {
            return Ok(None);
        };
        let bounds = [lo.limit(original), hi.limit(original)];
        let Some(station) = (match axis {
            SharedAxis::Meridian(_) => carrier.meridian_knot_sample(grid, site, bounds, work)?,
            SharedAxis::Equator => carrier.equatorial_knot_sample(grid, site, bounds, work)?,
        }) else {
            return Ok(None);
        };
        let clock = ExactRational::from_f64(station.fraction);
        if !projected_clock_is_inside(&link.parameters, &clock, work)? {
            return Ok(None);
        }
        let [left, right] = split_replacements(
            &link,
            &JointEdit {
                index: 0,
                site,
                clock: station.fraction,
                station: SourceStation::Wall(station),
            },
            work,
        )?;
        children.push(left);
        link = right;
    }
    work.charge_into_error(1)?;
    children.push(link);
    Ok(Some(children))
}

/// Partition a proposed common axis at the union of its original occurrences'
/// mandatory knots. Each child retains its source ID and directed stations;
/// the native reviewer must still compare its complete owner and face word.
fn subdivide_shared_axis(
    axis: SharedAxis,
    original: &OriginalEvents,
    grid: &Lattice,
    links: Vec<(RoutedLink, &Carrier)>,
    work: &mut impl Work,
) -> Result<Option<Vec<RoutedLink>>> {
    work.charge_product_into_error(links.len(), 2)?;
    // Each admitted nonzero-sized link contributes at most two ends.
    let mut knots = Vec::with_capacity(links.len().wrapping_mul(2));
    for (link, _) in &links {
        for site in link.points {
            if !axis.contains(site) || !grid.ordinary_area_pin(site) {
                return Ok(None);
            }
            knots.push(site);
        }
    }
    try_sort_by_with_work(&mut knots, work, |a, b, _| {
        Ok(axis.along(*a).total_cmp(&axis.along(*b)))
    })?;
    work.charge_product_into_error(knots.len(), 1)?;
    knots.dedup_by(|a, b| same_topological_coordinate(axis.along(*a), axis.along(*b)));
    let mut children = Vec::new();
    for (link, carrier) in links {
        charge_lookup(knots.len(), work)?;
        charge_lookup(knots.len(), work)?;
        let [a, b] = link.points.map(|site| axis.along(site));
        let lo = knots.partition_point(|site| axis.along(*site) <= a.min(b));
        let hi = knots.partition_point(|site| axis.along(*site) < a.max(b));
        let Some(stations) = knots.get(lo..hi) else {
            return Ok(None);
        };
        let stations = stations.iter().copied();
        let split = if a < b {
            subdivide_shared_link(axis, original, grid, carrier, link, stations, work)?
        } else {
            subdivide_shared_link(axis, original, grid, carrier, link, stations.rev(), work)?
        };
        let Some(split) = split else {
            return Ok(None);
        };
        children.extend(split);
    }
    Ok(Some(children))
}

/// An ID is stable within one operation, not across allocations. Compare
/// within the original occurrence and literal; other buckets cannot yield
/// an equivalent edit. Equality is exact original ray order, even when
/// one nomination was a rational probe and the other a retained wall ray.
#[derive(Default)]
struct ChoicePositions {
    by_literal: BTreeMap<(usize, crate::geometry::PointKey), Vec<(usize, SourceStation)>>,
    next: usize,
}

impl ChoicePositions {
    /// Intern the original occurrence's exact ray order within one literal bucket.
    #[expect(
        clippy::indexing_slicing,
        reason = "the match index refers to this unchanged choice bucket"
    )]
    fn intern(
        &mut self,
        source: usize,
        site: Point,
        station: &SourceStation,
        carrier: &Carrier,
        work: &mut impl Work,
    ) -> Result<usize> {
        use SourceStation::{Event, Probe, Wall};
        charge_lookup(self.by_literal.len(), work)?;
        let items = self
            .by_literal
            .entry((source, crate::geometry::PointKey::new(site)))
            .or_default();
        let location = try_binary_location_by(items, |(_, prior)| {
            work.charge_into_error(1)?;
            match (prior, station) {
                (Probe(a), Probe(b)) => Ok(a.partial_cmp(b).expect("finite projective probe")),
                (Wall(a), Wall(b)) => carrier.wall_to_wall(a, b, work),
                (Wall(a), Probe(b)) => carrier.wall_to_probe(a, *b, work),
                (Probe(a), Wall(b)) => Ok(carrier.wall_to_probe(b, *a, work)?.reverse()),
                (Event(_), _) | (_, Event(_)) => {
                    unreachable!("stored events are not optional edits")
                },
            }
        })?;
        let lo = match location {
            Ok(index) => return Ok(items[index].0),
            Err(insertion) => insertion,
        };
        // The suffix plus its new entry have representable lengths here.
        work.charge_product_into_error(items.len().wrapping_sub(lo).wrapping_add(1), 1)?;
        let id = self.next;
        self.next = id.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        items.insert(lo, (id, station.clone()));
        Ok(id)
    }
}

/// Exact replay is redundant only if the operation-fixed inputs and every
/// inserted site/clock in their directed occurrences match. Splits commute
/// in that case, including all later clocks, native participation and fields.
/// Distinct witnesses, even within an unsettled visit component, are not
/// identified. Strictly ordered clocks and finite literal/witness alphabets
/// bound these represented words; this does not prove all visits represented.
fn choice_word(path: &JointPath, paths: &JointPaths, work: &mut impl Work) -> Result<ChoiceWord> {
    let mut word = Vec::new();
    for path in std::iter::once(path).chain(paths.lineage(path.parent)) {
        for choice in path.edits.iter() {
            work.charge_into_error(1)?;
            word.push((choice.source, choice.position, [
                choice.edit.site.x.to_bits(),
                choice.edit.site.y.to_bits(),
            ]));
        }
    }
    try_sort_by_with_work(&mut word, work, |a, b, _| Ok(a.cmp(b)))?;
    Ok(word)
}

/// Admitted routed link in the current search word, before any later edit.
#[expect(
    clippy::indexing_slicing,
    reason = "focused proposals and conflict links use the same current routed word"
)]
const fn routed_link(links: &[RoutedLink], index: usize) -> &RoutedLink {
    &links[index]
}

/// Original directed carrier whose source ID was retained on a routed link.
#[expect(
    clippy::indexing_slicing,
    reason = "routed links retain source ordinals from this carrier inventory"
)]
const fn routed_carrier(carriers: &[Carrier], source: usize) -> &Carrier {
    &carriers[source]
}

/// Prepared source carriers and their lazily commissioned angular extents.
/// A routed link's source ordinal addresses both; its direction never comes
/// from a second endpoint list or from the candidate drawing.
struct RetryCarriers<'a> {
    frame: GeographicFrame,
    carriers: &'a [Carrier],
    extents: Vec<Option<DirectedExtent>>,
}

impl<'a> RetryCarriers<'a> {
    fn new(frame: GeographicFrame, carriers: &'a [Carrier]) -> Self {
        Self {
            frame,
            carriers,
            extents: vec![None; carriers.len()],
        }
    }

    const fn carrier(&self, source: usize) -> &'a Carrier {
        routed_carrier(self.carriers, source)
    }

    /// Charge original-arc preparation only on the first admitted proposal.
    #[expect(
        clippy::indexing_slicing,
        reason = "both extent slots and carrier endpoints follow the same original-source order"
    )]
    fn prepare_extent(&mut self, source: usize, work: &mut impl Work) -> Result<DirectedExtent> {
        let slot = &mut self.extents[source];
        if let Some(extent) = *slot {
            return Ok(extent);
        }
        let extent = edge_extent(self.frame, self.carriers[source].source_endpoints(), work)?;
        *slot = Some(extent);
        Ok(extent)
    }

    /// Consume a witness only after its source extent was prepared for the cursor.
    #[expect(
        clippy::indexing_slicing,
        reason = "cursor source ordinals address this same carrier bank"
    )]
    fn prepared_extent(&self, source: usize) -> DirectedExtent {
        self.extents[source].expect("the cursor prepared its source extent")
    }
}

/// Find the first live link of an original source in the ordered route.
/// The insertion position alone may instead refer to the following source.
fn first_source_link<'a>(
    links: &'a [RoutedLink],
    source: usize,
    work: &mut impl Work,
) -> Result<Option<(usize, &'a RoutedLink)>> {
    charge_lookup(links.len(), work)?;
    let index = links.partition_point(|link| link.source < source);
    Ok(links
        .get(index)
        .filter(|link| link.source == source)
        .map(|link| (index, link)))
}

/// Supply the same directed visit cursor used for conflict splits. Its
/// siblings stay live on the planner stack, even if native admission rejects
/// the whole drawing with no editable interior link.
fn turn_alternatives(
    grid: &Lattice,
    geometry: &mut RetryCarriers<'_>,
    links: &[RoutedLink],
    source: usize,
    work: &mut impl Work,
) -> Result<RetryFrontier<(usize, JointVisitCursor)>> {
    let mut pending = RetryFrontier::new();
    let carrier = geometry.carrier(source);
    let Some((index, link)) = first_source_link(links, source, work)? else {
        return Ok(pending);
    };
    let [start, _] = link.points;
    if carrier.wraps() || geometry.frame.is_literal_seam(start.x) {
        return Ok(pending);
    }
    geometry.prepare_extent(source, work)?;
    let midpoint = grid.snap(carrier.midpoint_proposal()?, work)?;
    pending.push(
        (index, JointVisitCursor {
            sites: [Some(midpoint), None, None, None].into_iter(),
            active: None,
            exact_pending: None,
            exact_deferred: std::collections::VecDeque::new(),
            clock: [0., 1.],
            lazy: Some(LazySites::Seed(midpoint)),
            seen: BTreeSet::new(),
        }),
        work,
    )?;
    Ok(pending)
}

enum JointSearch<T> {
    Found(T, usize),
    /// Exact coverage of a sole mutable interval found no third physical
    /// site. The selector still owns the mandatory-end obstruction.
    CoveredNoSplit,
    /// An interval factory or exact fibre lacked proof.
    Unsupported,
    /// A candidate was declined without a certified repair domain.
    Unlocated,
    /// Located alternatives drained without whole-operation coverage.
    Unproved,
}

#[derive(PartialEq, Eq)]
enum RootInterval {
    Unproved,
    HasProposal,
    CoveredNoSplit,
}

/// Admitted native support that constrains which witnesses a joint repair may use.
#[derive(Clone, Copy)]
enum JointSupport<'a> {
    /// Preserve already realized shared line spans on the original carriers.
    Lines(&'a SharedSpans),
    /// Ring repairs need original event clocks and must respect reserved literals.
    Rings {
        /// Reuse earlier exact atom admission when the candidate provides it.
        shared_atoms: Option<&'a SharedRouteAtoms>,
        /// Literal sites already owned by original events.
        reserved_sites: &'a BTreeMap<crate::geometry::PointKey, usize>,
    },
}

/// Explore strict fast descendants with the existing reversible drawing.
/// Suspend their unvisited literal domains rather than replaying the fast
/// tree. A located non-progressing child remains a real fast continuation;
/// unlocated or failed ownership proofs still cannot authorize expansion.
fn repair_joint_links<T, W: Work>(
    frame: GeographicFrame,
    grid: &Lattice,
    carriers: &[Carrier],
    initial: &[RoutedLink],
    original: &OriginalEvents,
    conflicts: &[LinkConflict],
    turns: &[usize],
    support: JointSupport<'_>,
    mut review_drawing: impl FnMut(
        &[RoutedLink],
        &mut W,
    ) -> Result<std::result::Result<T, Participation>>,
    work: &mut W,
) -> Result<JointSearch<T>> {
    work.charge_product_into_error(carriers.len(), 1)?;
    let built;
    let no_shared_spans = SharedSpans::new();
    let (shared, expected_spans, reserved_sites) = match support {
        JointSupport::Lines(expected_spans) => {
            built = SharedRouteAtoms::default();
            (&built, expected_spans, None)
        },
        JointSupport::Rings {
            shared_atoms,
            reserved_sites,
        } => {
            let atoms = if let Some(atoms) = shared_atoms {
                atoms
            } else {
                built = SharedRouteAtoms::new(original, work)?;
                &built
            };
            (atoms, &no_shared_spans, Some(reserved_sites))
        },
    };
    let mut geometry = RetryCarriers::new(frame, carriers);
    let mut links = clone_links(initial, work)?;
    work.charge_product_into_error(conflicts.len(), 1)?;
    let mut conflicts = conflicts.to_vec();
    let initial_turn = turns.split_first();
    let pending = if let Some((&source, _)) = initial_turn {
        turn_alternatives(grid, &mut geometry, &links, source, work)?
    } else {
        joint_alternatives(
            grid,
            &mut geometry,
            &links,
            &mut conflicts,
            expected_spans,
            JointBreadth::Fast,
            work,
        )?
    };
    let mut current = JointFrame {
        path: None,
        breadth: JointBreadth::Fast,
        after_turn: initial_turn.map(|(_, tail)| tail),
        conflicts,
        pending,
    };
    let mut parents: Vec<(JointUndo, JointFrame<'_>)> = Vec::new();
    let mut paths = JointPaths::default();
    let mut searched: BTreeSet<ChoiceWord> = BTreeSet::new();
    let mut choices = ChoicePositions::default();
    let mut coupled = std::collections::VecDeque::new();
    let mut domains = std::collections::VecDeque::new();
    let mut exact_domains = std::collections::VecDeque::new();
    let single_root = initial.len() == 1
        && matches!(current.conflicts.as_slice(), [LinkConflict { link: 0, .. }])
        && turns.is_empty()
        && expected_spans.is_empty()
        && reserved_sites.is_none();
    let mut root = RootInterval::Unproved;
    let mut unsupported = false;
    let mut unlocated = false;
    loop {
        let lazy = !matches!(current.breadth, JointBreadth::Fast);
        let root_frame = single_root && current.path.is_none();
        let next = current.pending.resolve(
            work,
            |(index, cursor), work| {
                let link = routed_link(&links, *index);
                let limits = match &link.stations {
                    [Some(lo), Some(hi)] => Some([lo.limit(original), hi.limit(original)]),
                    _ => None,
                };
                Ok(
                    match cursor.step(
                        grid,
                        geometry.carrier(link.source),
                        link.points,
                        limits,
                        reserved_sites,
                        work,
                    )? {
                        JointVisitStep::Proposal(site, visit) => {
                            if root_frame && matches!(visit, Visit::Exact(_) | Visit::Witness(_)) {
                                root = RootInterval::HasProposal;
                            }
                            CursorStep::Proposal((site, visit))
                        },
                        JointVisitStep::Yield => CursorStep::Yield,
                        JointVisitStep::Drain(drain) => {
                            match drain {
                                IntervalDrain::Complete
                                    if root_frame && root == RootInterval::Unproved =>
                                {
                                    root = RootInterval::CoveredNoSplit;
                                },
                                IntervalDrain::Unsupported => unsupported = true,
                                IntervalDrain::NominationOnly | IntervalDrain::Complete => {},
                            }
                            CursorStep::Drained
                        },
                    },
                )
            },
            |(index, _)| *index,
            |proposal, _, _| Ok(Review::Accept(proposal)),
        )?;
        let Some((index, (site, witness))) = next else {
            if current.after_turn.is_none() {
                match current.breadth {
                    JointBreadth::Fast => {
                        work.charge_into_error(1)?;
                        domains.push_back((current.path, current.conflicts));
                    },
                    JointBreadth::SlotsOnly => {
                        work.charge_into_error(1)?;
                        exact_domains.push_back((current.path, current.conflicts));
                    },
                    JointBreadth::ExactSlots => {},
                }
            }
            if let Some((undo, parent)) = parents.pop() {
                undo.restore(&mut links, work)?;
                #[cfg(test)]
                JOINT_RETRACTIONS.with(|count| count.set(count.get().wrapping_add(1)));
                current = parent;
                continue;
            }
            let (next, breadth) = if let Some(branch) = coupled.pop_front() {
                (branch, JointBreadth::Fast)
            } else if let Some(branch) = domains.pop_front() {
                (branch, JointBreadth::SlotsOnly)
            } else if let Some(branch) = exact_domains.pop_front() {
                (branch, JointBreadth::ExactSlots)
            } else {
                return Ok(if unlocated {
                    JointSearch::Unlocated
                } else if unsupported {
                    JointSearch::Unsupported
                } else if root == RootInterval::CoveredNoSplit {
                    JointSearch::CoveredNoSplit
                } else {
                    JointSearch::Unproved
                });
            };
            let (path, mut conflicts) = next;
            links = clone_links(initial, work)?;
            let mut replay = Vec::new();
            for entry in paths.lineage(path) {
                work.charge_into_error(1)?;
                replay.push(&entry.edits);
            }
            for edit in replay.into_iter().rev() {
                edit.apply(&mut links, work)?;
            }
            let pending = joint_alternatives(
                grid,
                &mut geometry,
                &links,
                &mut conflicts,
                expected_spans,
                breadth,
                work,
            )?;
            current = JointFrame {
                path,
                breadth,
                after_turn: None,
                conflicts,
                pending,
            };
            continue;
        };
        let link = routed_link(&links, index);
        let source = link.source;
        let carrier = geometry.carrier(source);
        let [a, b] = link.points;
        let (clock, station, proved_order) = match witness {
            Visit::Witness(witness)
                if reserved_sites.is_none()
                    && super::grid_cells::native_window_axes(frame)
                    && !link
                        .stations
                        .iter()
                        .flatten()
                        .any(|p| matches!(p, SourceStation::Wall(_))) =>
            {
                let Some(clock) = angular_fraction(geometry.prepared_extent(source), witness)
                else {
                    continue;
                };
                (clock, SourceStation::Probe(witness), false)
            },
            hit @ (Visit::Exact(_) | Visit::Witness(_)) => {
                let [Some(lower), Some(upper)] = &link.stations else {
                    continue;
                };
                let station = match hit {
                    Visit::Exact(station) => station,
                    Visit::Witness(t) => {
                        let Some(fraction) = angular_fraction(geometry.prepared_extent(source), t)
                        else {
                            continue;
                        };
                        carrier.exact_probe(t, fraction, work)?
                    },
                    Visit::Excluded | Visit::Unresolved => unreachable!(),
                };
                if !exact_edit_is_inside([lower, upper], &station, original, carrier, work)? {
                    continue;
                }
                (station.fraction, SourceStation::Wall(station), true)
            },
            Visit::Unresolved
                if link
                    .stations
                    .iter()
                    .flatten()
                    .any(|p| matches!(p, SourceStation::Wall(_))) =>
            {
                let [Some(lower), Some(upper)] = &link.stations else {
                    continue;
                };
                let Visit::Exact(station) = carrier.exact_visit_between(
                    grid,
                    site,
                    [lower.limit(original), upper.limit(original)],
                    work,
                )?
                else {
                    continue;
                };
                if !exact_edit_is_inside([lower, upper], &station, original, carrier, work)? {
                    continue;
                }
                (station.fraction, SourceStation::Wall(station), true)
            },
            Visit::Excluded | Visit::Unresolved => continue,
        };
        if proved_order && !(clock.is_finite() && 0. < clock && clock < 1.) {
            continue;
        }
        let site = if frame.is_literal_seam(site.x) {
            // Optional seam knots may only split an existing wrapped link
            // between opposite open sheets. The witness still comes from
            // the nominated signed cell, not from the mathematical cut.
            if !carrier.wraps()
                || frame.is_literal_seam(a.x)
                || frame.is_literal_seam(b.x)
                || !longitude_half_turn_order(frame, a.x, b.x, work)?.is_gt()
            {
                continue;
            }
            let Some(canonical) = canonical_seam_site(frame, grid, site, work)? else {
                continue;
            };
            canonical
        } else {
            site
        };
        let parameter = ExactRational::from_f64(clock);
        if (!proved_order && !projected_clock_is_inside(&link.parameters, &parameter, work)?)
            || !carrier.admits_link([a, site], work)?
            || !carrier.admits_link([site, b], work)?
        {
            continue;
        }
        let edit = JointEdit {
            index,
            site,
            clock,
            station,
        };
        let Some(companions) = shared.companions(&edit, &links, original, carriers, work)? else {
            continue;
        };
        let mut record = |edit: JointEdit, work: &mut W| -> Result<JointChoice> {
            let source = routed_link(&links, edit.index).source;
            let position = choices.intern(
                source,
                edit.site,
                &edit.station,
                geometry.carrier(source),
                work,
            )?;
            Ok(JointChoice {
                edit,
                source,
                position,
            })
        };
        let mut first = record(edit, work)?;
        let mut rest = Vec::with_capacity(companions.len());
        for edit in companions {
            let mut choice = record(edit, work)?;
            if choice.edit.index > first.edit.index {
                std::mem::swap(&mut first, &mut choice);
            }
            rest.push(choice);
        }
        try_sort_by_with_work(&mut rest, work, |a, b, _| {
            Ok(b.edit.index.cmp(&a.edit.index))
        })?;
        let path = JointPath {
            parent: current.path,
            edits: JointBatch { first, rest },
        };
        let key = choice_word(&path, &paths, work)?;
        // At most one term per usize bit, plus the root comparison.
        let tiers = (searched.len().bit_width() as usize).wrapping_add(1);
        let comparisons = tiers.wrapping_mul(16);
        work.charge_product_into_error(key.len(), comparisons)?;
        let depth = key.len();
        if !searched.insert(key) {
            continue;
        }
        let undo = path.edits.apply(&mut links, work)?;
        if let Some((&source, tail)) = current.after_turn.and_then(<[_]>::split_first) {
            let pending = turn_alternatives(grid, &mut geometry, &links, source, work)?;
            work.charge_into_error(1)?;
            let id = Some(paths.append(path));
            parents.push((undo, current));
            current = JointFrame {
                path: id,
                breadth: JointBreadth::Fast,
                after_turn: Some(tail),
                conflicts: Vec::new(),
                pending,
            };
            continue;
        }
        let review = match review_link_branches(frame, carriers, &links, work)? {
            Participation::Accepted => match review_drawing(&links, work)? {
                Ok(selected) => return Ok(JointSearch::Found(selected, depth)),
                Err(review) => review,
            },
            branch_review @ (Participation::Located(_) | Participation::Unresolved) => {
                branch_review
            },
        };
        match review {
            Participation::Located(mut remaining) => {
                let strict = current.after_turn.is_some()
                    || retains_only_prior_conflicts(
                        &path.edits,
                        &current.conflicts,
                        &remaining,
                        work,
                    )?;
                work.charge_into_error(1)?;
                let id = Some(paths.append(path));
                if strict || lazy {
                    let pending = joint_alternatives(
                        grid,
                        &mut geometry,
                        &links,
                        &mut remaining,
                        expected_spans,
                        JointBreadth::Fast,
                        work,
                    )?;
                    parents.push((undo, current));
                    current = JointFrame {
                        path: id,
                        breadth: JointBreadth::Fast,
                        after_turn: None,
                        conflicts: remaining,
                        pending,
                    };
                } else {
                    coupled.push_back((id, remaining));
                    undo.restore(&mut links, work)?;
                }
            },
            Participation::Unresolved | Participation::Accepted => {
                unlocated = true;
                undo.restore(&mut links, work)?;
            },
        }
    }
}

#[derive(Clone, Copy)]
enum JointBreadth {
    Fast,
    SlotsOnly,
    ExactSlots,
}

/// Review the current word, including replayed links, before letting the
/// native noder interpret its branches. Polar source sublinks were proved
/// when bound and the ordinary split cursor cannot edit them.
fn review_link_branches(
    frame: GeographicFrame,
    carriers: &[Carrier],
    links: &[RoutedLink],
    work: &mut impl Work,
) -> Result<Participation> {
    let mut branch_conflicts = Vec::new();
    for (index, link) in links.iter().enumerate() {
        work.charge_into_error(1)?;
        let carrier = routed_carrier(carriers, link.source);
        let [a, b] = link.points;
        if carrier.pole_end().is_some()
            || carrier.through_pole().is_some()
            || crate::geometry::same_point(a, b)
            || carrier.admits_link([a, b], work)?
        {
            continue;
        }
        if !longitude_half_turn_order(frame, a.x, b.x, work)?.is_eq() {
            return Ok(Participation::Unresolved);
        }
        // A real fold can focus proposals near its apex without becoming
        // an event, owner, or required output station. Antipodes have no apex.
        let site = Carrier::minor_arc_pole(frame, [a, b], work)?.map(|y| Point::new_raw_xy(0., y));
        work.charge_into_error(1)?;
        branch_conflicts.push(LinkConflict { link: index, site });
    }
    Ok(if branch_conflicts.is_empty() {
        Participation::Accepted
    } else {
        Participation::Located(branch_conflicts)
    })
}

/// Keep strict progress as a scheduling preference, never an admission test.
fn retains_only_prior_conflicts(
    edits: &JointBatch<JointChoice>,
    before: &[LinkConflict],
    remaining: &[LinkConflict],
    work: &mut impl Work,
) -> Result<bool> {
    if remaining.len() >= before.len() {
        return Ok(false);
    }
    for &LinkConflict {
        link: new_link,
        site,
    } in remaining
    {
        let mut previous = new_link;
        for choice in edits.iter().rev() {
            work.charge_into_error(1)?;
            let index = choice.edit.index;
            if let Some(offset) = previous.checked_sub(index) {
                if offset <= 1 {
                    return Ok(false);
                }
                previous = previous.wrapping_sub(1);
            }
        }
        let mut known = false;
        for &LinkConflict {
            link: old_link,
            site: old_site,
        } in before
        {
            work.charge_into_error(1)?;
            if previous == old_link
                && match (site, old_site) {
                    (Some(a), Some(b)) => crate::geometry::same_point(a, b),
                    (None, None) => true,
                    _ => false,
                }
            {
                known = true;
                break;
            }
        }
        if !known {
            return Ok(false);
        }
    }
    Ok(true)
}

fn joint_alternatives(
    grid: &Lattice,
    geometry: &mut RetryCarriers<'_>,
    links: &[RoutedLink],
    conflicts: &mut [LinkConflict],
    expected_spans: &SharedSpans,
    breadth: JointBreadth,
    work: &mut impl Work,
) -> Result<RetryFrontier<(usize, JointVisitCursor)>> {
    let frame = geometry.frame;
    let mut pending = RetryFrontier::new();
    // Geometry, not source ordinal or direction, chooses which editable
    // link gets the first turn when both could remove the same conflict.
    let xy = |a: Point, b: Point| a.x.total_cmp(&b.x).then_with(|| a.y.total_cmp(&b.y));
    let ordered = |[a, b]: [Point; 2]| if xy(a, b).is_gt() { [b, a] } else { [a, b] };
    try_sort_by_with_work(conflicts, work, |a, b, _| {
        let [a0, a1] = ordered(routed_link(links, a.link).points);
        let [b0, b1] = ordered(routed_link(links, b.link).points);
        let focus = match (a.site, b.site) {
            (Some(a), Some(b)) => xy(a, b),
            (None, None) => std::cmp::Ordering::Equal,
            (None, _) => std::cmp::Ordering::Greater,
            (_, None) => std::cmp::Ordering::Less,
        };
        Ok(focus.then_with(|| xy(a0, b0)).then_with(|| xy(a1, b1)))
    })?;
    for &LinkConflict { link: index, site } in conflicts.iter() {
        let link = routed_link(links, index);
        let carrier = geometry.carrier(link.source);
        // A closed-sheet endpoint can retain its adjacent germ through a
        // nonseam knot. Interior wraps use the source clock and signed
        // visit windows; a seam meridian needs its own detour domain.
        if carrier.pole_end().is_some()
            || carrier.through_pole().is_some()
            || link
                .points
                .iter()
                .all(|p| frame.is_literal_seam(p.x) || grid.frame_pole(*p))
        {
            continue;
        }
        // For a single full original occurrence, a forced equatorial
        // subdivision cannot change the rejected native contact. This is a
        // geometric certificate, not exhaustion of the rounded slot walk.
        if matches!(breadth, JointBreadth::ExactSlots)
            && carrier.fixed_equatorial_support(grid, link.points, work)?
        {
            continue;
        }
        let [a, b] = link.points;
        charge_lookup(expected_spans.len(), work)?;
        if let Some(owners) = expected_spans.get(&span_key(a, b)) {
            charge_lookup(owners.len(), work)?;
            if owners.binary_search(&link.source).is_ok() {
                continue;
            }
        }
        let extent = geometry.prepare_extent(link.source, work)?;
        let midpoint = grid.snap(carrier.midpoint_proposal()?, work)?;
        let [a, b, c] = if let Some(site) = site {
            trial_sites(grid, carrier, site, work)?
        } else {
            [None; 3]
        };
        let clock = projective_nomination(extent, &link.parameters, work)?;
        let fast = if carrier.wraps() && frame.is_literal_seam(midpoint.x) {
            let [left, right] = grid.seam_interior_neighbors(midpoint.y, work)?;
            [
                left,
                right,
                Some(midpoint),
                Some(midpoint.with_xy_raw(-midpoint.x, midpoint.y)),
            ]
        } else {
            [Some(midpoint), a, b, c].map(|p| p.filter(|p| !frame.is_literal_seam(p.x)))
        };
        let (sites, lazy, seen) = match breadth {
            JointBreadth::Fast => (fast, None, BTreeSet::new()),
            JointBreadth::SlotsOnly => {
                let mut seen = BTreeSet::new();
                for site in fast.into_iter().flatten() {
                    // Wrapped seam aliases are deduplicated after exact
                    // binding, not by which signed fast proposal was tried.
                    if !(carrier.wraps() && frame.is_literal_seam(site.x)) {
                        charge_lookup(seen.len(), work)?;
                        seen.insert(crate::geometry::PointKey::new(site));
                    }
                }
                ([None; 4], Some(LazySites::Seed(midpoint)), seen)
            },
            JointBreadth::ExactSlots => (
                [None; 4],
                Some(LazySites::ExactSeed(site.unwrap_or(midpoint))),
                BTreeSet::new(),
            ),
        };
        pending.push(
            (index, JointVisitCursor {
                sites: sites.into_iter(),
                active: None,
                exact_pending: None,
                exact_deferred: std::collections::VecDeque::new(),
                clock,
                lazy,
                seen,
            }),
            work,
        )?;
    }
    Ok(pending)
}

/// In one equator/meridian lift, a shared run's source stations
/// are ordered by one native coordinate. The strictly ordered literal word
/// confines every eligible intermediate knot to that same drawn axis, so
/// each occurrence independently supports the atomic shared link.
fn axis_shared_arcs(
    sources: &SourceCatalog,
    grid: &Lattice,
    edges: &[[Point; 2]],
    ledger: &OccurrenceLedger<'_>,
    original: &OriginalEvents,
    point_sites: &[Point],
    wrapped: bool,
    work: &mut impl Work,
) -> Result<Option<OriginalEvents>> {
    let frame = sources.spherical_frame();
    let half = frame.longitude().half_period();
    let quarter = half / 2.0;
    let words = ledger.edge_words();
    let equator = edges.iter().flatten().all(|point| point.y == 0.0);
    let seam_meridian = edges
        .iter()
        .flatten()
        .all(|point| frame.is_literal_seam(point.x));
    let [[original_axis, _], ..] = edges else {
        return Ok(None);
    };
    let meridian = seam_meridian
        || edges
            .iter()
            .flatten()
            .all(|point| same_topological_coordinate(point.x, original_axis.x));
    // Published seam stations can split the original wrap into closed-sheet
    // arcs. Recognize the same seam-centered span rather than needing a new
    // interior cut or choosing a sheet from the canonical spelling.
    let signed_equator = wrapped
        || (equator
            && edges.iter().flatten().any(|p| frame.is_literal_seam(p.x))
            && edges.iter().flatten().all(|p| p.x.abs() > quarter));
    let signed = signed_equator || seam_meridian;
    if signed_equator {
        // On this open hemisphere, subtraction of the nearest signed seam
        // is exact (Sterbenz); no rounded addition of a turn enters the clock.
        if !equator
            || edges.iter().flatten().any(|p| p.x.abs() <= quarter)
            || !grid.has_signed_seam_slots(0.0, work)?
        {
            return Ok(None);
        }
    } else if !seam_meridian {
        for site in point_sites {
            work.charge_into_error(1)?;
            if frame.is_literal_seam(site.x) {
                return Ok(None);
            }
        }
    }
    if !equator && !meridian {
        if frame != GeographicFrame::crs84() || !point_sites.is_empty() {
            return Ok(None);
        }
        let (&[a, b], [left, right]) = (edges, words) else {
            return Ok(None);
        };
        return off_axis_shared_pair(
            sources.spherical_frame(),
            grid,
            [a, b],
            [left, right],
            original,
            work,
        );
    }
    let coordinate = |p: Point| {
        if signed_equator {
            p.x - half.copysign(p.x)
        } else if equator {
            p.x
        } else {
            p.y
        }
    };
    let Some(stations) = ordered_shared_endpoints(
        frame,
        grid,
        edges,
        words.iter().map(EventWord::ends),
        coordinate,
        signed,
        work,
    )?
    else {
        return Ok(None);
    };
    if equator && stations.iter().any(|&(_, _, site)| site.y != 0.0) {
        return Ok(None);
    }
    if signed_equator && stations.iter().any(|&(_, _, site)| site.x.abs() <= quarter) {
        return Ok(None);
    }
    let [first, .., last] = stations.as_slice() else {
        return Ok(None);
    };
    if equator
        && (coordinate(last.1) - coordinate(first.1) >= half
            || coordinate(last.2) - coordinate(first.2) >= half)
    {
        return Ok(None);
    }
    let n = edges.len();
    work.charge_product_into_error(n, 4)?;
    let source_bounds = edges
        .iter()
        .copied()
        .map(|edge| {
            let [a, b] = edge.map(coordinate);
            [a.min(b), a.max(b)]
        })
        .collect::<Vec<_>>();
    let literal_bounds = words
        .iter()
        .map(|word| {
            word.ends().map(|id| {
                stations
                    .iter()
                    .find(|&&(node, ..)| id == node)
                    .map(|&(_, _, site)| coordinate(site))
                    .expect("settled endpoint station")
            })
        })
        .map(|[a, b]| [a.min(b), a.max(b)])
        .collect::<Vec<_>>();
    let on_axis = |p: Point, origin: Point| {
        if equator {
            same_topological_coordinate(p.y, origin.y)
        } else if seam_meridian {
            frame.is_literal_seam(p.x)
        } else {
            same_topological_coordinate(p.x, origin.x)
        }
    };
    let original_axis = *original_axis;
    let drawn_axis = first.2;
    let site_count = stations
        .len()
        .checked_add(point_sites.len())
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_product_into_error(site_count, 1)?;
    let mut clock_sites = stations
        .iter()
        .map(|&(_, source, site)| (coordinate(source), site))
        .collect::<Vec<_>>();
    // Preserve authored axial clocks when the point created an original
    // contact. A foreign mark can instead use a literal-coordinate witness
    // only if it forward-snaps on the actual source axis and lies inside
    // exactly the promised source intervals.
    // Admission retains the source word order. Keep the work debits for
    // those words and each point's edge membership proof, but borrow the
    // already-inverted original owners rather than rescanning edge words.
    for _ in words {
        work.charge_into_error(1)?;
    }
    for ((record, &site), id) in sources.points.iter().zip(point_sites).zip(ledger.roots()) {
        work.charge_into_error(1)?;
        for _ in words {
            work.charge_into_error(1)?;
        }
        if ledger.owners(id as usize).is_empty() {
            continue;
        }
        let raw = record.point;
        if !on_axis(raw, original_axis) || !on_axis(site, drawn_axis) {
            return Ok(None);
        }
        if let Some(prior) = axial_clock_at(&clock_sites, site, work)? {
            if !same_topological_coordinate(prior, coordinate(raw)) {
                return Ok(None);
            }
        } else {
            work.charge_into_error(1)?;
            clock_sites.push((coordinate(raw), site));
        }
    }
    let membership = |coordinate: f64, ranges: &[[f64; 2]], work: &mut _| -> Result<Owners> {
        Work::charge_product_into_error(work, ranges.len(), 1)?;
        Ok(ranges
            .iter()
            .enumerate()
            .filter_map(|(source, &[lo, hi])| {
                (lo <= coordinate && coordinate <= hi).then_some(source)
            })
            .collect())
    };
    work.charge_product_into_error(point_sites.len(), 1)?;
    let mut masks = Vec::with_capacity(point_sites.len());
    for (&site, id) in point_sites.iter().zip(ledger.roots()) {
        work.charge_into_error(1)?;
        if site.y.abs() >= frame.pole() {
            return Ok(None);
        }
        let mask = if on_axis(site, drawn_axis) {
            membership(coordinate(site), &literal_bounds, work)?
        } else {
            Owners::new()
        };
        if frame != GeographicFrame::crs84()
            && !mask.iter().copied().eq(ledger.distinct_owners(id as usize))
        {
            return Ok(None);
        }
        if !mask.is_empty() && axial_clock_at(&clock_sites, site, work)?.is_none() {
            let along = coordinate(site);
            let witness = if equator {
                original_axis.with_xy_raw(site.x, original_axis.y)
            } else {
                original_axis.with_xy_raw(original_axis.x, along)
            };
            if membership(along, &source_bounds, work)? != mask
                || !crate::geometry::same_point(grid.snap(witness, work)?, site)
            {
                return Ok(None);
            }
            work.charge_into_error(1)?;
            clock_sites.push((along, site));
        }
        masks.push(mask);
    }
    try_sort_by_with_work(&mut clock_sites, work, |a, b, _| Ok(a.0.total_cmp(&b.0)))?;
    for [a, b] in clock_sites.array_windows() {
        work.charge_into_error(1)?;
        if a.0 >= b.0 || coordinate(a.1) >= coordinate(b.1) {
            return Ok(None);
        }
    }
    for &(along, site) in &clock_sites {
        work.charge_into_error(1)?;
        if membership(along, &source_bounds, work)?
            != membership(coordinate(site), &literal_bounds, work)?
        {
            return Ok(None);
        }
    }
    let mut common = SiteOwners::new();
    for &(along, site) in &clock_sites {
        let owners = membership(along, &source_bounds, work)?;
        if owners.len() > 1 {
            charge_lookup(common.len(), work)?;
            common.insert(crate::geometry::PointKey::new(site), owners);
        }
    }
    if common.len() < 2 {
        return Ok(None);
    }
    let mut links = Vec::new();
    for (source, (edge, &[lower, upper])) in edges.iter().copied().zip(&source_bounds).enumerate() {
        let [a, b] = edge.map(coordinate);
        let first = ExactRational::from_f64(a);
        let width = ExactRational::from_f64(b).try_subtract_with_work(&first, work)?;
        if width.is_zero() {
            return Ok(None);
        }
        let mut before: Option<(Point, ExactRational)> = None;
        for &(along, site) in iter_in_direction(clock_sites.iter(), a < b) {
            work.charge_into_error(1)?;
            if !(lower <= along && along <= upper) {
                continue;
            }
            let clock = ExactRational::from_f64(along)
                .try_subtract_with_work(&first, work)?
                .try_quotient_with_work(&width, work)?;
            if let Some((origin, previous)) = before.take() {
                links.push(RoutedLink {
                    source,
                    points: [origin, site],
                    stations: [None, None],
                    parameters: [previous, clock.try_clone_with_work(work)?],
                });
            }
            before = Some((site, clock));
        }
    }
    let events = OriginalEvents::build_routed(sources.spherical_frame(), links, point_sites, work)?;
    Ok(direct_participation(&events, &common, &masks, work)?.then_some(events))
}

/// The complete authored endpoint inventory coalesced by original event ID.
/// Reject a collapsed ordering before computing any original field clocks.
fn ordered_shared_endpoints(
    frame: GeographicFrame,
    grid: &Lattice,
    edges: &[[Point; 2]],
    words: impl IntoIterator<Item = [u32; 2]>,
    coordinate: impl Fn(Point) -> f64,
    signed: bool,
    work: &mut impl Work,
) -> Result<Option<Vec<(u32, Point, Point)>>> {
    work.charge_product_into_error(edges.len(), 2)?;
    let endpoint_count = edges
        .len()
        .checked_mul(2)
        .ok_or(ResourceError::SizeOverflow)?;
    let mut endpoints = Vec::with_capacity(endpoint_count);
    for ([a, b], [first, last]) in edges.iter().copied().zip(words) {
        endpoints.extend([(first, a), (last, b)]);
    }
    try_sort_by_with_work(&mut endpoints, work, |a, b, _| {
        Ok(coordinate(a.1).total_cmp(&coordinate(b.1)))
    })?;
    work.charge_product_into_error(edges.len(), 2)?;
    let mut stations = Vec::with_capacity(endpoint_count);
    for (node, point) in endpoints {
        let mut site = grid.snap(point, work)?;
        if !grid.admits_closed_nonpolar_pin(site) {
            return Ok(None);
        }
        if frame.is_literal_seam(site.x) || frame.is_literal_seam(point.x) {
            if !signed || !same_topological_coordinate(site.x, point.x) {
                return Ok(None);
            }
            let Some(canonical) = canonical_seam_site(frame, grid, site, work)? else {
                return Ok(None);
            };
            site = canonical;
        }
        if let Some(&(last, before, prior)) = stations.last() {
            if node == last {
                if !same_topological_coordinate(coordinate(point), coordinate(before))
                    || !crate::geometry::same_point(site, prior)
                {
                    return Ok(None);
                }
                continue;
            }
            if coordinate(point) <= coordinate(before) || coordinate(site) <= coordinate(prior) {
                return Ok(None);
            }
        }
        stations.push((node, point, site));
    }
    Ok(Some(stations))
}

/// With no foreign marks, an exact common source interval can be carried
/// by both original words. Strict native longitude order excludes overlap
/// outside that interval even when its snapped chord leaves the source plane.
fn off_axis_shared_pair(
    frame: GeographicFrame,
    grid: &Lattice,
    edges: [[Point; 2]; 2],
    words: [&EventWord; 2],
    original: &OriginalEvents,
    work: &mut impl Work,
) -> Result<Option<OriginalEvents>> {
    let Some(sites) = ordered_shared_endpoints(
        frame,
        grid,
        &edges,
        words.map(EventWord::ends),
        |point| point.x,
        false,
        work,
    )?
    else {
        return Ok(None);
    };
    if sites
        .array_windows::<2>()
        .any(|[a, b]| b.2.x - a.2.x >= 180.0)
    {
        return Ok(None);
    }
    work.charge_into_error(8)?;
    let mut links = Vec::with_capacity(6);
    let mut shared = SiteOwners::new();
    for &(id, _, site) in &sites {
        work.charge_into_error(1)?;
        if words.iter().all(|word| word.visits().contains(&id)) {
            shared.insert(crate::geometry::PointKey::new(site), vec![0, 1]);
        }
    }
    if shared.len() != 2 {
        return Ok(None);
    }
    for (source, (word, edge)) in words
        .into_iter()
        .map(EventWord::visits)
        .zip(edges)
        .enumerate()
    {
        let mut previous: Option<(Point, ExactRational)> = None;
        for (ordinal, &id) in word.iter().enumerate() {
            work.charge_into_error(1)?;
            let Some(&(_, _, site)) = sites.iter().find(|&&(node, ..)| node == id) else {
                return Ok(None);
            };
            let clock = if ordinal == 0 {
                ExactRational::zero()
            } else if ordinal == word.len().wrapping_sub(1) {
                ExactRational::one()
            } else {
                let Some(ray) = original
                    .predicates()
                    .fixed_event_nomination(original.direction(id), work)?
                else {
                    return Ok(None);
                };
                projected_field_parameter_with_work(frame, edge, [0.0, 1.0], || Ok(&ray), work)?
            };
            if let Some((before, time)) = previous.take() {
                if !time.try_cmp_with_work(&clock, work)?.is_lt() {
                    return Ok(None);
                }
                links.push(RoutedLink {
                    source,
                    points: [before, site],
                    stations: [None, None],
                    parameters: [time, clock.try_clone_with_work(work)?],
                });
            }
            previous = Some((site, clock));
        }
    }
    let events = OriginalEvents::build_routed(frame, links, &[], work)?;
    Ok(direct_participation(&events, &shared, &[], work)?.then_some(events))
}

fn axial_clock_at(
    sites: &[(f64, Point)],
    site: Point,
    work: &mut impl Work,
) -> Result<Option<f64>> {
    for &(clock, point) in sites {
        work.charge_into_error(1)?;
        if crate::geometry::same_point(point, site) {
            return Ok(Some(clock));
        }
    }
    Ok(None)
}

/// An explicit seam mark uses its original physical incidence and clock, not
/// the clock of a nearby inverse-window visit or the synthetic chart cut.
fn authored_seam_clock(
    frame: GeographicFrame,
    edge: [Point; 2],
    sources: &SourceCatalog,
    images: &[Point],
    site: Point,
    work: &mut impl Work,
) -> Result<Option<ExactRational>> {
    let predicates = Predicates::new()?;
    let [a, b] = [
        predicates.original_with_work(frame, edge[0], work)?,
        predicates.original_with_work(frame, edge[1], work)?,
    ];
    let [a, b] = [&a, &b].map(Direction::Original);
    let mut clock: Option<ExactRational> = None;
    for (root, &image) in sources.points.iter().zip(images) {
        work.charge_into_error(1)?;
        if !crate::geometry::same_point(image, site) {
            continue;
        }
        let raw = predicates.original_with_work(frame, root.point, work)?;
        let ray = Direction::Original(&raw);
        let next = if predicates.same_direction_with_work(a, ray, work)? {
            ExactRational::zero()
        } else if predicates.same_direction_with_work(b, ray, work)? {
            ExactRational::one()
        } else if predicates.on_minor_arc_with_work(a, b, ray, work)? {
            let Some(ray) = predicates.fixed_event_nomination(ray, work)? else {
                return Ok(None);
            };
            projected_field_parameter_with_work(frame, edge, [0., 1.], || Ok(&ray), work)?
        } else {
            return Ok(None);
        };
        if let Some(prior) = &clock
            && !prior.try_cmp_with_work(&next, work)?.is_eq()
        {
            return Ok(None);
        }
        clock = Some(next);
    }
    Ok(clock)
}

/// Bind the original directed clocks for the ordered knots on the single-edge path.
fn finish_selection<M: ChartMetric>(
    sources: SourceCatalog,
    PinnedLine {
        grid,
        carrier,
        ends: [start, end],
        point_sites,
    }: PinnedLine<'_>,
    stations: &[(Point, f64)],
    conflicts: usize,
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut impl Work,
) -> Result<Reconstruction> {
    let frame = sources.spherical_frame();
    // An inverse visit suffices for induced incidence but cannot replace a
    // retained contact clock. Only collocated distinct records can expose
    // this compact coalescence path. Keep ordinary singleton visits cheap.
    if let &[(site, _)] = stations
        && !carrier.wraps()
        && grid.ordinary_area_pin(site)
    {
        let mut first = None;
        let mut collocated = false;
        for (&image, source) in point_sites.iter().zip(&sources.points) {
            work.charge_into_error(1)?;
            if crate::geometry::same_point(image, site) {
                if first.is_some_and(|p| !crate::geometry::same_point(p, source.point)) {
                    collocated = true;
                    break;
                }
                first = Some(source.point);
            }
        }
        if collocated {
            let Some(anchors) = marked_original_anchors(
                &sources,
                grid,
                carrier,
                false,
                stations,
                point_sites,
                work,
            )?
            else {
                return Ok(Reconstruction::Unresolved);
            };
            if let [(site, visit)] = anchors.as_slice() {
                let Some(events) = bind_clocked_line_visits(
                    frame,
                    [start, end],
                    std::iter::once((
                        *site,
                        visit.bounds.each_ref().map(|s| s.fraction),
                        visit.donor.map(|(_, t)| t),
                    )),
                    point_sites,
                    |_, t, _| Ok(Some(ExactRational::from_f64(t))),
                    work,
                )?
                else {
                    return Ok(Reconstruction::Unresolved);
                };
                if !matches!(
                    marked_word_contact(&events, point_sites, work)?,
                    MarkedWord::Clean
                ) {
                    return Ok(Reconstruction::Unresolved);
                }
                return publish(
                    sources,
                    events,
                    axes,
                    operation,
                    context,
                    work,
                    stations.first().map(|(_, t)| *t),
                    conflicts,
                );
            }
        }
    }
    let extent = if stations.is_empty() {
        None
    } else {
        Some(edge_extent(frame, carrier.source_endpoints(), work)?)
    };
    let Some(events) = bind_line_word(
        sources.spherical_frame(),
        [start, end],
        stations,
        &[],
        extent,
        point_sites,
        work,
    )?
    else {
        return Ok(Reconstruction::Unresolved);
    };
    publish(
        sources,
        events,
        axes,
        operation,
        context,
        work,
        stations.first().map(|(_, t)| *t),
        conflicts,
    )
}

type DirectedExtent = (f64, (f64, f64));

fn edge_extent(
    frame: GeographicFrame,
    edge: [Point; 2],
    work: &mut impl Work,
) -> Result<DirectedExtent> {
    let arc = NormalArc::from_admitted_with_work(frame, &edge, work)?
        .ok_or_else(|| incomplete("constant source edge"))?;
    let angle =
        ExactRational::from_dyadic(arc.angle().try_clone_with_work(work)?).round_with_work(work)?;
    work.charge_into_error(1)?;
    Ok((angle, angle.sin_cos()))
}

/// Nominate an inverse-visit bracket from stored angular clocks, not vice
/// versa. Approximate conversion cannot establish exclusion; publication
/// still compares the selected witness with the original exact ordering.
fn projective_nomination(
    (angle, _): DirectedExtent,
    range: &[ExactRational; 2],
    work: &mut impl Work,
) -> Result<[f64; 2]> {
    let nominate = |value: f64| {
        if value <= 0. || value >= 1. {
            return value.clamp(0., 1.);
        }
        let a = (angle * value).sin();
        a / (a + (angle * (1. - value)).sin())
    };
    work.charge_into_error(2)?;
    Ok([
        nominate(range[0].round_with_work(work)?),
        nominate(range[1].round_with_work(work)?),
    ])
}

fn angular_clock((angle, (sin, cos)): DirectedExtent, t: f64) -> Option<ExactRational> {
    // Project the positive mixture relative to the original start.
    angular_fraction((angle, (sin, cos)), t).map(ExactRational::from_f64)
}

fn angular_fraction((angle, (sin, cos)): DirectedExtent, t: f64) -> Option<f64> {
    let fraction = (t * sin).atan2((1.0 - t) + t * cos) / angle;
    (0.0 < fraction && fraction < 1.0).then_some(fraction)
}

fn bind_line_word(
    frame: GeographicFrame,
    ends: [Point; 2],
    stations: &[(Point, f64)],
    authored_clocks: &[(Point, ExactRational)],
    extent: Option<DirectedExtent>,
    point_sites: &[Point],
    work: &mut impl Work,
) -> Result<Option<OriginalEvents>> {
    bind_clocked_line_word(
        frame,
        ends,
        stations,
        point_sites,
        |site, t, work| {
            if let Some((_, clock)) = authored_clocks
                .iter()
                .find(|(p, _)| crate::geometry::same_point(*p, site))
            {
                return clock.try_clone_with_work(work).map(Some);
            }
            Ok(angular_clock(
                extent.expect("station requires original angular extent"),
                t,
            ))
        },
        work,
    )
}

fn bind_clocked_line_word<W: Work>(
    frame: GeographicFrame,
    ends: [Point; 2],
    stations: &[(Point, f64)],
    point_sites: &[Point],
    clock: impl FnMut(Point, f64, &mut W) -> Result<Option<ExactRational>>,
    work: &mut W,
) -> Result<Option<OriginalEvents>> {
    bind_clocked_line_visits(
        frame,
        ends,
        stations.iter().map(|&(site, t)| (site, [t; 2], None)),
        point_sites,
        clock,
        work,
    )
}

fn bind_clocked_line_visits<W: Work>(
    frame: GeographicFrame,
    [start, end]: [Point; 2],
    visits: impl ExactSizeIterator<Item = (Point, [f64; 2], Option<f64>)>,
    point_sites: &[Point],
    mut clock: impl FnMut(Point, f64, &mut W) -> Result<Option<ExactRational>>,
    work: &mut W,
) -> Result<Option<OriginalEvents>> {
    let link_count = visits
        .len()
        .checked_add(1)
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_product_into_error(link_count, 1)?;
    let mut links = Vec::with_capacity(link_count);
    let mut before = (start, ExactRational::zero());
    let mut donors = Vec::new();
    for (site, [entry, exit], donor) in visits {
        work.charge_into_error(1)?;
        let Some(entry_clock) = clock(site, entry, work)? else {
            return Ok(None);
        };
        let exit_clock = if same_topological_coordinate(entry, exit) {
            entry_clock.try_clone_with_work(work)?
        } else {
            let Some(value) = clock(site, exit, work)? else {
                return Ok(None);
            };
            if value.try_cmp_with_work(&entry_clock, work)?.is_lt() {
                return Ok(None);
            }
            value
        };
        if !before.1.try_cmp_with_work(&entry_clock, work)?.is_lt()
            || !exit_clock
                .try_cmp_with_work(&ExactRational::one(), work)?
                .is_lt()
        {
            return Ok(None);
        }
        if let Some(donor) = donor {
            let Some(parameter) = clock(site, donor, work)? else {
                return Ok(None);
            };
            work.charge_into_error(1)?;
            donors.push((links.len(), parameter));
        }
        links.push(RoutedLink {
            source: 0,
            points: [before.0, site],
            stations: [None, None],
            parameters: [before.1, entry_clock],
        });
        before = (site, exit_clock);
    }
    links.push(RoutedLink {
        source: 0,
        points: [before.0, end],
        stations: [None, None],
        parameters: [before.1, ExactRational::one()],
    });
    let mut events = OriginalEvents::build_routed(frame, links, point_sites, work)?;
    let mut clocks = BTreeMap::new();
    for (incoming, parameter) in donors {
        let node = events.input_ends(incoming as u32)[1];
        let outgoing = incoming.wrapping_add(1);
        debug_assert_eq!(node, events.input_ends(outgoing as u32)[0]);
        for link in [incoming, outgoing] {
            charge_lookup(clocks.len(), work)?;
            clocks.insert((node, link), parameter.try_clone_with_work(work)?);
        }
    }
    if !clocks.is_empty() {
        events.retain_field_clocks(clocks);
    }
    Ok(Some(events))
}

/// Publish only the native selection of an admitted candidate, with original
/// roots for field eligibility and an independently retained literal drawing.
/// Atlas assembly and field publication consume the same account as drawing
/// search. This does not certify the unsupported geographic families.
fn publish<M: ChartMetric>(
    sources: SourceCatalog,
    events: OriginalEvents,
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut impl Work,
    witness: Option<f64>,
    conflicts: usize,
) -> Result<Reconstruction> {
    work.charge_product_into_error(events.words().len().saturating_add(1), 8)?;
    let atlas = OriginalAtlas::from_events(events, work)?;
    publish_atlas(
        sources, atlas, axes, operation, context, work, witness, conflicts,
    )
}

fn publish_atlas<M: ChartMetric>(
    sources: SourceCatalog,
    atlas: OriginalAtlas,
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut impl Work,
    witness: Option<f64>,
    conflicts: usize,
) -> Result<Reconstruction> {
    let shape = OriginalCells { sources, atlas }
        .overlay_with_work(operation, axes, false, context, work)?;
    Ok(Reconstruction::Selected {
        shape,
        witness,
        conflicts,
    })
}
