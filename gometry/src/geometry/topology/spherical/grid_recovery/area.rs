//! Original-to-routed certificates for spherical area selection.
//!
//! Three independent rays bound a convex minor-arc cone in an open
//! hemisphere. Its directed facets and complement name two faces without
//! choosing a chart cut or assuming a latitude/longitude winding. Multiple
//! original rows can select either side of the same physical rim.

use super::{Carrier, Lattice, OriginalEvents, Reconstruction, RoutedLink, publish};
use crate::error::Result;
use crate::geographic::spherical_angles::predicates::{Direction, OriginalDirection, Predicates};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::topology::spherical::decomposition::original::OriginalAtlas;
use crate::geometry::topology::spherical::graph::original::events::RoutedPolygon;
use crate::geometry::topology::spherical::graph::original::ring_is_simple;
use crate::geometry::topology::spherical::validity::{
    AdmittedPolygonWinding, admit_simple_original_polygons,
};
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    ChartMetric, CoordinateAxes, ExactRational, OverlayOp, Point, SourceArcContext,
};
use crate::work::Work;

mod anchors;
mod boundary_wire;
mod crossing;
mod host;
mod loss;
mod partial;
mod quotient;

struct LiveBoundary {
    polygon: usize,
    hole: bool,
    bounded_side_selected: bool,
    rim: Rim,
}

struct Rim {
    original: [OriginalDirection; 3],
    routed: [OriginalDirection; 3],
    sign: ExactSign,
}

/// The source and candidate keep corresponding vertex ordinals.
#[derive(Clone, Copy)]
enum RimDrawing {
    Original,
    Routed,
}

/// Directed facets in the same cyclic order used by contact bits and links.
const fn facets<T: Copy>([a, b, c]: [T; 3]) -> [[T; 2]; 3] {
    [[a, b], [b, c], [c, a]]
}

impl Rim {
    fn rays(&self, drawing: RimDrawing) -> [Direction<'_>; 3] {
        match drawing {
            RimDrawing::Original => &self.original,
            RimDrawing::Routed => &self.routed,
        }
        .each_ref()
        .map(Direction::Original)
    }

    /// Interior, exterior, or the labelled facets incident to a rim point.
    /// Only the positive cone, not its antipodal image, satisfies all three
    /// oriented facet tests. A zero on a facet extension is not a contact.
    fn locate(
        &self,
        drawing: RimDrawing,
        point: Direction<'_>,
        predicates: &Predicates,
        work: &mut impl Work,
    ) -> Result<Location> {
        let mut boundary = 0;
        for (i, [from, to]) in facets(self.rays(drawing)).into_iter().enumerate() {
            work.charge_into_error(1)?;
            let sign = predicates.orientation_with_work(from, to, point, work)?;
            if sign == ExactSign::Zero {
                boundary |= 1 << i;
            } else if sign != self.sign {
                return Ok(Location::Exterior);
            }
        }
        Ok(if boundary == 0 {
            Location::Interior
        } else {
            Location::Boundary(boundary)
        })
    }
}

#[derive(PartialEq, Eq)]
enum Location {
    Interior,
    Exterior,
    Boundary(u8),
}

/// Strict cone relations describe how boundary components are hosted. For
/// separated cones, one supporting great circle suffices (not every
/// separated pair has such a facet). All tests are homogeneous ray signs;
/// neither longitude envelopes nor equal event counts establish a relation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Relation {
    Same,
    Contains,
    Inside,
    Separate,
}

fn relation(
    a: &Rim,
    b: &Rim,
    drawing: RimDrawing,
    predicates: &Predicates,
    work: &mut impl Work,
) -> Result<Option<Relation>> {
    let aa = a.rays(drawing);
    let bb = b.rays(drawing);
    let mut same = true;
    for ray in aa {
        let mut found = false;
        for other in bb {
            work.charge_into_error(1)?;
            if predicates.same_direction_with_work(ray, other, work)? {
                found = true;
                break;
            }
        }
        same &= found;
    }
    if same {
        return Ok(Some(Relation::Same));
    }
    let mut contains = [true; 2];
    for ((host, guest), contains) in [(a, bb), (b, aa)].into_iter().zip(&mut contains) {
        for [from, to] in facets(host.rays(drawing)) {
            let mut all_outside = true;
            for point in guest {
                work.charge_into_error(1)?;
                let sign = predicates.orientation_with_work(from, to, point, work)?;
                all_outside &= sign != host.sign && sign != ExactSign::Zero;
                *contains &= sign == host.sign;
            }
            if all_outside {
                return Ok(Some(Relation::Separate));
            }
        }
    }
    Ok(match contains {
        [true, false] => Some(Relation::Contains),
        [false, true] => Some(Relation::Inside),
        _ => None,
    })
}

/// Equal physical rims need vertex correspondence, not just equal sets.
fn matching_vertices(
    a: &Rim,
    b: &Rim,
    predicates: &Predicates,
    work: &mut impl Work,
) -> Result<bool> {
    for (original, routed) in a.original.iter().zip(&a.routed) {
        let mut found = false;
        for (other_original, other_routed) in b.original.iter().zip(&b.routed) {
            work.charge_into_error(1)?;
            if predicates.same_direction_with_work(
                Direction::Original(original),
                Direction::Original(other_original),
                work,
            )? {
                found = predicates.same_direction_with_work(
                    Direction::Original(routed),
                    Direction::Original(other_routed),
                    work,
                )?;
                break;
            }
        }
        if !found {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Identity is a certificate for the complete multi-row embedding. Reuse
/// the native occurrence words for simplicity, ownership and hosted points;
/// do not reconstruct a second original graph just to compare it to itself.
/// A moved input must instead pass the directed cone relations.
#[expect(
    clippy::large_enum_variant,
    reason = "aligned words are consumed once by the current route; the atlas and winding are already owned and need no extra heap allocation"
)]
enum AlignedWords {
    Simple(OriginalEvents),
    WithHoles(OriginalAtlas, AdmittedPolygonWinding),
}

/// Authored nonpolar seam endpoints require an exact native turn.
/// This classifies the original record, not a direction merely snapped to the cut.
fn authored_seam_port(grid: &Lattice, point: Point) -> bool {
    let frame = grid.frame();
    super::super::grid_cells::native_window_axes(frame)
        && frame.is_literal_seam(point.x)
        && grid.admits_closed_nonpolar_pin(point)
}

/// Identify the signed sheet of an authored endpoint's adjacent germ. A
/// physical seam node has one publication but can retain two incoming
/// sheets. Its written sign does not determine which germ an edge owns.
fn authored_seam_germ(
    grid: &Lattice,
    edge: [Point; 2],
    work: &mut impl Work,
) -> Result<Option<(usize, bool)>> {
    let frame = grid.frame();
    let [first, last] = edge;
    let (port, seam, other) = match edge.map(|point| authored_seam_port(grid, point)) {
        [true, false] => (0, first, last),
        [false, true] => (1, last, first),
        _ => return Ok(None),
    };
    if !grid.ordinary_area_pin(other) || other.x == 0. {
        return Ok(None);
    }
    let lifted = seam.x.abs().copysign(other.x);
    Ok(
        super::longitude_half_turn_order(frame, lifted, other.x, work)?
            .is_lt()
            .then_some((port, other.x.is_sign_negative())),
    )
}

fn aligned_words<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    prepared: Option<&[super::LinePin]>,
    latitudes: &[Option<f64>],
    work: &mut W,
) -> Result<Option<AlignedWords>> {
    let pin = |p| grid.ordinary_area_pin(p);
    let frame = sources.spherical_frame();
    let mut has_holes = false;
    for polygon in &sources.polygons {
        work.charge_into_error(1)?;
        has_holes |= polygon.paths.len() > 1;
    }
    if has_holes {
        if frame != crate::geographic::GeographicFrame::crs84() {
            return Ok(None);
        }
        // Leave the ordinary multi-ring portfolio untouched. The new
        // identity certificate covers the authored signed-port gap only.
        let mut seam_ring = false;
        'rings: for path in &sources.paths {
            work.charge_into_error(1)?;
            if !matches!(path.kind, SourcePathKind::Ring { .. }) {
                continue;
            }
            for source in path.edges.clone() {
                work.charge_into_error(1)?;
                if frame.is_literal_seam(path.edge_endpoint(source, false).x) {
                    seam_ring = true;
                    break 'rings;
                }
            }
        }
        if !seam_ring {
            return Ok(None);
        }
    }
    for path in &sources.paths {
        work.charge_into_error(1)?;
        if matches!(path.kind, SourcePathKind::Ring { interior: None, .. }) {
            return Ok(None);
        }
    }
    let aligned_port =
        |point: Point, prepared: Option<Point>, work: &mut W| -> Result<Option<Point>> {
            let ordinary = pin(point);
            if !ordinary && !authored_seam_port(grid, point) {
                return Ok(None);
            }
            let literal = match prepared {
                Some(pin) => pin,
                None => grid.snap(point, work)?,
            };
            if !crate::geometry::same_point(point, literal) {
                return Ok(None);
            }
            if ordinary {
                Ok(Some(point))
            } else {
                // Only the spelling changes. All incident minor arcs and their
                // original occurrences, including the selected ring side, stay.
                super::canonical_seam_site(frame, grid, point, work)
            }
        };
    let mut links = Vec::new();
    for (source, mut points) in sources.edges().enumerate() {
        work.charge_into_error(1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "prepared pins are issued in the source edge census used here"
        )]
        let pins = prepared.map_or([None; 2], |pins| pins[source].ends().map(Some));
        for (point, pin) in points.iter_mut().zip(pins) {
            let Some(port) = aligned_port(*point, pin, work)? else {
                return Ok(None);
            };
            *point = port;
        }
        if crate::geometry::same_point(points[0], points[1]) {
            return Ok(None);
        }
        links.push(RoutedLink {
            source,
            points,
            stations: [None, None],
            parameters: [ExactRational::zero(), ExactRational::one()],
        });
    }
    let mut points = Vec::new();
    for (root, &latitude) in sources.points.iter().zip(latitudes) {
        work.charge_into_error(1)?;
        if !pin(root.point) && !authored_seam_port(grid, root.point) {
            return Ok(None);
        }
        let literal = grid.snap_point_longitude(root.point, latitude, work)?;
        let Some(port) = aligned_port(root.point, Some(literal), work)? else {
            return Ok(None);
        };
        points.push(port);
    }
    let events = OriginalEvents::build_routed(sources.spherical_frame(), links, &points, work)?;
    if !literal_events(&events, work)? {
        return Ok(None);
    }
    // Across all original paths every visit is scanned at most twice by
    // the simple-cycle proof (mark then clear); no scan of unrelated spans.
    work.charge_product_into_error(events.events().len(), 1)?;
    work.charge_product_into_error(events.occurrences().len(), 2)?;
    let mut visited = vec![false; events.events().len()];
    for path in &sources.paths {
        if !matches!(path.kind, SourcePathKind::Ring { .. }) {
            continue;
        }
        if !ring_is_simple(&events, path, &mut visited) {
            return Ok(None);
        }
    }
    if !has_holes {
        return Ok(Some(AlignedWords::Simple(events)));
    }
    work.charge_product_into_error(events.words().len().saturating_add(1), 8)?;
    let atlas = OriginalAtlas::from_events(events, work)?;
    let Some(winding) = admit_simple_original_polygons(sources, &atlas, work)? else {
        return Ok(None);
    };
    Ok(Some(AlignedWords::WithHoles(atlas, winding)))
}

fn literal_events(events: &OriginalEvents, work: &mut impl Work) -> Result<bool> {
    for id in 0..events.events().len() {
        work.charge_into_error(1)?;
        if !matches!(events.routed_xy(id as u32), Some(Ok(_))) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn select<M: ChartMetric, W: Work>(
    mut sources: SourceCatalog,
    grid: &Lattice,
    latitudes: &[Option<f64>],
    axes: CoordinateAxes,
    operation: OverlayOp,
    context: &SourceArcContext<'_, '_, M>,
    work: &mut W,
) -> Result<Reconstruction> {
    let unknown = Ok(Reconstruction::Unresolved);
    let mut mixed = false;
    for path in &sources.paths {
        work.charge_into_error(1)?;
        if matches!(path.kind, SourcePathKind::Line { .. }) {
            mixed = true;
            break;
        }
    }
    let mut pins = if mixed {
        let pins = super::line_pins(&mut sources, grid, work)?;
        mixed = false;
        for path in &sources.paths {
            work.charge_into_error(1)?;
            if !path.edges.is_empty() && matches!(path.kind, SourcePathKind::Line { .. }) {
                mixed = true;
                break;
            }
        }
        Some(pins)
    } else {
        None
    };
    // A proved quotient changes the participating paths, not which native
    // certificates can establish the surviving embedding. Re-enter the same
    // admission once with the settled member backgrounds and original roots.
    let mut retirement = quotient::Retirement::default();
    loop {
        match aligned_words(&sources, grid, pins.as_deref(), latitudes, work)? {
            Some(AlignedWords::Simple(events)) => {
                return publish(sources, events, axes, operation, context, work, None, 0);
            },
            Some(AlignedWords::WithHoles(atlas, winding)) => {
                let shape = super::OriginalCells { sources, atlas }
                    .overlay_admitted_with_work(operation, axes, context, &winding, work)?;
                return Ok(Reconstruction::Selected {
                    shape,
                    witness: None,
                    conflicts: 0,
                });
            },
            None => {},
        }
        if !mixed {
            match cone_words(&mut sources, grid, latitudes, work)? {
                ConeRoute::Ready(events) => {
                    return publish(sources, events, axes, operation, context, work, None, 0);
                },
                ConeRoute::Incompatible => return Ok(Reconstruction::Incompatible),
                ConeRoute::Unresolved => {},
            }
        }
        match crossing::certify(
            &sources,
            grid,
            pins.as_deref(),
            latitudes,
            &retirement.displaced_roots,
            work,
        )? {
            crossing::Certification::Ready(atlas) => {
                return super::publish_atlas(
                    sources, atlas, axes, operation, context, work, None, 0,
                );
            },
            crossing::Certification::Incompatible => return Ok(Reconstruction::Incompatible),
            crossing::Certification::BoundaryQuotient if retirement.paths.is_empty() => {
                retirement = quotient::confined_boundary_faces(&sources, grid, work)?;
                if retirement.paths.is_empty() {
                    return partial::project(&sources, grid, work)?.map_or(unknown, |atlas| {
                        super::publish_atlas(
                            sources, atlas, axes, operation, context, work, None, 0,
                        )
                    });
                }
                sources.retire_boundary_paths(&retirement.paths, work)?;
                if pins.is_some() {
                    pins = Some(super::line_pins(&mut sources, grid, work)?);
                }
            },
            crossing::Certification::Unresolved | crossing::Certification::BoundaryQuotient => {
                return unknown;
            },
        }
    }
}

/// Outcome of one preselection construction from the prescribed cone relations.
#[expect(
    clippy::large_enum_variant,
    reason = "the unique successful route hands its owned event graph directly to publication without an extra allocation"
)]
enum ConeRoute {
    Ready(OriginalEvents),
    Incompatible,
    Unresolved,
}

fn cone_words<W: Work>(
    sources: &mut SourceCatalog,
    grid: &Lattice,
    latitudes: &[Option<f64>],
    work: &mut W,
) -> Result<ConeRoute> {
    let unknown = Ok(ConeRoute::Unresolved);
    let frame = sources.spherical_frame();
    let predicates = Predicates::new()?;
    let ordinary_pin = |p| grid.ordinary_area_pin(p);
    let mut rims: Vec<LiveBoundary> = Vec::new();
    work.charge_product_into_error(sources.polygons.len(), 1)?;
    let mut outcomes = sources
        .polygons
        .iter()
        .map(|member| {
            if !member.paths.is_empty() {
                RoutedPolygon::Boundary
            } else if member.full_without_rims() {
                RoutedPolygon::Full
            } else {
                RoutedPolygon::Empty
            }
        })
        .collect::<Vec<_>>();
    let mut links = Vec::new();
    for path in &mut sources.paths {
        work.charge_into_error(1)?;
        if path.edges.is_empty() && matches!(path.kind, SourcePathKind::Line { .. }) {
            continue;
        }
        let SourcePathKind::Ring {
            interior,
            polygon,
            hole,
            ..
        } = &mut path.kind
        else {
            return unknown;
        };
        if path.edges.len() != 3 {
            return unknown;
        }
        let pins = [0, 1, 2].map(|i| path.coordinates.point_at(i));
        if !pins.iter().copied().all(ordinary_pin) {
            return unknown;
        }
        let literal = [
            grid.snap(pins[0], work)?,
            grid.snap(pins[1], work)?,
            grid.snap(pins[2], work)?,
        ];
        if literal.iter().any(|p| p.y.abs() > frame.pole()) {
            // Every authored endpoint is mandatory. Its out-of-domain
            // literal precludes a legal reconstruction regardless of routing.
            return Ok(ConeRoute::Incompatible);
        }
        if !literal.iter().copied().all(ordinary_pin) {
            return unknown;
        }
        let rays = |[a, b, c]: [Point; 3], work: &mut W| -> Result<_> {
            Ok([
                predicates.original_with_work(frame, a, work)?,
                predicates.original_with_work(frame, b, work)?,
                predicates.original_with_work(frame, c, work)?,
            ])
        };
        let original = rays(pins, work)?;
        let sign = |r: &[OriginalDirection; 3], work: &mut W| {
            work.charge_into_error(1)?;
            let [a, b, c] = r.each_ref().map(Direction::Original);
            predicates.orientation_with_work(a, b, c, work)
        };
        let original_sign = sign(&original, work)?;
        if original_sign == ExactSign::Zero {
            return unknown;
        }
        // The opposite of the certified open-hemisphere cone is the
        // greater side, without needing an area integral or a tie rule.
        let bounded_side = if original_sign == ExactSign::Positive {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        let selected_side = *interior.get_or_insert(bounded_side);
        if literal
            .iter()
            .all(|&p| crate::geometry::same_point(p, literal[0]))
        {
            // The original atlas owns proper-cell face contraction: a
            // confined triangle still cannot erase a hosted point or span.
            if grid.open_cell_outer_bounds(literal[0], work)?.is_some() {
                return unknown;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "a ring's polygon is named by the catalog that supplied it"
            )]
            let member = &sources.polygons[*polygon];
            if *hole || member.paths.len() != 1 {
                return unknown;
            }
            for directed in facets(pins) {
                let Some(carrier) = Carrier::in_frame(frame, directed, work)? else {
                    return unknown;
                };
                if !carrier.confined_to_site(grid, literal[0], work)? {
                    return unknown;
                }
            }
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "the routed outcomes were allocated in source member order"
            )]
            let outcome = &mut outcomes[*polygon];
            *outcome = if selected_side == bounded_side {
                RoutedPolygon::Empty
            } else {
                RoutedPolygon::Full
            };
            continue;
        }
        let drawn = rays(literal, work)?;
        if original_sign != sign(&drawn, work)? {
            return unknown;
        }
        let rim = Rim {
            original,
            routed: drawn,
            sign: original_sign,
        };
        let bounded = selected_side == bounded_side;
        // The selected polygon region of a hole is the side outside its
        // excluded cone. Source paths visit the shell first, then holes.
        if *hole && bounded {
            return unknown;
        }
        for previous in &rims {
            let Some(before) =
                relation(&previous.rim, &rim, RimDrawing::Original, &predicates, work)?
            else {
                return unknown;
            };
            if relation(&previous.rim, &rim, RimDrawing::Routed, &predicates, work)? != Some(before)
            {
                return unknown;
            }
            if before == Relation::Same
                && !matching_vertices(&previous.rim, &rim, &predicates, work)?
            {
                return unknown;
            }
            if previous.polygon == *polygon {
                let admitted = if previous.hole {
                    *hole && before == Relation::Separate
                } else {
                    *hole && previous.bounded_side_selected && before == Relation::Contains
                };
                if !admitted {
                    return unknown;
                }
            }
        }
        work.charge_into_error(1)?;
        rims.push(LiveBoundary {
            polygon: *polygon,
            hole: *hole,
            bounded_side_selected: bounded,
            rim,
        });
        work.charge_product_into_error(3, 1)?;
        for (source, points) in path.edges.clone().zip(facets(literal)) {
            links.push(RoutedLink {
                source,
                points,
                stations: [None, None],
                parameters: [ExactRational::zero(), ExactRational::one()],
            });
        }
    }
    work.charge_product_into_error(sources.points.len(), 1)?;
    let mut points = Vec::with_capacity(sources.points.len());
    for (root, &latitude) in sources.points.iter().zip(latitudes) {
        let raw = root.point;
        if !ordinary_pin(raw) {
            return unknown;
        }
        let site = grid.snap_point_longitude(raw, latitude, work)?;
        if !ordinary_pin(site) {
            return unknown;
        }
        if rims.is_empty() {
            points.push(site);
            continue;
        }
        let a = predicates.original_with_work(frame, raw, work)?;
        let b = predicates.original_with_work(frame, site, work)?;
        for boundary in &rims {
            let rim = &boundary.rim;
            let before = rim.locate(
                RimDrawing::Original,
                Direction::Original(&a),
                &predicates,
                work,
            )?;
            if before
                != rim.locate(
                    RimDrawing::Routed,
                    Direction::Original(&b),
                    &predicates,
                    work,
                )?
            {
                return unknown;
            }
            // A point in a live facet needs the actual original clock. For now
            // admit an unchanged direction on an unchanged support, or an
            // identified vertex (the existing endpoint clock).
            if let Location::Boundary(mask) = before
                && mask.is_power_of_two()
            {
                let i = mask.trailing_zeros() as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the singleton boundary bit names the same facet in the aligned original and routed rims"
                )]
                let (original, routed) = (
                    facets(rim.rays(RimDrawing::Original))[i],
                    facets(rim.rays(RimDrawing::Routed))[i],
                );
                for (original, routed) in original.into_iter().zip(routed) {
                    work.charge_into_error(1)?;
                    if !predicates.same_direction_with_work(original, routed, work)? {
                        return unknown;
                    }
                }
                if !predicates.same_direction_with_work(
                    Direction::Original(&a),
                    Direction::Original(&b),
                    work,
                )? {
                    return unknown;
                }
            }
        }
        points.push(site);
    }
    let events =
        OriginalEvents::build_routed(frame, links, &points, work)?.with_routed_polygons(outcomes);
    if !literal_events(&events, work)? {
        return unknown;
    }
    Ok(ConeRoute::Ready(events))
}

#[test]
fn same_pin_cell_does_not_confine_a_bulging_minor_arc() {
    use super::{GridWork, Visit};
    let mut work = GridWork::new("spherical confinement witness", 100_000);
    let grid = Lattice::new((100., 10.), (0., 0.)).unwrap();
    let [a, b] = [-40., 40.].map(|x| Point::new_raw_xy(x, 30.));
    let pin = Point::new_raw_xy(0., 30.);
    assert_eq!(grid.snap(a, &mut work).unwrap(), pin);
    assert_eq!(grid.snap(b, &mut work).unwrap(), pin);
    let carrier = Carrier::new([a, b], &mut work).unwrap().unwrap();
    assert!(
        matches!(carrier.visit(&grid, Point::new_raw_xy(0., 40.), &mut work).unwrap(), Visit::Witness(t) if 0. < t && t < 1.)
    );
    assert!(!carrier.confined_to_site(&grid, pin, &mut work).unwrap());
}
