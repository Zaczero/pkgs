//! Original-ring winding normalized onto the actual first encoded current.
//!
//! A local original departure germ fixes the integer winding origin. Signed
//! fragment ribbons transfer it through the actual codec, before the existing
//! native construction transports that current through snapping. Scratch belongs
//! to one ring and ends before native construction begins.

use gometry_spherical_sys::{Arc, RingWinding};

use super::super::decomposition::AXES;
use super::{SourceFragment, SourceSection};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::predicates::{Direction, OriginalDirection, Predicates};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::sources::SourcePath;
use crate::geometry::types::SurfaceSide;
use crate::geometry::{CoordSeq, GeometryErrorKind};

pub(in crate::geometry::topology::spherical) mod events;
mod index;
pub(in crate::geometry::topology::spherical) use index::visit_site_edges;
mod rings;

/// Source angles prepared for a single closed path, without altering its records.
struct OriginalRing {
    predicates: Predicates,
    records: Vec<OriginalDirection>,
    /// Nonconstant open traversal; indices still name the original records.
    traversal: Vec<usize>,
}

impl OriginalRing {
    fn prepare(frame: GeographicFrame, coordinates: &CoordSeq) -> Result<Self> {
        let predicates = Predicates::new()?;
        let mut records = Vec::with_capacity(coordinates.len());
        let mut traversal = Vec::with_capacity(coordinates.len());
        let mut previous = None;
        for point in coordinates.points() {
            let key = frame.original_spherical_site_key(point);
            if previous != Some(key) {
                traversal.push(records.len());
            }
            previous = Some(key);
            records.push(predicates.original(frame, point)?);
        }
        if let (Some(&first), Some(&last)) = (traversal.first(), traversal.last())
            && first != last
            && predicates.same_direction(
                Direction::Original(Self::record(&records, first)),
                Direction::Original(Self::record(&records, last)),
            )?
        {
            traversal.pop();
        }
        Ok(Self {
            predicates,
            records,
            traversal,
        })
    }

    /// A site in the immutable original record order, including duplicates.
    #[expect(
        clippy::indexing_slicing,
        reason = "traversal ordinals and original fragment endpoints come from the prepared record census"
    )]
    const fn record(records: &[OriginalDirection], ordinal: usize) -> &OriginalDirection {
        &records[ordinal]
    }

    /// One occurrence in the nonconstant traversal, not an original record ordinal.
    fn point(&self, position: usize) -> Direction<'_> {
        #[expect(
            clippy::indexing_slicing,
            reason = "anchor and neighboring positions are in the nonconstant traversal"
        )]
        let record = self.traversal[position];
        Direction::Original(Self::record(&self.records, record))
    }

    fn edges(&self) -> impl Iterator<Item = [Direction<'_>; 2]> {
        self.traversal
            .iter()
            .zip(self.traversal.iter().skip(1).chain(self.traversal.first()))
            .map(|(&first, &last)| {
                [first, last].map(|record| Direction::Original(Self::record(&self.records, record)))
            })
    }

    fn fragment(&self, path: &SourcePath, fragment: SourceFragment) -> [Direction<'_>; 2] {
        let SourceFragment::Edge { source, section } = fragment else {
            unreachable!("ring fragments contain only their original edges");
        };
        let index = source.wrapping_sub(path.edges.start);
        let a = Self::record(&self.records, index);
        let b = Self::record(&self.records, index.wrapping_add(1));
        let half = Direction::Half([a, b]);
        match section {
            SourceSection::Whole => [Direction::Original(a), Direction::Original(b)],
            SourceSection::FirstHalf => [Direction::Original(a), half],
            SourceSection::SecondHalf => [half, Direction::Original(b)],
        }
    }

    /// Every active plane from the anchor excludes at most two reference rays.
    fn germ_planes(&self) -> Result<Vec<usize>> {
        let mut planes = Vec::with_capacity(self.traversal.len());
        if self.traversal.len() < 3 {
            return Ok(planes);
        }
        let anchor = self.point(0);
        for index in 1..self.traversal.len() {
            if !self.predicates.plane_is_zero(anchor, self.point(index))? {
                planes.push(index);
            }
        }
        Ok(planes)
    }

    /// Local star at every occurrence of the anchor, then signed proper crossings.
    ///
    /// Invalid walks can have an arbitrary constant gauge. This integer alone
    /// neither establishes original validity nor proves an occupied background.
    fn winding(&self, reference: Direction<'_>) -> Result<i64> {
        if self.traversal.len() < 3 {
            return Ok(0);
        }
        let anchor = self.point(0);
        let mut value = 0_i64;
        for index in 0..self.traversal.len() {
            if index == 0 || self.predicates.same_direction(anchor, self.point(index))? {
                let next = index.wrapping_add(1);
                let following = self.point(if next == self.traversal.len() {
                    0
                } else {
                    next
                });
                let before = if index == 0 {
                    self.traversal.len()
                } else {
                    index
                };
                let previous = self.point(before.wrapping_sub(1));
                value = value.wrapping_add(self.sector(anchor, following, previous, reference)?);
            }
        }
        // The first and closing traversal edges have occurrence zero as an
        // endpoint. Distinct occurrences still require geometric equality.
        for index in 1..self.traversal.len().wrapping_sub(1) {
            let [first, last] = [self.point(index), self.point(index.wrapping_add(1))];
            if self.predicates.same_direction(anchor, first)?
                || self.predicates.same_direction(anchor, last)?
            {
                continue;
            }
            if self.predicates.on_minor_arc(first, last, anchor)? {
                value = value.wrapping_add(i64::from(
                    self.predicates.orientation(first, last, reference)? == ExactSign::Positive,
                ));
            } else {
                value = value.wrapping_add(
                    self.predicates
                        .proper_crossing(anchor, reference, first, last)?,
                );
            }
        }
        Ok(value)
    }

    fn sector(
        &self,
        anchor: Direction<'_>,
        following: Direction<'_>,
        previous: Direction<'_>,
        reference: Direction<'_>,
    ) -> Result<i64> {
        let turn = self.predicates.orientation(anchor, following, previous)?;
        let first = self.predicates.orientation(anchor, following, reference)?;
        let last = self.predicates.orientation(anchor, reference, previous)?;
        sector_value(turn, first, last, || {
            self.predicates
                .cross_dot(anchor, following, anchor, previous)
        })
    }
}

fn sector_value(
    turn: ExactSign,
    first: ExactSign,
    last: ExactSign,
    tangent_dot: impl FnOnce() -> Result<ExactSign>,
) -> Result<i64> {
    Ok(i64::from(match turn {
        ExactSign::Positive => first == ExactSign::Positive && last == ExactSign::Positive,
        ExactSign::Negative => !(last == ExactSign::Negative && first == ExactSign::Negative),
        ExactSign::Zero => tangent_dot()? == ExactSign::Negative && first == ExactSign::Positive,
    }))
}

/// Winding at the open sector immediately left of an actual outgoing dart.
///
/// Each visit supplies its two directions away from the anchor, including
/// straight-through visits. All three directions used as departures have
/// nonzero tangent projections at the anchor. A positive infinitesimal rotation
/// of the dart tangent resolves tangencies without constructing a query ray.
fn departure_sector_value(
    predicates: &Predicates,
    anchor: Direction<'_>,
    departure: Direction<'_>,
    following: Direction<'_>,
    previous: Direction<'_>,
    work: &mut impl crate::work::Work,
) -> Result<i64> {
    let mut side = |edge| {
        let sign = predicates.orientation_with_work(anchor, edge, departure, work)?;
        if sign == ExactSign::Zero {
            predicates.cross_dot_with_work(anchor, edge, anchor, departure, work)
        } else {
            Ok(sign)
        }
    };
    let last = match side(previous)? {
        ExactSign::Negative => ExactSign::Positive,
        ExactSign::Positive => ExactSign::Negative,
        ExactSign::Zero => unreachable!("collinear nonzero tangents have nonzero dot product"),
    };
    let first = side(following)?;
    sector_value(
        predicates.orientation_with_work(anchor, following, previous, work)?,
        first,
        last,
        || predicates.cross_dot_with_work(anchor, following, anchor, previous, work),
    )
}

fn ring_spans<'a>(
    events: &'a events::OriginalEvents,
    path: &SourcePath,
) -> impl DoubleEndedIterator<Item = [u32; 2]> + 'a {
    let words = events.words();
    let find = |bound| {
        words.partition_point(
            |word| matches!(word.source(), SourceFragment::Edge { source, .. } if source < bound),
        )
    };
    #[expect(
        clippy::indexing_slicing,
        reason = "ordered source endpoints partition the same ascending word census"
    )]
    let words = &words[find(path.edges.start)..find(path.edges.end)];
    words
        .iter()
        .flat_map(|word| word.visits().array_windows::<2>().copied())
}

/// A semantic dart and the raw ring winding at its left germ.
///
/// Keep each visit to the anchor, including an original edge passing through
/// it. Only zero-length occurrences are absent from the directed current.
/// A right-side seed walks the original occurrences backward so a storage
/// reversal with a side flip reads the very same physical departure germ.
#[cfg(test)]
pub(in crate::geometry::topology::spherical) fn ring_departure(
    events: &events::OriginalEvents,
    path: &SourcePath,
    side: SurfaceSide,
) -> Result<Option<([u32; 2], i64)>> {
    ring_departure_with_work(events, path, side, &mut crate::work::Unmetered)
}

pub(in crate::geometry::topology::spherical) fn ring_departure_with_work(
    events: &events::OriginalEvents,
    path: &SourcePath,
    side: SurfaceSide,
    work: &mut impl crate::work::Work,
) -> Result<Option<([u32; 2], i64)>> {
    let spans = ring_spans(events, path);
    match side {
        SurfaceSide::Left => departure_winding(events, spans, work),
        SurfaceSide::Right => {
            Ok(
                departure_winding(events, spans.rev().map(|[a, b]| [b, a]), work)?
                    .map(|(dart, winding)| (dart, winding.wrapping_neg())),
            )
        },
    }
}

fn departure_winding<W: crate::work::Work>(
    events: &events::OriginalEvents,
    mut spans: impl Iterator<Item = [u32; 2]>,
    work: &mut W,
) -> Result<Option<([u32; 2], i64)>> {
    let Some(first @ [anchor, target]) = spans.next() else {
        return Ok(None);
    };
    let value = |previous, following, work: &mut W| {
        // The left germ of the departing dart is immediately counterclockwise
        // of its tangent. It is outside a sector ending there, or an empty
        // retrace sector. Settled IDs prove tangent identity without expanding
        // the same constructed crossing against itself.
        if previous == target || previous == following {
            return Ok(0);
        }
        if following == target {
            // Every nonempty sector beginning here contains the germ. Distinct
            // nodes can still have the same forward tangent, so distinguish
            // the collinear straight-through and empty cases geometrically.
            let [a, b, c] = [anchor, following, previous].map(|id| events.direction(id));
            let p = events.predicates();
            let turn = p.orientation_with_work(a, b, c, work)?;
            return Ok(i64::from(
                turn != ExactSign::Zero
                    || p.cross_dot_with_work(a, b, a, c, work)? == ExactSign::Negative,
            ));
        }
        departure_sector_value(
            events.predicates(),
            events.direction(anchor),
            events.direction(target),
            events.direction(following),
            events.direction(previous),
            work,
        )
    };
    let mut incoming = first;
    let mut winding = 0_i64;
    for outgoing in spans {
        work.charge_into_error(1)?;
        debug_assert_eq!(incoming[1], outgoing[0]);
        if outgoing[0] == anchor {
            winding = winding.wrapping_add(value(incoming[0], outgoing[1], work)?);
        }
        incoming = outgoing;
    }
    debug_assert_eq!(incoming[1], anchor);
    Ok(Some((
        first,
        winding.wrapping_add(value(incoming[0], target, work)?),
    )))
}

/// Bounded side of a settled simple ring contained in an open axis hemisphere.
/// The signed chart has positive orientation and takes minor arcs to straight
/// segments. At a lexicographic extreme the interior sector supplies the
/// ring direction, without integrating its surface area or building faces.
pub(in crate::geometry::topology::spherical) fn bounded_simple_ring_side(
    events: &events::OriginalEvents,
    path: &SourcePath,
) -> Result<Option<SurfaceSide>> {
    let Some(axes) = AXES.into_iter().find(|axes| {
        let depth = axes.depth();
        ring_spans(events, path).all(|[start, _]| {
            let bounds = events.direction(start).enclosure();
            let axis = depth.select(&bounds);
            if depth.is_negative() {
                axis.upper() < 0.0
            } else {
                axis.lower() > 0.0
            }
        })
    }) else {
        return Ok(None);
    };
    let mut spans = ring_spans(events, path);
    let Some([first, following]) = spans.next() else {
        return Ok(None);
    };
    let predicates = events.predicates();
    let direction = |id| events.direction(id);
    let mut extreme = (first, first, following);
    let mut previous = first;
    for [current, next] in spans {
        let ray = direction(current);
        let best = direction(extreme.1);
        let x = predicates.compare_projected_axis(axes, 0, ray, best)?;
        if x.is_lt()
            || (x.is_eq()
                && predicates
                    .compare_projected_axis(axes, 1, ray, best)?
                    .is_lt())
        {
            extreme = (previous, current, next);
        }
        previous = current;
    }
    let (before, pivot, after) = extreme;
    let before = if pivot == first { previous } else { before };
    Ok(
        match predicates.orientation(direction(before), direction(pivot), direction(after))? {
            ExactSign::Positive => Some(SurfaceSide::Left),
            ExactSign::Negative => Some(SurfaceSide::Right),
            ExactSign::Zero => None,
        },
    )
}

/// A settled closed ring is simple exactly when its nonconstant span starts
/// form a cycle of distinct events. Every self-contact has already become
/// a visit, including contacts within overlaps and in the middle of an edge.
pub(in crate::geometry::topology::spherical) fn ring_is_simple(
    events: &events::OriginalEvents,
    path: &SourcePath,
    visited: &mut [bool],
) -> bool {
    let mut count = 0_usize;
    for [start, _] in ring_spans(events, path) {
        #[expect(
            clippy::indexing_slicing,
            reason = "ring spans name settled events, and visit scratch has one slot per event"
        )]
        let seen = &mut visited[start as usize];
        if std::mem::replace(seen, true) {
            break;
        }
        count = count.wrapping_add(1);
    }
    // Clear just this ring's visited prefix, so unrelated event count is
    // charged once when allocating the scratch, not once per ring.
    let mut spans = ring_spans(events, path);
    for [start, _] in spans.by_ref().take(count) {
        #[expect(
            clippy::indexing_slicing,
            reason = "these are the same admitted event slots marked by the visited prefix"
        )]
        let seen = &mut visited[start as usize];
        *seen = false;
    }
    count >= 3 && spans.next().is_none()
}

#[cfg(test)]
#[rstest::rstest]
#[case::authored_equatorial_circuit("POLYGON((0 0,90 0,180 0,270 0,360 0,0 0))", true)]
#[case::zero_alias("POLYGON((0 0,360 0,0 0,0 0))", false)]
#[case::split_by_other_member(
    "GEOMETRYCOLLECTION(POLYGON((0 0,20 0,0 20,0 0)),LINESTRING(10 -2,10 2),POINT(15 0))",
    true
)]
#[case::through_edge("POLYGON((0 0,10 0,0 10,-10 0,15 0,0 0))", false)]
#[case::proper_crossing("POLYGON((0 0,10 10,0 10,10 0,0 0))", false)]
#[case::retraced_edge("POLYGON((0 0,10 0,-10 0,0 0))", false)]
fn settled_ring_simplicity(#[case] wkt: &str, #[case] expected: bool) {
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::{CoordinateAxes, Shape, TopologyDomain};

    let admit = |polygon: crate::geometry::Polygon| {
        Shape::Polygon(polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap())
    };
    let shape = match crate::io::parse_wkt(wkt).unwrap() {
        Shape::Polygon(polygon) => admit(polygon),
        Shape::GeometryCollection(members) => Shape::geometry_collection(
            members
                .iter()
                .map(|member| match member {
                    Shape::Polygon(polygon) => admit(polygon.clone()),
                    other @ (Shape::Point(_)
                    | Shape::MultiPoint(_)
                    | Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..)) => other.clone(),
                    Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
                })
                .collect(),
        )
        .unwrap(),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_)
        | Shape::Empty(..) => unreachable!("the fixture retains a polygon"),
        Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
    };
    let sources = SourceCatalog::collect(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        std::iter::once(&shape),
        CoordinateAxes::XY,
    )
    .unwrap();
    let events = events::OriginalEvents::build(&sources).unwrap();
    let path = &sources.paths[0];
    let mut visited = vec![false; events.events().len()];
    assert_eq!(ring_is_simple(&events, path, &mut visited), expected);
    assert!(!visited.into_iter().any(|flag| flag));
}

#[cfg(test)]
#[rstest::rstest]
#[case::through_edge("POLYGON((0 0,10 0,0 10,-10 0,15 0,0 0))", false)]
#[case::cancelled_current("POLYGON((0 0,10 0,-10 0,0 0))", true)]
fn ring_departure_counts_an_original_edge_passing_through_its_anchor(
    #[case] wkt: &str,
    #[case] cancelled: bool,
) {
    use super::super::atoms::AtomGeometry;
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordinateAxes, Polygon, Shape, TopologyDomain};

    // Both paths have winding one immediately left of the first dart. Only
    // the first also has nonzero current; the second traverses every span in
    // both directions and cannot bound occupied area.
    let Shape::Polygon(raw) = crate::io::parse_wkt(wkt).unwrap() else {
        unreachable!();
    };
    let shape = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        Vec::new(),
    ));
    let sources = SourceCatalog::collect(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        std::iter::once(&shape),
        CoordinateAxes::XY,
    )
    .unwrap();
    let events = events::OriginalEvents::build(&sources).unwrap();
    let path = &sources.paths[0];
    let (dart, value) = ring_departure(&events, path, SurfaceSide::Left)
        .unwrap()
        .unwrap();
    assert_eq!(dart, *events.words()[0].visits().first_chunk().unwrap());
    assert_eq!(value, 1);
    let atoms = events.atoms();
    let has_current = atoms.atoms().iter().any(|atom| {
        let AtomGeometry::Span(_) = atom.geometry else {
            return false;
        };
        let mut current = 0_i64;
        for &occurrence in atoms.occurrences(atom) {
            let [first, last] = events.occurrence_at_id(occurrence).endpoints;
            current = current.wrapping_add(if first < last { 1 } else { -1 });
        }
        current != 0
    });
    assert_eq!(has_current, !cancelled);
}

#[test]
fn original_winding_sectors_distinguish_departure_tangent_ties() {
    let predicates = Predicates::new().unwrap();
    let anchor = Direction::Native([0.0, 0.0, 1.0]);
    let east = Direction::Native([1.0, 0.0, 1.0]);
    let north = Direction::Native([0.0, 1.0, 1.0]);
    let west = Direction::Native([-1.0, 0.0, 1.0]);
    let northeast = Direction::Native([1.0, 0.125, 1.0]);
    let coords = CoordSeq::empty(crate::geometry::CoordinateAxes::XY);
    let ring = OriginalRing::prepare(GeographicFrame::crs84(), &coords).unwrap();
    for (visit, expected) in [
        ([east, north], 1),
        ([north, east], 0),
        ([east, west], 1),
        ([west, east], 0),
        ([east, east], 0),
    ] {
        assert_eq!(
            departure_sector_value(
                &predicates,
                anchor,
                east,
                visit[0],
                visit[1],
                &mut crate::work::Unmetered
            )
            .unwrap(),
            expected,
        );
        assert_eq!(
            ring.sector(anchor, visit[0], visit[1], northeast).unwrap(),
            expected,
        );
    }
}

/// Original current facts consumed together by first-encoding construction.
pub(super) struct RingEncoding {
    /// Normalized winding on the actual encoded current.
    pub(super) winding: RingWinding,
    /// True directed cancellation, independent of the arbitrary winding gauge.
    pub(super) retraces: bool,
}

/// Normalize the actual encoded fragment current from its original source ring.
///
/// `arcs` and `fragments` are aligned slices issued by the same graph builder for
/// precisely this path. True source halves carry no new original field record.
pub(super) fn encoding(
    frame: GeographicFrame,
    path: &SourcePath,
    arcs: &[Arc],
    fragments: &[SourceFragment],
) -> Result<RingEncoding> {
    let ring = OriginalRing::prepare(frame, &path.coordinates)?;
    let retraces = rings::cancels(&ring, frame, &path.coordinates)?;
    Ok(RingEncoding {
        winding: encoded_winding(&ring, path, arcs, fragments)?,
        retraces,
    })
}

fn encoded_winding(
    ring: &OriginalRing,
    path: &SourcePath,
    arcs: &[Arc],
    fragments: &[SourceFragment],
) -> Result<RingWinding> {
    let planes = ring.germ_planes()?;
    // A common open hemisphere makes each ribbon the bounded signed strip,
    // independently of the ring's global extent or chosen interior.
    for (arc, &fragment) in arcs.iter().zip(fragments) {
        let original = ring.fragment(path, fragment);
        let [a, b] = arc.endpoints.map(|endpoint| endpoint.ray);
        let [ax, ay, az] = a;
        let [bx, by, bz] = b;
        let center = Direction::Native([ax + bx, ay + by, az + bz]);
        for point in original
            .into_iter()
            .chain([Direction::Native(a), Direction::Native(b)])
        {
            if ring.predicates.dot(center, point)? != ExactSign::Positive {
                return Err(GeometryErrorKind::message(
                    "spherical encoding does not retain its original fragment hemisphere",
                ));
            }
        }
    }
    // Each nonzero germ or ribbon plane excludes at most two candidates. Actual
    // edge incidence is tested below; zero planes do not consume this bound.
    // The graph admitted its int32 native fragment count before this call, so
    // the complete candidate prefix is shorter than the prime family's period.
    let plane_count = planes.len().wrapping_add(arcs.len().wrapping_mul(5));
    for index in 0..plane_count.wrapping_mul(2).wrapping_add(1) {
        let reference = reference(index);
        let query = Direction::Native(reference);
        if !clear_germ(ring, &planes, query)? {
            continue;
        }
        let mut clear = true;
        for [a, b] in ring.edges() {
            if ring.predicates.on_minor_arc(a, b, query)? {
                clear = false;
                break;
            }
        }
        if !clear {
            continue;
        }
        let mut ribbon = 0_i64;
        for (arc, &fragment) in arcs.iter().zip(fragments) {
            let [a, b] = ring.fragment(path, fragment);
            let [ea, eb] = arc
                .endpoints
                .map(|endpoint| Direction::Native(endpoint.ray));
            if ring.predicates.on_minor_arc(ea, eb, query)? {
                clear = false;
                break;
            }
            for triangle in [[a, b, eb], [a, eb, ea]] {
                let Some(delta) = triangle_current(&ring.predicates, triangle, query)? else {
                    clear = false;
                    break;
                };
                ribbon = ribbon.wrapping_add(delta);
            }
            if !clear {
                break;
            }
        }
        if clear {
            return Ok(RingWinding::Seeded {
                reference,
                value: ring.winding(query)?.wrapping_sub(ribbon),
            });
        }
    }
    unreachable!("a nonzero plane meets at most two distinct reference-family points")
}

fn clear_germ(ring: &OriginalRing, planes: &[usize], query: Direction<'_>) -> Result<bool> {
    for &index in planes {
        if ring
            .predicates
            .orientation(ring.point(0), ring.point(index), query)?
            == ExactSign::Zero
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Signed bounded triangle, or absence when the reference is on its boundary.
///
/// Robust opposite-side exclusions precede the microscopic triangle's own
/// orientation; distant references need not resolve a codec connector's plane.
fn triangle_current(
    predicates: &Predicates,
    [a, b, c]: [Direction<'_>; 3],
    query: Direction<'_>,
) -> Result<Option<i64>> {
    let mut side = None;
    for [first, last] in [[a, b], [c, a], [b, c]] {
        let current = predicates.orientation(first, last, query)?;
        if current == ExactSign::Zero {
            if predicates.plane_is_zero(first, last)? {
                return Ok(Some(0));
            }
            if predicates.on_minor_arc(first, last, query)? {
                return Ok(None);
            }
            return Ok(Some(0));
        }
        if side.is_some_and(|previous| previous != current) {
            return Ok(Some(0));
        }
        side = Some(current);
    }
    let turn = predicates.orientation(a, b, c)?;
    Ok(Some(if side == Some(turn) {
        match turn {
            ExactSign::Negative => -1,
            ExactSign::Zero => 0,
            ExactSign::Positive => 1,
        }
    } else {
        0
    }))
}

/// Finite dyadic no-three-collinear family in a tiny cap about north.
///
/// The prime is 2^53−111. Three rational collinear parabola residues would yield
/// a primitive integer line with three roots over that prime field. Scaling
/// preserves this property, and the approximately unit rays need no normalization.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "u64 indices times the 53-bit step fit u128, and centered residues fit i64"
)]
fn reference(index: usize) -> [f64; 3] {
    const PRIME: u64 = 9_007_199_254_740_881;
    const CENTER: i64 = 4_503_599_627_370_440;
    const SCALE: f64 = 5.169_878_828_456_423e-26; // 2^-84
    let index = u64::try_from(index).expect("native input indices fit u64");
    let m = ((u128::from(PRIME / 3) + u128::from(index) * u128::from(PRIME / 5))
        % u128::from(PRIME)) as u64;
    let square = (u128::from(m) * u128::from(m) % u128::from(PRIME)) as u64;
    [
        (i64::try_from(m).expect("53-bit residue") - CENTER) as f64 * SCALE,
        (i64::try_from(square).expect("53-bit residue") - CENTER) as f64 * SCALE,
        1.0,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::types::SurfaceRing;
    use crate::geometry::{CoordinateAxes, Polygon, Shape, TopologyDomain};

    #[rstest::rstest]
    #[case::tiny_island("POLYGON((0 0,1e-322 0,0 1e-322,0 0))", true)]
    #[case::tiny_complement("POLYGON((0 0,0 1e-322,1e-322 0,0 0))", true)]
    #[case::erased_bowtie("POLYGON((0 0,1e-322 1e-322,0 1e-322,1e-322 0,0 0))", false)]
    #[case::straight_subdivision("POLYGON((0 0,1 0,2 0,0 2,0 0))", true)]
    #[case::retraced_corner("POLYGON((0 0,2 0,1 0,0 2,0 0))", false)]
    #[case::hemisphere("POLYGON((0 0,90 0,180 0,-90 0,0 0))", true)]
    #[case::repeated_anchor("POLYGON((0 0,2 2,-2 2,0 0,2 -2,-2 -2,0 0))", false)]
    #[case::pole_join("POLYGON((0 80,0 90,180 80,90 0,0 80))", true)]
    fn validity_uses_original_arcs_before_the_first_codec(
        #[case] wkt: &str,
        #[case] expected: bool,
    ) {
        let frame = GeographicFrame::crs84();
        let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
            panic!("polygon fixture");
        };
        let shape = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            [&shape].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let events = events::OriginalEvents::build(&sources).unwrap();
        let mut visited = vec![false; events.events().len()];
        assert_eq!(
            ring_is_simple(&events, &sources.paths[0], &mut visited),
            expected
        );
    }
}
