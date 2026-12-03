//! Original-law axis separation, contacts, connected hosts and anchored half-fans.
//!
//! This sufficient relation uses the existing selected originals. Native ray
//! interpolation is a practical positioning of the original angular curves;
//! no dyadic ray-plane equality or target chord supplies their common locus.

use super::super::RegionSource as _;
use super::contacts::{CarrierPoint, ContactEvent};
use super::input::CoverageGroup;
use super::interfaces::{
    OriginalContactRotation, OriginalDeparture, OriginalHostFaces, OriginalHostGerm,
    OriginalPairRelations,
};
use super::projection::{OriginalPointLocations, OriginalRootLocation};
use super::relation::PairSide;
use super::shared::{self, CarrierInterval, ObservedSharedInterval, OriginalRootInterval};
use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::graph::{CellTopology, forward_dart};
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;
use crate::geometry::{
    ExactRational, GeometryErrorKind, OriginalSource, Point, TopologyDomain, same_point,
    same_topological_coordinate,
};

mod carrier;
mod periodic;
mod projected;
pub(super) use periodic::retain as retain_periodic_chart;
pub(super) use projected::retain as retain_projected;

/// One whole original-bearing physical interface in its native forward direction.
struct Span {
    native: usize,
    nodes: [u32; 2],
    /// Genuine selected original records; conditioning endpoints carry no weight.
    records: [bool; 2],
    /// Native evaluator endpoints in the issuer-qualified common axis frame.
    /// Genuine original record weight is retained separately.
    points: [Point; 2],
    roots: Vec<OriginalRootInterval>,
    /// Original and conditioned longitude cover without an admitted geometry clock.
    unstationed: Option<[f64; 2]>,
}

impl Span {
    /// Matching departures in native order; a closed span can match twice.
    fn endpoints_at(&self, target: u32) -> impl Iterator<Item = bool> {
        let [first, last] = self.nodes;
        [(false, first), (true, last)]
            .into_iter()
            .filter(move |&(_, node)| node == target)
            .map(|(at_end, _)| at_end)
    }

    /// Original endpoint records, with their native departure and axis position.
    /// Conditioning endpoints alone do not nominate independently owned contacts.
    fn original_endpoints(&self) -> impl Iterator<Item = (usize, u32, Point)> {
        self.records
            .into_iter()
            .zip(self.nodes)
            .zip(self.points)
            .enumerate()
            .filter_map(|(side, ((record, node), point))| record.then_some((side, node, point)))
    }
}

/// Selected original boundary, with no unaccounted residual or branch.
struct Boundary {
    spans: Vec<Span>,
    /// Complete horizontal range in that same source-law frame.
    abscissa: [f64; 2],
    /// Native fan/side order relative to the issuer's common coordinate basis.
    native_reversed: bool,
}

/// Retain ordinary separation, shared edges or native-sector point contacts.
///
/// Unknown source restrictions or unanchored contacts stay with the general
/// original-pair controller. Selected complement is checked at the actual native
/// original face owner before any opposite-side host is retained.
// Literal original angular coordinates define this source law.
pub(super) fn retain(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Option<OriginalPairRelations>> {
    let (TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame)) =
        coordinates.source_domain()
    else {
        return Ok(None);
    };
    let (TopologyDomain::Chart(target) | TopologyDomain::Spherical(target)) =
        coordinates.target_domain()
    else {
        return Ok(None);
    };
    if !coordinates.is_coordinate_identity() || frame != target {
        return Ok(None);
    }
    let (Some(a), Some(b)) = (
        boundary_for_axis(carrier, frame, true)?,
        boundary_for_axis(foreign, frame, true)?,
    ) else {
        return Ok(None);
    };
    if a.abscissa[0].min(b.abscissa[0]) + frame.longitude().half_period()
        <= a.abscissa[1].max(b.abscissa[1])
    {
        return Ok(None);
    }
    let groups = [carrier, foreign];
    if let Some(banks) = longitude_banks(&a, &b) {
        return retain_banks(groups, [a, b], frame, banks);
    }
    if carrier.geometry.has_area()
        && foreign.geometry.has_area()
        && let Some(carrier_lower) = opposite_equatorial_sides(&a, &b)
    {
        return retain_banks(groups, [a, b], frame, Banks::Equator { carrier_lower });
    }
    retain_separate_slabs(groups, [a, b], frame)
}

#[derive(Clone, Copy)]
enum Banks {
    Meridian {
        axis: f64,
        carrier_lower: bool,
        separated: bool,
    },
    Equator {
        carrier_lower: bool,
    },
}

fn longitude_banks(a: &Boundary, b: &Boundary) -> Option<Banks> {
    let (axis, next, carrier_lower) = if a.abscissa[1] <= b.abscissa[0] {
        (a.abscissa[1], b.abscissa[0], true)
    } else if b.abscissa[1] <= a.abscissa[0] {
        (b.abscissa[1], a.abscissa[0], false)
    } else {
        return None;
    };
    Some(Banks::Meridian {
        axis,
        carrier_lower,
        separated: axis < next,
    })
}

/// Split only at a positive gap in complete native span longitude enclosures.
/// No connected boundary or incident fan can straddle such a gap.
fn longitude_slabs(mut boundary: Boundary) -> Vec<Boundary> {
    let range = |span: &Span| {
        let [lo, hi] = ordered(span.points[0].x, span.points[1].x);
        span.unstationed
            .map_or([lo, hi], |[a, b]| [lo.min(a), hi.max(b)])
    };
    boundary.spans.sort_unstable_by(|a, b| {
        range(a)[0]
            .total_cmp(&range(b)[0])
            .then(a.native.cmp(&b.native))
    });
    let mut slabs: Vec<Boundary> = Vec::new();
    for span in boundary.spans {
        let [lo, hi] = range(&span);
        if let Some(last) = slabs.last_mut()
            && lo <= last.abscissa[1]
        {
            last.abscissa[1] = last.abscissa[1].max(hi);
            last.spans.push(span);
        } else {
            slabs.push(Boundary {
                spans: vec![span],
                abscissa: [lo, hi],
                native_reversed: boundary.native_reversed,
            });
        }
    }
    slabs
}

/// Each pair must touch on one meridian and have a strict gap to every other
/// pair. The opposite open side *within this slab* connects to the exterior:
/// follow a longitude in it to the pole, outside all ordinary source arcs.
/// With this tighter width bound both native opposite-face probes are also
/// outside every slab. A selected complement therefore cannot receive an
/// invented exterior. All source record, host and rotation tests remain local
/// to the unchanged complete groups, not reconstructed polygon pieces.
fn retain_separate_slabs(
    groups: [&CoverageGroup; 2],
    [a, b]: [Boundary; 2],
    frame: GeographicFrame,
) -> Result<Option<OriginalPairRelations>> {
    if a.abscissa[1].max(b.abscissa[1]) - a.abscissa[0].min(b.abscissa[0])
        >= frame.longitude().half_period() / 2.0
        || !groups
            .iter()
            .all(|group| group.geometry.has_multiple_areal_components())
    {
        return Ok(None);
    }
    let a = longitude_slabs(a);
    if a.len() < 2 {
        return Ok(None);
    }
    let b = longitude_slabs(b);
    if a.len() != b.len() {
        return Ok(None);
    }
    let mut previous = f64::NEG_INFINITY;
    // Establish the decomposition before asking a local stored-node check to
    // report a geometry error. Failed nominations keep the ordinary fallback.
    for (a, b) in a.iter().zip(&b) {
        if previous >= a.abscissa[0].min(b.abscissa[0])
            || !matches!(
                longitude_banks(a, b),
                Some(Banks::Meridian {
                    separated: false,
                    ..
                })
            )
        {
            return Ok(None);
        }
        previous = a.abscissa[1].max(b.abscissa[1]);
    }
    let mut all = OriginalPairRelations {
        contacts: Vec::new(),
        shared: Vec::new(),
        hosts: Vec::new(),
        rotations: Vec::new(),
    };
    for (a, b) in a.into_iter().zip(b) {
        let banks = longitude_banks(&a, &b).expect("every local bank is certified above");
        let Some(local) = retain_banks(groups, [a, b], frame, banks)? else {
            return Ok(None);
        };
        let offset = all.contacts.len();
        all.contacts.extend(local.contacts);
        all.rotations
            .extend(local.rotations.into_iter().map(|mut rotation| {
                // Each local index addresses a contact in the just-appended suffix.
                rotation.contact = offset.wrapping_add(rotation.contact);
                rotation
            }));
        all.shared.extend(local.shared);
        all.hosts.extend(local.hosts);
    }
    Ok(Some(all))
}

fn retain_banks(
    [carrier, foreign]: [&CoverageGroup; 2],
    [a, b]: [Boundary; 2],
    frame: GeographicFrame,
    banks: Banks,
) -> Result<Option<OriginalPairRelations>> {
    let (axis, carrier_lower, separated, equator) = match banks {
        Banks::Meridian {
            axis,
            carrier_lower,
            separated,
        } => (axis, carrier_lower, separated, false),
        Banks::Equator { carrier_lower } => (0.0, carrier_lower, false, true),
    };
    // Unstationed conditioning fragments can establish a longitude halfspace,
    // but must not lend any point or root clock on the common axis.
    if [&a, &b].into_iter().flat_map(|b| &b.spans).any(|span| {
        span.unstationed
            .is_some_and(|[lo, hi]| equator || (lo <= axis && axis <= hi))
    }) {
        return Ok(None);
    }
    if equator && (!equatorial_axis_laws(carrier, &a) || !equatorial_axis_laws(foreign, &b)) {
        return Ok(None);
    }
    let step = frame.longitude().half_period() / 2.0;
    let opposite = |lower: bool| {
        if equator {
            Point::new_raw_xy(
                0.0,
                if lower {
                    -frame.pole() / 2.0
                } else {
                    frame.pole() / 2.0
                },
            )
        } else {
            Point::new_raw_xy(axis + if lower { step } else { -step }, 0.0)
        }
    };
    let (Some(a_outside), Some(b_outside)) = (
        outside_face(carrier, opposite(carrier_lower))?,
        outside_face(foreign, opposite(!carrier_lower))?,
    ) else {
        // Identical boundaries can select the complementary connected region.
        return Ok(None);
    };
    if separated {
        // The complete original laws stay in disjoint longitude halfspaces.
        // The opposite open hemisphere is connected and has no carrier
        // boundary, so the actual unselected face query supplies one host for
        // every foreign germ. No contact or shared slot is invented for a small
        // positive gap; later grid positioning must still preserve separation.
        return Ok(Some(OriginalPairRelations {
            contacts: Vec::new(),
            shared: Vec::new(),
            hosts: b
                .spans
                .iter()
                .map(|span| OriginalHostGerm {
                    foreign: [0, 1].map(|side| OriginalGeometryLocation::NativeSpan {
                        span: span.native,
                        parameter: endpoint(side),
                    }),
                    faces: OriginalHostFaces::Sides([a_outside; 2]),
                })
                .collect(),
            rotations: Vec::new(),
        }));
    }
    let [a, b] = if equator {
        let mut boundaries = [a, b];
        for boundary in &mut boundaries {
            rotate_axis_frame(boundary);
        }
        boundaries
    } else {
        [a, b]
    };
    retain_axis(
        [carrier, foreign],
        [a, b],
        axis,
        carrier_lower,
        [a_outside, b_outside],
        None,
        |side, span, ordinate| {
            let source = match side {
                PairSide::Carrier => carrier,
                PairSide::Foreign => foreign,
            };
            let point = if equator {
                [ExactRational::from_f64(ordinate), ExactRational::zero()]
            } else {
                [
                    ExactRational::from_f64(axis),
                    ExactRational::from_f64(ordinate),
                ]
            };
            source.project_geometry(span.native, &point)
        },
        |observed, foreign_native, stations| {
            let retained =
                shared::retain_native_angular_axis(observed, carrier, foreign, foreign_native);
            Ok(Some(if equator {
                shared::RetainedSharedInterval::Equator(retained, stations)
            } else {
                shared::RetainedSharedInterval::Meridian(retained)
            }))
        },
    )
}

/// Complete original laws stay in opposite hemispheres. Minor spherical arcs
/// are positive combinations of their endpoint rays, so latitude sign is a whole
/// curve property; this makes no constant-latitude claim away from the equator.
fn opposite_equatorial_sides(a: &Boundary, b: &Boundary) -> Option<bool> {
    let north = |boundary: &Boundary| {
        boundary
            .spans
            .iter()
            .flat_map(|span| span.points)
            .all(|point| point.y >= 0.0)
    };
    let south = |boundary: &Boundary| {
        boundary
            .spans
            .iter()
            .flat_map(|span| span.points)
            .all(|point| point.y <= 0.0)
    };
    if north(a) && south(b) {
        Some(true)
    } else if south(a) && north(b) {
        Some(false)
    } else {
        None
    }
}

/// A rounded native endpoint pair cannot turn a non-equatorial root into an axis.
// Zero latitude is the declared original equator.
fn equatorial_axis_laws(group: &CoverageGroup, boundary: &Boundary) -> bool {
    boundary
        .spans
        .iter()
        .filter(|span| span.points.iter().all(|point| point.y == 0.0))
        .all(|span| {
            span.roots
                .iter()
                .all(|root| match group.source.catalog().source_root(root.root) {
                    Some(
                        RootSourceData::ChartEdge { points, .. }
                        | RootSourceData::SphericalEdge { points, .. },
                    ) => points.iter().all(|point| point.y == 0.0),
                    _ => false,
                })
        })
}

/// A positive quarter-turn preserves native fan and transverse-side orientation.
fn rotate_axis_frame(boundary: &mut Boundary) {
    boundary.abscissa = [f64::INFINITY, f64::NEG_INFINITY];
    for span in &mut boundary.spans {
        for point in &mut span.points {
            *point = point.with_xy_raw(-point.y, point.x);
            boundary.abscissa = [
                boundary.abscissa[0].min(point.x),
                boundary.abscissa[1].max(point.x),
            ];
        }
    }
}

/// Assemble original records, native half-fans and hosts on a qualified axis.
///
/// Each issuer establishes complete boundary laws in one orientation-preserving
/// common axis frame and lends the actual opposite connected native faces. The
/// ordinates identify original records only after that law; rounded comparison
/// chords cannot issue a boundary. Interval qualification separately owns every
/// source's geometric clock and retains no field or endpoint preference.
#[expect(
    clippy::float_cmp,
    reason = "the issuer supplies original record keys in its qualified axis frame"
)]
fn retain_axis(
    groups: [&CoverageGroup; 2],
    boundaries: [Boundary; 2],
    axis: f64,
    carrier_west: bool,
    outside: [super::interfaces::OriginalCoverageFace; 2],
    seam: Option<[f64; 2]>,
    mut native_at: impl FnMut(PairSide, &Span, f64) -> Result<ExactRational>,
    mut qualify: impl FnMut(
        ObservedSharedInterval,
        CarrierInterval,
        [f64; 2],
    ) -> Result<Option<shared::RetainedSharedInterval>>,
) -> Result<Option<OriginalPairRelations>> {
    let [carrier, foreign] = groups;
    let [a, b] = boundaries;
    let [a_outside, b_outside] = outside;
    let axis_span = |span: &Span| {
        span.points
            .iter()
            .all(|point| same_topological_coordinate(point.x, axis))
    };
    let same_station = |a, b| {
        a == b || seam.is_some_and(|[low, high]| (a == low && b == high) || (a == high && b == low))
    };
    check_original_records(&a, &b, axis, same_station)?;
    check_original_records(&b, &a, axis, same_station)?;
    let mut locate = |side, span: &Span, ordinate| {
        if ordinate == span.points[0].y {
            Ok(ExactRational::zero())
        } else if ordinate == span.points[1].y {
            Ok(ExactRational::one())
        } else {
            native_at(side, span, ordinate)
        }
    };
    let mut common = Vec::new();
    let mut shared = Vec::new();
    for first in a.spans.iter().filter(|span| axis_span(span)) {
        let [lo, hi] = ordered(first.points[0].y, first.points[1].y);
        for second in b.spans.iter().filter(|span| axis_span(span)) {
            let [lower, upper] = ordered(second.points[0].y, second.points[1].y);
            if lo.max(lower) >= hi.min(upper) {
                continue;
            }
            let lower = lo.max(lower);
            let upper = hi.min(upper);
            let reverse = (first.points[0].y < first.points[1].y)
                != (second.points[0].y < second.points[1].y);
            let stations = if first.points[0].y < first.points[1].y {
                [lower, upper]
            } else {
                [upper, lower]
            };
            let [first_start, first_end] =
                stations.map(|ordinate| locate(PairSide::Carrier, first, ordinate));
            let first_parameters = [first_start?, first_end?];
            let [foreign_start, foreign_end] =
                stations.map(|ordinate| locate(PairSide::Foreign, second, ordinate));
            let foreign_parameters = [foreign_start?, foreign_end?];
            let foreign_roots = second
                .roots
                .iter()
                .map(|root| {
                    let [start, end] = foreign_parameters
                        .each_ref()
                        .map(|parameter| original_parameter(foreign, second, root, parameter));
                    Ok(OriginalRootInterval {
                        root: root.root,
                        parameters: [start?, end?],
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let observed = ObservedSharedInterval {
                carriers: vec![CarrierInterval {
                    span: first.native,
                    parameters: first_parameters,
                }],
                foreign: foreign_roots,
                foreign_native: Vec::new(),
            };
            let foreign_native = CarrierInterval {
                span: second.native,
                parameters: foreign_parameters,
            };
            let Some(interval) = qualify(observed, foreign_native, stations)? else {
                return Ok(None);
            };
            shared.push(interval);
            common.push((first, second, reverse));
        }
    }
    let mut contacts: Vec<(ContactEvent, [u32; 2])> = Vec::new();
    let mut rotations = Vec::new();
    // The common axis is the only possible cross-group contact locus. Every
    // actual original node there needs a shared departure or an independently
    // identified native sector on both originals.
    for first in &a.spans {
        for (end, node, point) in first.original_endpoints() {
            if point.x != axis {
                continue;
            }
            for second in &b.spans {
                for (other, foreign_node, foreign_point) in second.original_endpoints() {
                    if foreign_point.x != axis || !same_station(foreign_point.y, point.y) {
                        continue;
                    }
                    let node_pair = [node, foreign_node];
                    if contacts.iter().any(|(_, nodes)| *nodes == node_pair) {
                        continue;
                    }
                    let mut anchors = common.iter().filter_map(|&(left, right, reverse)| {
                        let at_end = left.endpoints_at(node_pair[0]).next()?;
                        let peer = at_end ^ reverse;
                        let [first_node, last_node] = right.nodes;
                        if (if peer { last_node } else { first_node }) != node_pair[1] {
                            return None;
                        }
                        let [first, last] = left.points;
                        let up = if at_end {
                            first.y > last.y
                        } else {
                            last.y > first.y
                        };
                        Some((up, [
                            dart(left.native, usize::from(at_end)),
                            dart(right.native, usize::from(peer)),
                        ]))
                    });
                    let Some(first_anchor) = anchors.next() else {
                        let (Some(left), Some(right)) = (
                            opposite_sector_fan(
                                carrier,
                                &a,
                                dart(first.native, end),
                                axis,
                                carrier_west,
                                a_outside,
                            ),
                            opposite_sector_fan(
                                foreign,
                                &b,
                                dart(second.native, other),
                                axis,
                                !carrier_west,
                                b_outside,
                            ),
                        ) else {
                            return Ok(None);
                        };
                        let fans = if carrier_west {
                            [(PairSide::Foreign, right), (PairSide::Carrier, left)]
                        } else {
                            [(PairSide::Carrier, left), (PairSide::Foreign, right)]
                        };
                        let slots = fans
                            .into_iter()
                            .flat_map(|(side, fan)| {
                                fan.into_iter()
                                    .map(move |dart| vec![OriginalDeparture { side, dart }])
                            })
                            .collect();
                        rotations.push(OriginalContactRotation {
                            contact: contacts.len(),
                            native_reversed: [a.native_reversed, b.native_reversed],
                            slots,
                        });
                        contacts.push((contact_event(&a, &b, node_pair), node_pair));
                        continue;
                    };
                    let (up, [left_dart, right_dart], down) = match anchors.next() {
                        None => (first_anchor.0, first_anchor.1, None),
                        Some(second) if first_anchor.0 != second.0 && anchors.next().is_none() => {
                            let (up, down) = if first_anchor.0 {
                                (first_anchor.1, second.1)
                            } else {
                                (second.1, first_anchor.1)
                            };
                            (true, up, Some(down))
                        },
                        Some(_) => return Ok(None),
                    };
                    let left_fan = axis_rotation(carrier, &a, left_dart);
                    let right_fan = axis_rotation(foreign, &b, right_dart);
                    let ([_, left_tail @ ..], [_, right_tail @ ..]) =
                        (left_fan.as_slice(), right_fan.as_slice())
                    else {
                        return Ok(None);
                    };
                    let anchors_match = |fan: &[u32], boundary: &Boundary, first, opposite| {
                        let mut on_axis = fan.iter().copied().filter(|&dart| {
                            boundary
                                .spans
                                .iter()
                                .any(|span| span.native == (dart / 2) as usize && axis_span(span))
                        });
                        on_axis.next() == Some(first)
                            && on_axis.next() == opposite
                            && on_axis.next().is_none()
                    };
                    if !anchors_match(&left_fan, &a, left_dart, down.map(|[left, _]| left))
                        || !anchors_match(&right_fan, &b, right_dart, down.map(|[_, right]| right))
                    {
                        // An additional unpaired axis branch needs its actual
                        // one-sided sector relation rather than a guessed slot.
                        return Ok(None);
                    }
                    // successor(twin) walks clockwise: from up the east half
                    // precedes west; from down the west half precedes east.
                    let carrier_first = if up { !carrier_west } else { carrier_west };
                    let mut slots = vec![vec![
                        OriginalDeparture {
                            side: PairSide::Carrier,
                            dart: left_dart,
                        },
                        OriginalDeparture {
                            side: PairSide::Foreign,
                            dart: right_dart,
                        },
                    ]];
                    let mut append = |side, fan: &[u32]| {
                        slots.extend(
                            fan.iter()
                                .map(|&dart| vec![OriginalDeparture { side, dart }]),
                        );
                    };
                    if let Some([left_down, right_down]) = down {
                        let (east_side, east, east_down, west_side, west, west_down) =
                            if carrier_west {
                                (
                                    PairSide::Foreign,
                                    right_fan.as_slice(),
                                    right_down,
                                    PairSide::Carrier,
                                    left_fan.as_slice(),
                                    left_down,
                                )
                            } else {
                                (
                                    PairSide::Carrier,
                                    left_fan.as_slice(),
                                    left_down,
                                    PairSide::Foreign,
                                    right_fan.as_slice(),
                                    right_down,
                                )
                            };
                        let (
                            [_, east_interior @ .., east_anchor],
                            [_, west_anchor, west_interior @ ..],
                        ) = (east, west)
                        else {
                            return Ok(None);
                        };
                        if *east_anchor != east_down || *west_anchor != west_down {
                            return Ok(None);
                        }
                        append(east_side, east_interior);
                        slots.push(vec![
                            OriginalDeparture {
                                side: PairSide::Carrier,
                                dart: left_down,
                            },
                            OriginalDeparture {
                                side: PairSide::Foreign,
                                dart: right_down,
                            },
                        ]);
                        slots.extend(west_interior.iter().map(|&dart| {
                            vec![OriginalDeparture {
                                side: west_side,
                                dart,
                            }]
                        }));
                    } else if carrier_first {
                        append(PairSide::Carrier, left_tail);
                        append(PairSide::Foreign, right_tail);
                    } else {
                        append(PairSide::Foreign, right_tail);
                        append(PairSide::Carrier, left_tail);
                    }
                    rotations.push(OriginalContactRotation {
                        contact: contacts.len(),
                        native_reversed: [a.native_reversed, b.native_reversed],
                        slots,
                    });
                    contacts.push((contact_event(&a, &b, node_pair), node_pair));
                }
            }
        }
    }
    let mut hosts = Vec::new();
    for span in &b.spans {
        let mut faces = [a_outside; 2];
        if axis_span(span) {
            let mut shared_faces = None;
            let mut covered = Vec::new();
            for &(first, _, reverse) in common
                .iter()
                .filter(|(_, second, _)| second.native == span.native)
            {
                let mut current = carrier.original_span_faces(first.native);
                if reverse ^ a.native_reversed ^ b.native_reversed {
                    current.reverse();
                }
                if shared_faces.is_some_and(|previous| previous != current) {
                    // A changing original carrier face needs an actual split;
                    // one conditioning fragment cannot stand for its siblings.
                    return Ok(None);
                }
                shared_faces = Some(current);
                let [lo, hi] = ordered(first.points[0].y, first.points[1].y);
                let [lower, upper] = ordered(span.points[0].y, span.points[1].y);
                covered.push([lo.max(lower), hi.min(upper)]);
            }
            if let Some(current) = shared_faces {
                covered.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
                let [mut limit, upper] = ordered(span.points[0].y, span.points[1].y);
                for [lower, next] in covered {
                    if lower > limit {
                        return Ok(None);
                    }
                    limit = limit.max(next);
                }
                if limit < upper {
                    return Ok(None);
                }
                faces = current;
            } else {
                // An axis interval disjoint from all carrier axis intervals has
                // the connected opposite-region face on both sides.
                let [lo, hi] = ordered(span.points[0].y, span.points[1].y);
                if a.spans.iter().any(|other| {
                    other
                        .points
                        .iter()
                        .zip(other.records)
                        .any(|(p, record)| record && p.x == axis && p.y > lo && p.y < hi)
                }) {
                    return Ok(None);
                }
            }
        }
        hosts.push(OriginalHostGerm {
            foreign: [0, 1].map(|side| OriginalGeometryLocation::NativeSpan {
                span: span.native,
                parameter: endpoint(side),
            }),
            faces: OriginalHostFaces::Sides(faces),
        });
    }
    Ok(Some(OriginalPairRelations {
        contacts: contacts.into_iter().map(|(event, _)| event).collect(),
        shared,
        hosts,
        rotations,
    }))
}

/// Stored matching is independent of conditioning cuts in either native atlas.
#[expect(
    clippy::float_cmp,
    reason = "genuine original record keys are compared in the issuer-qualified common frame"
)]
fn check_original_records(
    a: &Boundary,
    b: &Boundary,
    axis: f64,
    same_station: impl Fn(f64, f64) -> bool,
) -> Result<()> {
    for span in &a.spans {
        for (point, record) in span.points.into_iter().zip(span.records) {
            if !record || point.x != axis {
                continue;
            }
            let on_boundary = b.spans.iter().any(|other| {
                let [lo, hi] = ordered(other.points[0].y, other.points[1].y);
                other.points.iter().all(|point| point.x == axis)
                    && ((lo <= point.y && point.y <= hi)
                        || same_station(point.y, lo)
                        || same_station(point.y, hi))
            });
            let matched_record = b.spans.iter().any(|other| {
                other
                    .points
                    .iter()
                    .zip(other.records)
                    .any(|(other, record)| {
                        record && other.x == axis && same_station(other.y, point.y)
                    })
            });
            if on_boundary && !matched_record {
                return Err(GeometryErrorKind::InvalidCoverage {
                    operation: "MVTSource",
                }
                .into());
            }
        }
    }
    Ok(())
}

/// Native/Root clocks compose only through their actual geometric evaluator law.
fn original_parameter(
    group: &CoverageGroup,
    span: &Span,
    root: &OriginalRootInterval,
    parameter: &ExactRational,
) -> Result<ExactRational> {
    if parameter.is_zero() {
        return Ok(root.parameters[0].clone());
    }
    if parameter.is_one() {
        return Ok(root.parameters[1].clone());
    }
    match &group.source {
        OriginalSource::Planar(_) | OriginalSource::Chart(_) => root.parameters[0].try_add(
            &root.parameters[1]
                .try_subtract(&root.parameters[0])?
                .try_product(parameter)?,
        ),
        OriginalSource::Spherical(_) => {
            let point = group.sample_geometry(span.native, parameter)?;
            let curve = crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                group
                    .source
                    .catalog()
                    .source_root(root.root)
                    .expect("admitted original root"),
                None,
            )?;
            Ok(ExactRational::from_f64(curve.projection_parameter(
                Point::new_raw_xy(point[0].round()?, point[1].round()?),
            )?))
        },
    }
}

/// Preserve all original contributors at one pair of genuine native nodes.
fn contact_event(a: &Boundary, b: &Boundary, [carrier, foreign]: [u32; 2]) -> ContactEvent {
    ContactEvent {
        carrier: a
            .spans
            .iter()
            .flat_map(|span| {
                span.endpoints_at(carrier).map(move |at_end| CarrierPoint {
                    span: span.native,
                    parameter: endpoint(usize::from(at_end)),
                })
            })
            .collect(),
        carrier_originals: Vec::new(),
        foreign: b
            .spans
            .iter()
            .flat_map(|span| {
                span.endpoints_at(foreign)
                    .map(move |at_end| OriginalPointLocations {
                        roots: span
                            .roots
                            .iter()
                            .map(|root| {
                                let [first, last] = &root.parameters;
                                OriginalRootLocation {
                                    root: root.root,
                                    parameter: if at_end { last } else { first }.clone(),
                                }
                            })
                            .collect(),
                        originals: vec![OriginalGeometryLocation::NativeSpan {
                            span: span.native,
                            parameter: endpoint(usize::from(at_end)),
                        }],
                    })
            })
            .collect(),
    }
}

/// Cut a strict half-fan at its source-law-qualified opposite native sector.
///
/// The complete source laws put every departure's interior strictly on one
/// side. A sole opposite connected-face sector fixes the cut directly. With
/// repeated face IDs, complete affine original germs can instead identify the
/// unique clockwise wrap through the opposite half-plane. Axis departures or
/// unavailable germ laws retain their source obligation.
#[expect(
    clippy::float_cmp,
    reason = "literal original angular coordinates define this source-law halfspace"
)]
fn opposite_sector_fan(
    group: &CoverageGroup,
    boundary: &Boundary,
    start: u32,
    axis: f64,
    west: bool,
    outside: super::interfaces::OriginalCoverageFace,
) -> Option<Vec<u32>> {
    let mut fan = axis_rotation(group, boundary, start);
    let mut gaps = Vec::new();
    let departures = fan.iter().copied();
    for (index, (dart, next)) in departures
        .clone()
        .zip(departures.cycle().skip(1))
        .enumerate()
    {
        let span = boundary
            .spans
            .iter()
            .find(|span| span.native == (dart / 2) as usize)
            .expect("every selected departure belongs to this complete boundary");
        let reverse = dart & 1 != 0;
        let [first, last] = span.points;
        let (origin, peer) = if reverse {
            (last, first)
        } else {
            (first, last)
        };
        if origin.x != axis || if west { peer.x >= axis } else { peer.x <= axis } {
            return None;
        }
        // successor(twin) bounds the sector on this departure's right.
        let [left, right] = group.original_span_faces(span.native);
        let face = if !reverse ^ boundary.native_reversed {
            right
        } else {
            left
        };
        if face == outside {
            gaps.push((index, dart, next));
        }
    }
    let gap = if let [(gap, ..)] = gaps.as_slice() {
        *gap
    } else {
        let mut selected = None;
        for (index, dart, next) in gaps {
            if affine_germ_wrap(group, boundary, dart, next)? && selected.replace(index).is_some() {
                return None;
            }
        }
        selected?
    };
    // A cut after the final departure rotates by the full fan, also an identity.
    fan.rotate_left(gap.wrapping_add(1));
    Some(fan)
}

/// Exact original affine germs identify the long clockwise sector, not a chord
/// approximation to a nonlinear curve. The issuer's comparison map preserves
/// orientation; the native fan supplies adjacency and the actual connected face.
#[expect(
    clippy::float_cmp,
    reason = "these are genuine same-node original affine records, not proximity matches"
)]
fn affine_germ_wrap(
    group: &CoverageGroup,
    boundary: &Boundary,
    first: u32,
    next: u32,
) -> Option<bool> {
    use crate::geometry::numerics::product::ExactSign;
    use crate::geometry::segments::stored_orientation_sign;

    if matches!(&group.source, OriginalSource::Spherical(_)) {
        return None;
    }
    let germ = |dart: u32| {
        let span = boundary
            .spans
            .iter()
            .find(|span| span.native == (dart / 2) as usize)?;
        let root = span.roots.first()?;
        let points = match group.source.catalog().source_root(root.root)? {
            RootSourceData::PlanarEdge(points) | RootSourceData::ChartEdge { points, .. } => points,
            RootSourceData::SphericalEdge { .. } | RootSourceData::Point(_) => return None,
        };
        let [start, end] = &root.parameters;
        let parameter = if dart & 1 == 0 { start } else { end };
        let [first, last] = points;
        if parameter.is_zero() {
            Some([first, last])
        } else if parameter.is_one() {
            Some([last, first])
        } else {
            None
        }
    };
    let [origin, a] = germ(first)?;
    let [other, b] = germ(next)?;
    if origin.x != other.x || origin.y != other.y {
        return None;
    }
    // All departures lie in one strict half-plane. Clockwise interior sectors
    // are shorter than a half-turn; only the opposite wrap has positive cross.
    Some(matches!(
        stored_orientation_sign(origin.x, origin.y, a.x, a.y, b.x, b.y),
        ExactSign::Positive
    ))
}

/// Complete original source laws over the selected row-changing interfaces.
fn boundary(group: &CoverageGroup, frame: GeographicFrame) -> Result<Option<Boundary>> {
    boundary_for_axis(group, frame, false)
}

fn boundary_for_axis(
    group: &CoverageGroup,
    frame: GeographicFrame,
    allow_unstationed: bool,
) -> Result<Option<Boundary>> {
    if group
        .geometry
        .rows
        .iter()
        .any(|row| !row.lines.is_empty() || !row.points.is_empty())
        || group.geometry.has_full_row()
    {
        return Ok(None);
    }
    let mut spans = Vec::new();
    let mut records = std::collections::BTreeSet::new();
    let mut longitude = [f64::INFINITY, f64::NEG_INFINITY];
    for interface in &group.geometry.interfaces {
        let nodes = match &group.source {
            OriginalSource::Chart(source) => source.span_nodes(interface.span),
            OriginalSource::Spherical(source) => source.span_nodes(interface.span),
            OriginalSource::Planar(_) => return Ok(None),
        };
        let mut roots = Vec::new();
        let mut points = None;
        let mut unstationed: Option<[f64; 2]> = None;
        let native_dart = dart(interface.span, 0);
        let contributors = match &group.source {
            OriginalSource::Chart(source) => source.source_ranges(native_dart)?,
            OriginalSource::Spherical(source) => source.source_ranges(native_dart)?,
            OriginalSource::Planar(_) => unreachable!("the original boundary is angular"),
        };
        // Keep every attached contributor occurrence. Eligibility limits do not
        // supply a geometry clock; whole-root endpoint images below establish
        // this sufficient original-locus relation independently of those limits.
        for (root, _) in contributors {
            let Some(data) = group.source.catalog().source_root(root) else {
                return Ok(None);
            };
            let (source_frame, values) = match data {
                RootSourceData::ChartEdge {
                    frame,
                    points,
                    longitude,
                } if longitude.is_none_or(|branch| branch.periods() == 0) => (frame, points),
                RootSourceData::SphericalEdge { frame, points } => (frame, points),
                RootSourceData::Point(_)
                | RootSourceData::PlanarEdge(_)
                | RootSourceData::ChartEdge { .. } => return Ok(None),
            };
            let bounds = crate::geometry::Bounds::new_raw(
                values[0].x.min(values[1].x),
                values[0].y.min(values[1].y),
                values[0].x.max(values[1].x),
                values[0].y.max(values[1].y),
            );
            if *source_frame != frame
                || !frame.bounds_certify_ordinary_support(bounds)
                || bounds.maxx() - bounds.minx() >= frame.longitude().half_period()
            {
                return Ok(None);
            }
            let images = match &group.source {
                OriginalSource::Chart(source) => source.conversion_original_images(root),
                OriginalSource::Spherical(source) => source.original_images(root),
                OriginalSource::Planar(_) => unreachable!(),
            };
            if let Some(images) = images {
                records.extend(images);
            }
            let (values, parameters) = if images == Some(nodes) {
                (values, Some([ExactRational::zero(), ExactRational::one()]))
            } else if images == Some([nodes[1], nodes[0]]) {
                (
                    [values[1], values[0]],
                    Some([ExactRational::one(), ExactRational::zero()]),
                )
            } else {
                let fragment = match &group.source {
                    OriginalSource::Chart(_) => {
                        match carrier::chart_fragment(group, interface.span, values, frame)? {
                            Some((points, parameters)) => Some((points, Some(parameters))),
                            None if allow_unstationed => {
                                let Some((points, [lo, hi])) = carrier::chart_fragment_longitudes(
                                    group,
                                    interface.span,
                                    values,
                                    frame,
                                )?
                                else {
                                    return Ok(None);
                                };
                                unstationed = Some(
                                    unstationed
                                        .map_or([lo, hi], |old| [lo.min(old[0]), hi.max(old[1])]),
                                );
                                Some((points, None))
                            },
                            None => None,
                        }
                    },
                    OriginalSource::Spherical(_) => carrier::spherical_meridian_fragment(
                        group,
                        interface.span,
                        root,
                        values,
                        frame,
                    )?
                    .map(|(points, parameters)| (points, Some(parameters))),
                    OriginalSource::Planar(_) => unreachable!("this boundary is angular"),
                };
                let Some(fragment) = fragment else {
                    return Ok(None);
                };
                fragment
            };
            if points.is_some_and(|previous: [Point; 2]| {
                previous.iter().zip(values).any(|(&a, b)| !same_point(a, b))
            }) {
                return Ok(None);
            }
            points = Some(values);
            if let Some(parameters) = parameters {
                roots.push(OriginalRootInterval { root, parameters });
            }
        }
        let Some(points) = points else {
            return Ok(None);
        };
        for point in points {
            longitude[0] = longitude[0].min(point.x);
            longitude[1] = longitude[1].max(point.x);
        }
        if let Some([lo, hi]) = unstationed {
            longitude[0] = longitude[0].min(lo);
            longitude[1] = longitude[1].max(hi);
        }
        spans.push(Span {
            native: interface.span,
            nodes,
            records: [false; 2],
            points,
            roots,
            unstationed,
        });
    }
    for span in &mut spans {
        span.records = span.nodes.map(|node| records.contains(&node));
    }
    Ok((!spans.is_empty()).then_some(Boundary {
        spans,
        abscissa: longitude,
        // QChart cycles follow declared chart coordinates. Sphere cycles follow
        // physical left; their basis reverses when exactly one chart axis does.
        native_reversed: matches!(&group.source, OriginalSource::Spherical(_))
            && frame.orientation().longitude_east() != frame.orientation().latitude_north(),
    }))
}

/// Keep the real anchor first while normalizing the native cycle to this basis.
fn axis_rotation(group: &CoverageGroup, boundary: &Boundary, start: u32) -> Vec<u32> {
    let mut fan = rotation(group, start);
    if boundary.native_reversed {
        let (_, rest) = fan
            .split_first_mut()
            .expect("the selected anchor belongs to its native fan");
        rest.reverse();
    }
    fan
}

/// Actual connected unoccupied original face, never a generic outside label.
fn outside_face(
    group: &CoverageGroup,
    point: Point,
) -> Result<Option<super::interfaces::OriginalCoverageFace>> {
    let face = match &group.source {
        OriginalSource::Chart(source) => source.area_query()?.unoccupied_face_at(point)?,
        OriginalSource::Spherical(source) => source.unoccupied_face_at(point)?,
        OriginalSource::Planar(_) => return Ok(None),
    };
    Ok(face.map(|face| group.geometry.face(face)))
}

/// An ordinary shared meridian separates all original carrier support from
/// this connected open side. This supplies no identity for a rendered face.
pub(super) struct MeridianExterior {
    pub(super) axis: ExactRational,
    pub(super) probe: ExactRational,
    pub(super) face: super::interfaces::OriginalCoverageFace,
}

/// Borrow the original opposite-side proof only on the same ordinary sheet.
pub(super) fn original_meridian_exterior(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    frame: GeographicFrame,
) -> Result<Option<MeridianExterior>> {
    let (Some(a), Some(b)) = (boundary(carrier, frame)?, boundary(foreign, frame)?) else {
        return Ok(None);
    };
    let [a_low, a_high] = a.abscissa;
    let [b_low, b_high] = b.abscissa;
    if a_low.min(b_low) + frame.longitude().half_period() <= a_high.max(b_high) {
        return Ok(None);
    }
    let (axis, sign) = if same_topological_coordinate(a_high, b_low) && b_high > a_high {
        (a_high, 1.0)
    } else if same_topological_coordinate(a_low, b_high) && b_low < a_low {
        (a_low, -1.0)
    } else {
        return Ok(None);
    };
    let probe = axis + sign * frame.longitude().half_period() / 2.0;
    let Some(face) = outside_face(carrier, Point::new_raw_xy(probe, 0.0))? else {
        return Ok(None);
    };
    Ok(Some(MeridianExterior {
        axis: ExactRational::from_f64(axis),
        probe: ExactRational::from_f64(probe),
        face,
    }))
}

/// Native clockwise rotation through successor/twin, skipping transparent walls.
fn rotation(group: &CoverageGroup, start: u32) -> Vec<u32> {
    fn read(source: &impl CellTopology, group: &CoverageGroup, start: u32) -> Vec<u32> {
        let mut output = Vec::new();
        let mut current = start;
        loop {
            if group.geometry.interface((current / 2) as usize).is_some() {
                output.push(current);
            }
            current = source.successor(current ^ 1);
            if current == start {
                break;
            }
        }
        output
    }
    match &group.source {
        OriginalSource::Chart(source) => read(source.as_ref(), group, start),
        OriginalSource::Spherical(source) => read(source.as_ref(), group, start),
        OriginalSource::Planar(source) => read(source.as_ref(), group, start),
    }
}

fn dart(span: usize, side: usize) -> u32 {
    forward_dart(span) ^ u32::try_from(side).expect("endpoint side")
}

const fn endpoint(side: usize) -> ExactRational {
    if side == 0 {
        ExactRational::zero()
    } else {
        ExactRational::one()
    }
}

const fn ordered(a: f64, b: f64) -> [f64; 2] {
    [a.min(b), a.max(b)]
}
