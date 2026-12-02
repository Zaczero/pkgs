//! One Cartesian assignment for known event and current-source-port incidences.
//!
//! Components join only equal source identities, never nearby coordinates.
//! Every incident constraint participates before choosing a point. Proposed
//! coordinates replace all occurrences together and go through the existing
//! native constructor; source/interval/global admission remains independent.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::{
    EventConstruction, ForeignInput, InputRefinement, IntervalOrigin, JointGeometry, JointProbe,
};
use crate::collections::{UnionFind, collection_hash_state};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::space_conversion::cartesian::CartesianConstructionConstraint;
use crate::geometry::space_conversion::regions::coverage::projection::{
    ComparisonChord, ComparisonSite,
};
use crate::geometry::space_conversion::regions::coverage::realization::{
    CommonPosition, common_position,
};
use crate::work::Unmetered;

type Position = [ExactRational; 2];

/// Replacements and EVERY component decision for this SAME proposed drawing.
///
/// Negative/incomplete decisions survive even when no replacement is possible.
pub(super) struct ConstructionAssignment {
    pub(super) ports: BTreeMap<usize, Position>,
    pub(super) probes: Vec<Option<Position>>,
    /// Decisions survive rebuilding even when no component supplies coordinates.
    pub(super) events: BTreeMap<usize, EventConstruction>,
}

/// A proposal without probes, a complete decision plan, or named subdivision.
pub(super) enum ConstructionAttempt {
    Unchanged,
    Plan(ConstructionAssignment),
    Refine(Vec<InputRefinement>),
}

/// Directed identity of a chord endpoint; a standalone site uses Start.
#[derive(Clone, Copy)]
enum Endpoint {
    Start,
    End,
}

impl Endpoint {
    const BOTH: [Self; 2] = [Self::Start, Self::End];

    fn at<T>(self, [first, last]: [T; 2]) -> T {
        match self {
            Self::Start => first,
            Self::End => last,
        }
    }
}

fn append_constraints<'a>(
    geometry: &'a JointGeometry,
    side: Endpoint,
    output: &mut Vec<CartesianConstructionConstraint<'a>>,
) {
    match geometry {
        JointGeometry::Exact(points) | JointGeometry::Conditioned { exact: points, .. } => {
            output.push(CartesianConstructionConstraint::Pinned(
                side.at(points.each_ref()),
            ));
        },
        JointGeometry::RationalObserved(points) => {
            output.extend(side.at(points.each_ref()).construction_constraints());
        },
        JointGeometry::Observed(_) => output.push(CartesianConstructionConstraint::Unavailable),
    }
}

/// Compare against the selected coordinate that would be replaced.
fn selected_at(geometry: &JointGeometry, side: Endpoint, point: &Position) -> bool {
    match geometry {
        JointGeometry::Exact(points) | JointGeometry::Conditioned { exact: points, .. } => {
            side.at(points.each_ref()) == point
        },
        JointGeometry::RationalObserved(points) => {
            side.at(points.each_ref()).world_coordinates() == point
        },
        JointGeometry::Observed(points) => xy_of(side.at(*points)) == *point,
    }
}

/// Unchanged assignment requires all actual observations, not just the selected one.
fn actual_at(geometry: &JointGeometry, side: Endpoint, point: &Position) -> bool {
    match geometry {
        JointGeometry::RationalObserved(points) => {
            side.at(points.each_ref()).all_geometry_uses_at(point)
        },
        JointGeometry::Exact(_)
        | JointGeometry::Conditioned { .. }
        | JointGeometry::Observed(_) => selected_at(geometry, side, point),
    }
}

fn xy_of(point: crate::geometry::Point) -> Position {
    [point.x, point.y].map(ExactRational::from_f64)
}

fn probe_actual_at(probe: &JointProbe, point: &Position) -> bool {
    probe.observation.as_ref().map_or_else(
        || {
            Endpoint::BOTH
                .into_iter()
                .all(|side| actual_at(&probe.input.geometry, side, point))
        },
        |observation| observation.all_actual_at(point),
    )
}

fn event(probe: &JointProbe) -> usize {
    let IntervalOrigin::Probe { event, .. } = probe.input.binding.origin else {
        unreachable!("probe construction owns the event namespace");
    };
    event
}

fn chord(probe: &JointProbe) -> Option<usize> {
    let IntervalOrigin::Probe { foreign, .. } = probe.input.binding.origin else {
        unreachable!("probe construction owns the event namespace");
    };
    match foreign {
        Some(ForeignInput::Curve(chord)) => Some(chord),
        None | Some(ForeignInput::Site(_)) => None,
    }
}

fn observed_point(probe: &JointProbe) -> Option<Position> {
    if let Some((_, point)) = probe.selected_observation() {
        return Some(point);
    }
    let [first, last] = probe.input.geometry.clone().into_exact();
    (first == last).then_some(first)
}

impl ConstructionAssignment {
    /// Realized endpoints in the existing chord's directed input order.
    pub(super) fn segment(&self, foreign: &ComparisonChord) -> [Position; 2] {
        let mut positions = foreign.rational_points();
        for (position, port) in positions.iter_mut().zip(&foreign.ports) {
            if let Some(point) = self.ports.get(port) {
                position.clone_from(point);
            }
        }
        positions
    }
}

/// Choose all known event components together, then check complete input order.
pub(super) fn nominate(
    foreign: &[ComparisonChord],
    sites: &[ComparisonSite],
    probes: &[JointProbe],
) -> Result<ConstructionAttempt> {
    if probes.is_empty() {
        return Ok(ConstructionAttempt::Unchanged);
    }
    let mut events = BTreeMap::<usize, Vec<usize>>::new();
    for (index, probe) in probes.iter().enumerate() {
        events.entry(event(probe)).or_default().push(index);
    }
    let events = events.into_values().collect::<Vec<_>>();
    #[expect(
        clippy::indexing_slicing,
        reason = "component members were enumerated from the same probe roster"
    )]
    let probe_at = |index: usize| &probes[index];
    #[expect(
        clippy::indexing_slicing,
        reason = "foreign probe chord IDs name the admitting chord roster"
    )]
    let chord_at = |chord: usize| &foreign[chord];
    let mut components = UnionFind::new(events.len());
    let mut recipes = HashMap::with_hasher(collection_hash_state()?.clone());
    let mut ports = BTreeMap::new();
    let mut source_ports = HashMap::with_hasher(collection_hash_state()?.clone());
    for input in foreign {
        for (parameter, port) in input.parameters.iter().zip(input.ports) {
            source_ports
                .entry((input.span, input.sampling, parameter))
                .or_insert_with(Vec::new)
                .push(port);
        }
    }
    let mut probe_ports = vec![Vec::new(); probes.len()];
    let mut site_ports = BTreeMap::<u32, Vec<usize>>::new();
    for site in sites {
        site_ports.entry(site.node).or_default().push(site.port);
    }
    for (group, members) in events.iter().enumerate() {
        for &index in members {
            let probe = probe_at(index);
            if let IntervalOrigin::Probe {
                foreign: Some(ForeignInput::Site(site)),
                ..
            } = probe.input.binding.origin
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the foreign site ID names a site just admitted to the port map"
                )]
                let ports_at_site = &site_ports[&sites[site].node];
                #[expect(
                    clippy::indexing_slicing,
                    reason = "component member ordinals address the parallel probe-port directory"
                )]
                let matched = &mut probe_ports[index];
                for &port in ports_at_site {
                    matched.push(port);
                    if let Some(previous) = ports.insert(port, group) {
                        components.union(group, previous);
                    }
                }
                continue;
            }
            let (Some(observation), Some(chord)) = (&probe.observation, chord(probe)) else {
                continue;
            };
            let input = chord_at(chord);
            // Exact current-sampler placement is a known source incidence.
            // Recipes remain separate in the source image and retain every use.
            if let Some(previous) =
                recipes.insert((input.span, input.sampling, observation.parameter()), group)
            {
                components.union(group, previous);
            }
            if let Some(matching) =
                source_ports.get(&(input.span, input.sampling, observation.parameter()))
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "component member ordinals address the parallel probe-port directory"
                )]
                let matched = &mut probe_ports[index];
                for &port in matching {
                    matched.push(port);
                    if let Some(previous) = ports.insert(port, group) {
                        components.union(group, previous);
                    }
                }
            }
        }
    }
    let mut grouped = BTreeMap::<usize, Vec<usize>>::new();
    for (group, members) in events.into_iter().enumerate() {
        let root = components.find_with_work(group, &mut Unmetered)?;
        grouped.entry(root).or_default().extend(members);
    }
    let mut endpoint_uses = BTreeMap::<usize, Vec<(&JointGeometry, Endpoint)>>::new();
    for input in foreign {
        for (side, port) in Endpoint::BOTH.into_iter().zip(input.ports) {
            endpoint_uses
                .entry(port)
                .or_default()
                .push((&input.geometry, side));
        }
    }
    for site in sites {
        endpoint_uses
            .entry(site.port)
            .or_default()
            .push((&site.geometry, Endpoint::Start));
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "every matched port was supplied by a registered chord or site"
    )]
    let incident = |port: &usize| endpoint_uses[port].as_slice();
    let mut assignment = ConstructionAssignment {
        ports: BTreeMap::new(),
        probes: vec![None; probes.len()],
        events: BTreeMap::new(),
    };
    for members in grouped.into_values() {
        let mut constraints = Vec::new();
        let mut current_ports = BTreeSet::new();
        for &index in &members {
            let probe = probe_at(index);
            if let Some(observation) = &probe.observation {
                observation.append_constraints(&mut constraints);
            } else {
                for side in Endpoint::BOTH {
                    append_constraints(&probe.input.geometry, side, &mut constraints);
                }
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "each component member has a port row in the original probe order"
            )]
            let member_ports = &probe_ports[index];
            current_ports.extend(member_ports.iter().copied());
        }
        for port in &current_ports {
            for &(geometry, side) in incident(port) {
                append_constraints(geometry, side, &mut constraints);
            }
        }
        let point = match common_position(&constraints)? {
            CommonPosition::Nomination(point) => Some(point),
            CommonPosition::Distinct => {
                for &index in &members {
                    assignment
                        .events
                        .insert(event(probe_at(index)), EventConstruction::Distinct);
                }
                continue;
            },
            CommonPosition::Unavailable => {
                // An unchanged assignment needs no construction freedom. A
                // bracket is not a point observation and cannot supply this.
                let [first, ..] = members.as_slice() else {
                    unreachable!("each component groups at least one event member");
                };
                let point = observed_point(probe_at(*first));
                let unchanged = point.filter(|point| {
                    members
                        .iter()
                        .all(|&index| probe_actual_at(probe_at(index), point))
                        && current_ports.iter().all(|port| {
                            incident(port)
                                .iter()
                                .all(|&(geometry, side)| actual_at(geometry, side, point))
                        })
                });
                if unchanged.is_none() {
                    for &index in &members {
                        assignment
                            .events
                            .insert(event(probe_at(index)), EventConstruction::NeedsConstruction);
                    }
                }
                unchanged
            },
        };
        let Some(point) = point else { continue };
        for port in current_ports {
            if incident(&port)
                .iter()
                .any(|&(geometry, side)| !selected_at(geometry, side, &point))
            {
                assignment.ports.insert(port, point.clone());
            }
        }
        for index in members {
            assignment
                .events
                .insert(event(probe_at(index)), EventConstruction::CommonAssignment);
            #[expect(
                clippy::indexing_slicing,
                reason = "the assignment retains one slot per issued probe ordinal"
            )]
            let slot = &mut assignment.probes[index];
            *slot = Some(point.clone());
        }
    }
    let mut requests = Vec::new();
    let mut ordered = BTreeMap::<usize, Vec<(usize, ExactRational)>>::new();
    for (index, (probe, assigned)) in probes.iter().zip(&assignment.probes).enumerate() {
        let (Some(point), Some(chord)) = (assigned, chord(probe)) else {
            continue;
        };
        let segment = assignment.segment(chord_at(chord));
        let parameter = project_rational_segment(&segment, point)?;
        if interpolate_rational_segment(&segment, &parameter)? != *point {
            requests.push(InputRefinement {
                origin: IntervalOrigin::Foreign { chord },
                near: point.clone(),
            });
        }
        if probe.observation.is_some() {
            ordered.entry(chord).or_default().push((index, parameter));
        }
    }
    for (chord, mut stations) in ordered {
        let input = chord_at(chord);
        let [start, end] = &input.parameters;
        let forward = start.parameter().try_cmp(end.parameter())?.is_lt();
        try_sort_by(&mut stations, |a, b| {
            probe_at(a.0)
                .observation
                .as_ref()
                .expect("source station")
                .parameter()
                .compare_in_traversal(
                    probe_at(b.0)
                        .observation
                        .as_ref()
                        .expect("source station")
                        .parameter(),
                    forward,
                )
        })?;
        for [(_, before), (index, after)] in stations.array_windows::<2>() {
            if before.try_cmp(after)?.is_gt() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "station ordering retains indices in this proposal's assignment"
                )]
                let assigned = &assignment.probes[*index];
                requests.push(InputRefinement {
                    origin: IntervalOrigin::Foreign { chord },
                    near: assigned.as_ref().expect("assigned station").clone(),
                });
            }
        }
    }
    if !requests.is_empty() {
        // A per-event solution is not one coherent drawing assignment. Nothing
        // is applied until every proposed source incidence/order check passes.
        return Ok(ConstructionAttempt::Refine(requests));
    }
    Ok(ConstructionAttempt::Plan(assignment))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::{PairSide, ProbeObservation};
    use super::*;
    use crate::geometry::space_conversion::cartesian::{
        CartesianConstructionCell, CartesianEvaluation, WorldPosition,
    };
    use crate::geometry::space_conversion::regions::SpanSampling;
    use crate::geometry::space_conversion::regions::coverage::input::CapturedCoverage;
    use crate::geometry::space_conversion::regions::coverage::projection::ComparisonSides;
    use crate::geometry::space_conversion::regions::source_location::SourceSampleParameter;

    fn xy(x: f64, y: f64) -> Position {
        [x, y].map(ExactRational::from_f64)
    }

    fn observation(point: Position, cell: Option<CartesianConstructionCell>) -> WorldPosition {
        WorldPosition::new(point, CartesianEvaluation::Native {
            spacing: [ExactRational::one(), ExactRational::one()],
            narrowed_source: false,
            construction: cell.map(Arc::new),
        })
    }

    fn bracket_probe(
        event: usize,
        selected: WorldPosition,
        parameter: ExactRational,
        [first, last]: [WorldPosition; 2],
    ) -> JointProbe {
        use crate::geometry::space_conversion::regions::coverage::projection::{
            LocatedSource, ObservedLocation, OriginalCurveSample,
        };
        JointProbe::from_location(event, 1, event, LocatedSource::CartesianObserved {
            source: xy(0.5, 0.0),
            location: ObservedLocation {
                selected: OriginalCurveSample {
                    parameter: SourceSampleParameter::numerical(parameter),
                    point: selected,
                },
                bracket: [first, last],
            },
        })
    }

    fn chord_input(span: usize, points: [WorldPosition; 2]) -> ComparisonChord {
        ComparisonChord {
            span,
            sampling: SpanSampling::Native,
            original_carrier: true,
            parameters: [
                SourceSampleParameter::numerical(ExactRational::zero()),
                SourceSampleParameter::numerical(ExactRational::one()),
            ],
            ports: [span.wrapping_mul(2), span.wrapping_mul(2).wrapping_add(1)],
            geometry: JointGeometry::RationalObserved(points),
            sides: ComparisonSides::CurveOnly,
        }
    }

    #[test]
    fn numerical_station_does_not_acquire_an_endpoint_event_port() {
        let affine = |point| WorldPosition::new(point, CartesianEvaluation::Affine);
        let mut chord = chord_input(0, [affine(xy(0.0, 0.0)), affine(xy(2.0, 0.0))]);
        chord.parameters[0] = SourceSampleParameter::endpoint(false, ExactRational::zero());
        let selected = affine(xy(1.0, 0.0));
        let probes = [
            JointProbe::exact(0, 0, PairSide::Carrier, xy(1.0, 0.0)),
            bracket_probe(0, selected.clone(), ExactRational::zero(), [
                selected.clone(),
                selected,
            ]),
        ];
        let ConstructionAttempt::Plan(assignment) = nominate(&[chord], &[], &probes).unwrap()
        else {
            panic!("the independent numerical station needs no chord subdivision");
        };
        assert!(matches!(
            assignment.events[&0],
            EventConstruction::CommonAssignment
        ));
        assert!(
            assignment.ports.is_empty(),
            "a numerical zero must not move or constrain the distinct endpoint Event"
        );
    }

    #[rstest::rstest]
    #[case::all_ports_admit(true, true)]
    #[case::another_port_is_distinct(true, false)]
    #[case::another_port_is_unprovided(false, false)]
    fn a_genuine_point_event_checks_every_port_of_its_current_node(
        #[case] provided: bool,
        #[case] compatible: bool,
    ) {
        use crate::geometry::space_conversion::regions::source_location::OriginalSampleProjection;
        let first = observation(
            xy(0.0, 0.0),
            Some(CartesianConstructionCell::from_admitted([
                xy(-0.1, -0.1),
                xy(0.1, -0.1),
                xy(0.1, 0.1),
                xy(-0.1, 0.1),
            ])),
        );
        let lower = if compatible { -0.1 } else { 1.9 };
        let second = observation(
            xy(2.0, 0.0),
            provided.then(|| {
                CartesianConstructionCell::from_admitted([
                    xy(lower, -0.1),
                    xy(2.1, -0.1),
                    xy(2.1, 0.1),
                    xy(lower, 0.1),
                ])
            }),
        );
        let sites = [first, second]
            .into_iter()
            .enumerate()
            .map(|(port, point)| ComparisonSite {
                node: 17,
                port,
                geometry: JointGeometry::RationalObserved([point.clone(), point]),
                originals: Vec::new(),
                correspondence: OriginalSampleProjection::Complete,
            })
            .collect::<Vec<_>>();
        let probes = [
            JointProbe::exact(0, 0, PairSide::Carrier, xy(0.0, 0.0)),
            JointProbe::from_site(0, 1, 0, &sites[0]),
        ];
        let ConstructionAttempt::Plan(assignment) = nominate(&[], &sites, &probes).unwrap() else {
            panic!("a point has no invented interval to subdivide")
        };
        if compatible {
            assert!(matches!(
                assignment.events[&0],
                EventConstruction::CommonAssignment
            ));
            assert_eq!(assignment.ports[&1], xy(0.0, 0.0));
        } else if provided {
            assert!(matches!(assignment.events[&0], EventConstruction::Distinct));
            assert!(assignment.ports.is_empty());
        } else {
            assert!(matches!(
                assignment.events[&0],
                EventConstruction::NeedsConstruction
            ));
            assert!(assignment.ports.is_empty());
        }
    }

    fn carrier_rectangle() -> Arc<CapturedCoverage> {
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geometry::space::Space;
        use crate::geometry::space_conversion::regions::coverage::input::CoverageBatch;
        use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: ArrayRows::admit(
                    Arc::new(GeometryArrayStorage::Mixed(vec![
                        crate::io::parse_wkt("POLYGON((0 -2,3 -2,3 2,0 2,0 -2))").unwrap(),
                    ])),
                    None,
                    StorageLayout::LogicalRows,
                )
                .unwrap(),
                space: space.clone(),
            }],
            space,
        )
        .unwrap()
    }

    #[rstest::rstest]
    #[case::distinct_all_skipped(true, false)]
    #[case::distinct_mixed(true, true)]
    #[case::unavailable_all_skipped(false, false)]
    #[case::unavailable_mixed(false, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn rejected_bracket_cannot_regain_common_after_the_full_rebuild(
        #[case] cell_available: bool,
        #[case] accepted_peer: bool,
    ) {
        use super::super::{CarrierCuts, JointBuild, JointDrawing, JointProbeOutcome};
        let captured = carrier_rectangle();
        let bracket = [
            observation(xy(-1.0, 0.0), None),
            observation(xy(1.0, 0.0), None),
        ];
        let cell = cell_available.then(|| {
            CartesianConstructionCell::from_admitted([
                xy(-0.1, 0.9),
                xy(0.1, 0.9),
                xy(0.1, 1.1),
                xy(-0.1, 1.1),
            ])
        });
        let mut foreign = vec![chord_input(0, bracket.clone())];
        let mut probes = vec![
            JointProbe::exact(0, 0, PairSide::Carrier, xy(0.0, 0.0)),
            bracket_probe(
                0,
                observation(xy(0.0, 1.0), cell),
                ExactRational::from_f64(0.5),
                bracket,
            ),
        ];
        if accepted_peer {
            let selected = observation(
                xy(0.1, 1.5),
                Some(CartesianConstructionCell::from_admitted([
                    xy(-0.25, 1.25),
                    xy(0.35, 1.25),
                    xy(0.35, 1.75),
                    xy(-0.25, 1.75),
                ])),
            );
            let ends = [
                selected.clone(),
                WorldPosition::new(xy(1.0, 1.5), CartesianEvaluation::Affine),
            ];
            foreign.push(chord_input(1, ends.clone()));
            probes.extend([
                JointProbe::exact(1, 0, PairSide::Carrier, xy(0.0, 1.5)),
                bracket_probe(1, selected, ExactRational::zero(), ends),
            ]);
        }
        let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
            &CarrierCuts::new(&captured.groups[0]),
            &foreign,
            &[],
            probes,
        )
        .unwrap() else {
            panic!("these exact Cartesian components require no order subdivision");
        };
        let images = drawing.probe_images();
        let pin = images
            .iter()
            .find(|image| image.event == 0 && image.port == 0)
            .unwrap()
            .site;
        assert!(
            images
                .iter()
                .any(|image| image.event == 0 && image.port == 1 && image.site == pin),
            "the unchanged nonconstant routing bracket really passes through the pin"
        );
        let outcomes = drawing.probe_outcomes();
        assert!(if cell_available {
            matches!(outcomes[0], JointProbeOutcome::Distinct { event: 0 })
        } else {
            matches!(outcomes[0], JointProbeOutcome::NeedsConstruction {
                event: 0
            })
        });
        if accepted_peer {
            assert!(
                drawing.foreign_assignment().contains_key(&2),
                "the other component must actually apply its changed endpoint"
            );
            assert!(matches!(outcomes[1], JointProbeOutcome::Common {
                event: 1,
                ..
            }));
        } else {
            assert!(drawing.foreign_assignment().is_empty());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn unchanged_selected_actual_point_can_admit_a_nonconstant_search_bracket() {
        use super::super::{CarrierCuts, JointBuild, JointDrawing, JointProbeOutcome};
        let captured = carrier_rectangle();
        let ends = [
            observation(xy(-1.0, 0.0), None),
            observation(xy(1.0, 0.0), None),
        ];
        let foreign = [chord_input(0, ends.clone())];
        let probes = vec![
            JointProbe::exact(0, 0, PairSide::Carrier, xy(0.0, 0.0)),
            bracket_probe(
                0,
                observation(xy(0.0, 0.0), None),
                ExactRational::from_f64(0.5),
                ends,
            ),
        ];
        let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
            &CarrierCuts::new(&captured.groups[0]),
            &foreign,
            &[],
            probes,
        )
        .unwrap() else {
            panic!("an unchanged actual point needs no constructed displacement");
        };
        assert!(matches!(drawing.probe_outcomes().as_slice(), [
            JointProbeOutcome::Common { event: 0, .. }
        ]));
        assert!(
            drawing.foreign_assignment().is_empty(),
            "only the selected actual point replaced a routing bracket"
        );
    }

    #[rstest::rstest]
    #[case::unavailable_other_use(false)]
    #[case::disjoint_other_cell(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn another_actual_use_cannot_hide_behind_the_unchanged_representative(
        #[case] cell_available: bool,
    ) {
        use super::super::{CarrierCuts, JointBuild, JointDrawing, JointProbeOutcome};
        let captured = carrier_rectangle();
        let ends = [
            observation(xy(-1.0, 0.0), None),
            observation(xy(1.0, 0.0), None),
        ];
        let foreign = [chord_input(0, ends.clone())];
        let mut selected = observation(xy(0.0, 0.0), None);
        selected.include_geometry_use(observation(
            xy(0.0, 1.0),
            cell_available.then(|| {
                CartesianConstructionCell::from_admitted([
                    xy(-0.1, 0.9),
                    xy(0.1, 0.9),
                    xy(0.1, 1.1),
                    xy(-0.1, 1.1),
                ])
            }),
        ));
        let probes = vec![
            JointProbe::exact(0, 0, PairSide::Carrier, xy(0.0, 0.0)),
            bracket_probe(0, selected, ExactRational::from_f64(0.5), ends),
        ];
        let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
            &CarrierCuts::new(&captured.groups[0]),
            &foreign,
            &[],
            probes,
        )
        .unwrap() else {
            panic!("the complete use constraints return an event decision");
        };
        let outcomes = drawing.probe_outcomes();
        assert!(
            if cell_available {
                matches!(outcomes.as_slice(), [JointProbeOutcome::Distinct {
                    event: 0
                }])
            } else {
                matches!(outcomes.as_slice(), [
                    JointProbeOutcome::NeedsConstruction { event: 0 }
                ])
            },
            "matching the representative cannot discard another actual use's facts"
        );
    }

    #[test]
    fn events_sharing_a_current_source_port_cannot_choose_different_pins() {
        let cell = Arc::new(CartesianConstructionCell::from_admitted([
            xy(-1.0, -1.0),
            xy(1.0, -1.0),
            xy(1.0, 1.0),
            xy(-1.0, 1.0),
        ]));
        let observed = WorldPosition::new(xy(0.0, 0.0), CartesianEvaluation::Native {
            spacing: [ExactRational::one(), ExactRational::one()],
            narrowed_source: false,
            construction: Some(cell),
        });
        let foreign = [xy(2.0, 0.0), xy(0.0, 2.0)]
            .into_iter()
            .enumerate()
            .map(|(span, end)| ComparisonChord {
                span,
                sampling: SpanSampling::Native,
                original_carrier: true,
                parameters: [
                    SourceSampleParameter::numerical(ExactRational::zero()),
                    SourceSampleParameter::numerical(ExactRational::one()),
                ],
                ports: [0, span.wrapping_add(1)],
                geometry: JointGeometry::RationalObserved([
                    observed.clone(),
                    WorldPosition::new(end, CartesianEvaluation::Affine),
                ]),
                sides: ComparisonSides::CurveOnly,
            })
            .collect::<Vec<_>>();
        let probes_for = |event, pin| {
            let mut sample = JointProbe::new(
                event,
                1,
                PairSide::Foreign,
                Some(event),
                JointGeometry::RationalObserved([observed.clone(), observed.clone()]),
            );
            sample.observation = Some(ProbeObservation::Cartesian {
                parameter: SourceSampleParameter::numerical(ExactRational::zero()),
                point: observed.clone(),
            });
            [JointProbe::exact(event, 0, PairSide::Carrier, pin), sample]
        };
        let first = probes_for(0, xy(-0.5, 0.0));
        let second = probes_for(1, xy(0.5, 0.0));
        // Each event alone has a valid closed-cell intersection and source order.
        for probes in [&first, &second] {
            let ConstructionAttempt::Plan(plan) = nominate(&foreign, &[], probes).unwrap() else {
                panic!("each independent component admits its own assignment");
            };
            assert!(plan.probes.iter().all(Option::is_some));
            assert!(
                plan.events
                    .values()
                    .all(|decision| matches!(decision, EventConstruction::CommonAssignment))
            );
        }
        // Both events address physical port zero, despite different source spans.
        // Its two incompatible exact pins cannot be decided independently.
        let all = first.into_iter().chain(second).collect::<Vec<_>>();
        let ConstructionAttempt::Plan(plan) = nominate(&foreign, &[], &all).unwrap() else {
            panic!("each shared-port component retains its construction decision");
        };
        assert!(plan.probes.iter().all(Option::is_none));
        assert!(
            plan.events
                .values()
                .all(|decision| matches!(decision, EventConstruction::Distinct))
        );
    }
}
