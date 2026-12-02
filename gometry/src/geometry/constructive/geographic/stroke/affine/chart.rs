//! Native quotient comparison and directed-port publication of affine scenes.
//!
//! Each sampled connection is already confined to a unique short chart branch.
//! This owner partitions its map cuts, retains sampler receipts independently,
//! and transports primitive winding from independently qualified native sites.

use super::super::super::drawing::simple_cycles;
use super::super::super::region::{patch_faces_from_sources, select_surface};
use super::*;
use crate::geographic::GeographicFrame;
use crate::geographic::retained_exact::edges::retained_source_coordinates;
use crate::geometry::topology::{DerivedChartTopology, ExactChartPoint};
use crate::geometry::types::SurfaceSide;

/// An actual producer or a source-qualified winding value at one native site.
#[derive(Clone, Copy)]
enum ChartBinding {
    Primitive(Binding),
    Area,
    Proof { ring: usize, value: i64 },
}

impl RequestedBinding for ChartBinding {
    fn requested(self) -> Option<RequestedInput> {
        match self {
            Self::Primitive(binding) => binding.requested(),
            Self::Area | Self::Proof { .. } => None,
        }
    }
}

impl ChartBinding {
    const fn primitive(self) -> Option<usize> {
        match self {
            Self::Primitive(binding) => binding.primitive(),
            Self::Area | Self::Proof { .. } => None,
        }
    }

    /// Original area and generated primitives retain independent winding orientation.
    fn weight(self, base: usize, sign: i64) -> Option<(usize, i64)> {
        match self {
            Self::Area => Some((0, 1)),
            Self::Primitive(_) => self.primitive().map(|ring| (ring.wrapping_add(base), sign)),
            Self::Proof { .. } => None,
        }
    }

    /// One source-issued geometric value, independent of every other channel.
    const fn proof(self) -> Option<(usize, i64)> {
        match self {
            Self::Proof { ring, value } => Some((ring, value)),
            Self::Primitive(_) | Self::Area => None,
        }
    }
}

/// Insert a genuine primitive value without turning a proof into generated output.
fn append_proof(
    inputs: &mut Vec<([ExactChartPoint; 2], ChartBinding)>,
    point: Point,
    ring: usize,
    value: i64,
) {
    let point = ExactChartPoint::from_rationals(
        ExactRational::from_f64(point.x),
        ExactRational::from_f64(point.y),
    );
    inputs.push(([point.clone(), point], ChartBinding::Proof { ring, value }));
}

/// Partition one unique short comparison chord at its exact longitude bank.
///
/// These are proxy cuts, not new observations or original source parameters.
pub(super) fn proxy_pieces(
    frame: GeographicFrame,
    points: [Point; 2],
) -> Result<([ExactChartPoint; 2], Option<[ExactChartPoint; 2]>)> {
    let [first, last] = points;
    let branch = frame
        .longitude()
        .chart_connection(first.x, last.x)
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?
        .retained();
    pieces_from_branch(frame, points, branch)
}

/// Partition an actual issued native branch without selecting another connection.
fn pieces_from_branch(
    frame: GeographicFrame,
    points: [Point; 2],
    branch: crate::geographic::RetainedChartDisplacement,
) -> Result<([ExactChartPoint; 2], Option<[ExactChartPoint; 2]>)> {
    let [end, latitude] = retained_source_coordinates(
        frame,
        branch,
        points.map(|point| point.y),
        &ExactRational::one(),
    )?;
    let start = ExactRational::from_f64(branch.endpoints()[0].get());
    let lower = ExactRational::from_f64(-frame.longitude().half_period());
    let upper = ExactRational::from_f64(frame.longitude().half_period());
    let bank = if end.try_cmp(&upper)?.is_gt() {
        Some(upper)
    } else if end.try_cmp(&lower)?.is_lt() {
        Some(lower)
    } else {
        None
    };
    let first =
        ExactChartPoint::from_rationals(start.clone(), ExactRational::from_f64(points[0].y));
    let Some(bank) = bank else {
        return Ok((
            [first, ExactChartPoint::from_rationals(end, latitude)],
            None,
        ));
    };
    let parameter = bank
        .try_subtract(&start)?
        .try_quotient(&end.try_subtract(&start)?)?;
    let latitude_start = ExactRational::from_f64(points[0].y);
    let cut_latitude = latitude_start.try_add(
        &latitude
            .try_subtract(&latitude_start)?
            .try_product(&parameter)?,
    )?;
    let shift = if bank.try_cmp(&ExactRational::zero())?.is_gt() {
        ExactRational::from_f64(frame.longitude().period())
    } else {
        ExactRational::from_f64(-frame.longitude().period())
    };
    Ok((
        [
            first,
            ExactChartPoint::from_rationals(bank.clone(), cut_latitude.clone()),
        ],
        Some([
            ExactChartPoint::from_rationals(bank.try_subtract(&shift)?, cut_latitude),
            ExactChartPoint::from_rationals(end.try_subtract(&shift)?, latitude),
        ]),
    ))
}

/// Native input assembly preserves primitive ownership and genuine sampler ends.
fn append_proxy(
    inputs: &mut Vec<([ExactChartPoint; 2], ChartBinding)>,
    frame: GeographicFrame,
    points: [Point; 2],
    binding: Binding,
) -> Result<()> {
    let (first, second) = proxy_pieces(frame, points)?;
    let split = second.is_some();
    for (index, [start, end]) in std::iter::once(first).chain(second).enumerate() {
        let binding = match binding {
            Binding::Footprint { .. } => binding,
            Binding::Requested(RequestedInput::Arc {
                span,
                owner,
                endpoints,
                ..
            }) => Binding::Requested(RequestedInput::Arc {
                span,
                owner,
                order: inputs.len(),
                endpoints: [
                    endpoints[0] && index == 0,
                    endpoints[1] && (!split || index == 1),
                ],
            }),
            Binding::Requested(RequestedInput::Point { station, owner, .. }) => {
                Binding::Requested(RequestedInput::Point {
                    station,
                    owner,
                    order: inputs.len(),
                })
            },
            Binding::Area => unreachable!("Chart line scenes have no Cartesian area inputs"),
        };
        inputs.push(([start, end], ChartBinding::Primitive(binding)));
    }
    Ok(())
}

/// Realize a complete admitted Chart scene in one native comparison drawing.
pub(super) fn render(
    mut program: CurveProgram<'_, '_>,
    patches: &[FootprintPatch],
    disks: &mut [PendingDisk],
    disk_radius: DiskRadius,
    target: f64,
    area: Option<&super::chart_source::Area>,
    publication: &Publication<'_, '_, '_>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let frame = program.metric().frame;
    let composition = publication.composition();
    let radius = program.radius();
    let maximum_local = local_style_limit(program.metric())?
        .expect("affine scene admission establishes a local travel domain");
    let disk_minimum = disks.len().saturating_mul(CAP_OBSERVATION_SITES);
    let publication_floor = match publication {
        Publication::Buffer {
            minimum_coordinates,
            ..
        } => *minimum_coordinates,
        Publication::Clean { .. } => 0,
    };
    let mut refinement =
        CapacityRefinement::new(program.minimum_sites().saturating_add(disk_minimum));
    let base = usize::from(area.is_some());
    let mut roles = Vec::with_capacity(
        base.saturating_add(patches.len())
            .saturating_add(disks.len()),
    );
    if area.is_some() {
        roles.push(PatchRole::Original { component: 0 });
    }
    roles.extend(patches.iter().map(|patch| {
        match &patch.role {
            PatchRole::Support => PatchRole::Support,
            PatchRole::ComplementSupport => PatchRole::ComplementSupport,
            PatchRole::Original { component } => PatchRole::Original {
                component: component.wrapping_add(base),
            },
            PatchRole::Clip { targets } => PatchRole::Clip {
                targets: targets
                    .iter()
                    .map(|target| target.wrapping_add(base))
                    .collect(),
            },
        }
    }));
    roles.extend(std::iter::repeat_n(PatchRole::Support, disks.len()));
    let orientation = frame.orientation();
    let positive = orientation.longitude_east() == orientation.latitude_north();
    let sign = if positive { 1 } else { -1 };
    loop {
        let capacity = budget
            .proposal_capacity(program.minimum_sites())
            .reserve(refinement.held().min(budget.remaining()))?;
        let proposal = program.propose(target, capacity)?;
        let mut observed = proposal.observed_sites();
        let InputContours { arcs, rings } = proposal.contours(
            patches.iter().map(|patch| patch.boundary.as_slice()),
            CurveView::Original,
        );
        let requested = match publication {
            Publication::Buffer { .. } => None,
            Publication::Clean { walks, .. } => {
                Some(proposal.contours(walks.iter().map(Vec::as_slice), CurveView::Requested))
            },
        };
        drop(proposal);
        let mut inputs = Vec::with_capacity(
            arcs.len()
                .saturating_add(area.map_or(0, |area| area.curves.len()))
                .saturating_mul(2)
                .saturating_add(patches.len().saturating_mul(2))
                .saturating_add(disks.len().saturating_mul(3)),
        );
        if let Some(area) = area {
            for &curve in &area.curves {
                let edge = Edge::native_chart(curve, frame)?;
                let branch = edge
                    .chart_curve()
                    .expect("a native areal boundary has nonconstant geometry")
                    .retained_displacement();
                let (first, second) = pieces_from_branch(frame, curve.points, branch)?;
                inputs.extend(
                    std::iter::once(first)
                        .chain(second)
                        .map(|points| (points, ChartBinding::Area)),
                );
            }
        }
        let mut arcs = arcs.into_iter();
        let mut ring_count = rings.len();
        debug_assert_eq!(rings.len(), patches.len());
        for (ring, (range, patch)) in rings.iter().zip(patches).enumerate() {
            for _ in range.clone() {
                let (points, span) = arcs
                    .next()
                    .expect("primitive ranges partition observations");
                append_proxy(&mut inputs, frame, points, Binding::Footprint {
                    source: BoundarySource::Curve(span),
                    ring,
                })?;
            }
            for &point in patch.excluded.points() {
                append_proof(&mut inputs, point, ring.wrapping_add(base), 0);
            }
        }
        debug_assert_eq!(arcs.len(), 0);
        let mut optional = observed.saturating_sub(program.minimum_sites());
        for (disk, pending) in disks.iter().enumerate() {
            // The shared native cap owns pole/gauge handling and side
            // qualification; this scene only partitions its proxy banks.
            let center = Point::new_raw_xy(
                frame
                    .longitude()
                    .canonicalize(pending.center.x)
                    .expect("admitted finite longitude")
                    .get(),
                pending.center.y,
            );
            let proposal = propose_geographic_cap(
                center,
                disk_radius,
                radius,
                maximum_local,
                program.metric(),
                GeometryModel::Chart,
                pending.accuracy,
                DiskPolicy::Inscribed,
                CapProposalPurpose::Comparison {
                    held: refinement.held().saturating_add(optional),
                },
                budget,
            )?;
            let coordinates = proposal.boundary();
            let count = coordinates.len().wrapping_sub(1);
            let observations = proposal.observations.max(CAP_OBSERVATION_SITES);
            observed = observed.saturating_add(observations);
            optional = optional.saturating_add(observations.saturating_sub(CAP_OBSERVATION_SITES));
            inputs.reserve(count.saturating_mul(2));
            let ring = ring_count;
            ring_count = ring_count.wrapping_add(1);
            for index in 0..count {
                append_proxy(
                    &mut inputs,
                    frame,
                    [
                        coordinates.nth_coord(index),
                        coordinates.nth_coord(index.wrapping_add(1)),
                    ],
                    Binding::Footprint {
                        source: BoundarySource::Disk(disk),
                        ring,
                    },
                )?;
            }
            let point = super::super::super::super::metric_disk::antipodal_site(center, frame)?;
            append_proof(&mut inputs, point, base.wrapping_add(ring), 0);
            for (point, value) in proposal.pole_values() {
                append_proof(&mut inputs, point, base.wrapping_add(ring), value);
            }
        }
        if let Some(requested) = requested {
            inputs.reserve(requested.arcs.len().saturating_mul(2));
            super::super::super::clean::for_each_requested(
                requested,
                TopologyDomain::Chart(frame),
                |points, request| {
                    append_proxy(&mut inputs, frame, points, Binding::Requested(request))
                },
            )?;
        }
        let bindings: Vec<_> = inputs.iter().map(|(_, binding)| *binding).collect();
        let drawing = DerivedChartTopology::build(frame, inputs, budget.operation())?;
        let mut valid = simple_cycles(&drawing, ring_count, |binding| binding.primitive());
        let selected = patch_faces_from_sources(
            &drawing,
            &roles,
            composition,
            |binding| binding.weight(base, sign),
            |binding| binding.proof(),
        );
        if let Some(selected) = &selected {
            for (valid, &positive) in valid.iter_mut().zip(selected.valid.iter().skip(base)) {
                *valid &= positive;
            }
            if base != 0
                && !selected
                    .valid
                    .first()
                    .copied()
                    .expect("a source area has the first proof role")
            {
                valid.fill(false);
            }
        } else {
            // A rounded proxy can touch its own strict proof, but then it
            // supplies no face value and must be refined before selection.
            valid.fill(false);
        }
        let all_valid = valid.iter().all(|&valid| valid)
            && selected
                .as_ref()
                .is_some_and(|selection| selection.valid.iter().all(|&valid| valid));
        if let Some(selected) = selected
            && all_valid
        {
            if let Publication::Clean { row, .. } = publication {
                let selected = row.select(&drawing, &selected.faces, &bindings)?;
                let count = selected.coordinate_count();
                if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
                    continue;
                }
                return row.publish(selected, &program, budget);
            }
            let selected = select_surface(
                &drawing,
                selected.faces,
                if positive {
                    SurfaceSide::Left
                } else {
                    SurfaceSide::Right
                },
            );
            let count = selected.coordinate_count();
            if count != 0 || matches!(composition, FaceComposition::Erode) || !selected.is_empty() {
                if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
                    continue;
                }
                return selected.publish(budget);
            }
        }
        let changed = budget.with_reserved(publication_floor, |work| {
            let mut changed = false;
            let mut refine_disks = vec![false; disks.len()];
            for binding in &bindings {
                if let ChartBinding::Primitive(Binding::Footprint { source, ring }) = *binding {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "footprint bindings are issued alongside these ring validity slots"
                    )]
                    let ring_valid = valid[ring];
                    if ring_valid && !all_valid {
                        continue;
                    }
                    match source {
                        BoundarySource::Curve(span) => {
                            changed |= program.refine_geometry(span, work)?;
                        },
                        BoundarySource::Disk(disk) => {
                            super::super::mark_disk_for_refinement(&mut refine_disks, disk);
                        },
                    }
                }
            }
            for (disk, refine) in disks.iter_mut().zip(refine_disks) {
                if refine {
                    changed |= disk.refine(radius.scaled(1.0));
                }
            }
            Ok(changed)
        })?;
        if !changed {
            return Err(unrepresentable(budget.operation()));
        }
        refinement = CapacityRefinement::new(program.minimum_sites().saturating_add(disk_minimum));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "PROJ metric construction")]
    fn native_chart_clean_keeps_two_slot_publication_after_comparison_work() {
        use crate::crs::frame::Frame;

        let metric =
            GeodesicMetric::from_retained("OGC:CRS84", GeographicFrame::crs84(), 1.0, 0.0, None)
                .unwrap();
        let frame = metric.frame;
        let resolved = ResolvedMetric::Geodesic(metric);
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap();
        let original = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING ZM EMPTY,LINESTRING ZM(190 0 2 10,210 0 6 20))",
        )
        .unwrap();
        let context = SourceArcContext::new(TopologyDomain::Chart(frame), None);
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget
            .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(2))
            .unwrap();
        let result = super::super::super::geographic_clean_offset(
            &original,
            &resolved,
            &space,
            super::super::super::GeographicOffsetOptions {
                distance: 0.01,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                tolerance: None,
            },
            &context,
            &mut budget,
        )
        .unwrap()
        .unwrap();
        assert_eq!(budget.remaining(), 0);
        let Shape::GeometryCollection(members) = result else {
            panic!("the original member tree survives Chart selection");
        };
        let [first, Shape::LineString(line), ..] = members.as_slice() else {
            panic!("the complete requested side is a line");
        };
        assert!(first.is_empty());
        assert_eq!(line.len(), 2);
        let [first, last] = [line.nth_coord(0), line.nth_coord(1)];
        assert_eq!([first.x, last.x], [-170.0, -150.0]);
        assert_eq!([first.z(), last.z()], [Some(2.0), Some(6.0)]);
        assert_eq!([first.m(), last.m()], [Some(10.0), Some(20.0)]);
    }

    #[test]
    fn native_chart_erosion_keeps_original_area_at_the_excluded_pole() {
        let frame = GeographicFrame::crs84();
        // The original occupies the complement of the clockwise rectangle.
        // Its wider positive boundary neighborhood removes the outer rectangle.
        let rings = [
            [[170.0, 0.0], [170.0, 2.0], [190.0, 2.0], [190.0, 0.0], [
                170.0, 0.0,
            ]],
            [[169.0, -1.0], [191.0, -1.0], [191.0, 3.0], [169.0, 3.0], [
                169.0, -1.0,
            ]],
        ];
        let mut inputs = Vec::new();
        for (ring, points) in rings.into_iter().enumerate() {
            for pair in points.array_windows::<2>() {
                append_proxy(
                    &mut inputs,
                    frame,
                    pair.map(|[x, y]| Point::new_raw_xy(x, y)),
                    Binding::Footprint {
                        source: BoundarySource::Disk(0),
                        ring,
                    },
                )
                .unwrap();
            }
        }
        let mut probes = Vec::new();
        for (x, y, value) in [
            (0.0, 90.0, 0),
            (180.0, 1.0, 1),
            (180.0, 2.5, 1),
            (180.0, 4.0, 0),
        ] {
            probes.push(inputs.len());
            append_proof(&mut inputs, Point::new_raw_xy(x, y), 1, value);
        }
        let drawing = DerivedChartTopology::build(frame, inputs, "buffer").unwrap();
        let selected = patch_faces_from_sources(
            &drawing,
            &[PatchRole::Original { component: 0 }, PatchRole::Support],
            FaceComposition::Erode,
            |binding| binding.primitive().map(|ring| (ring, 1)),
            |binding| binding.proof(),
        )
        .unwrap();
        assert_eq!(selected.valid, [true, true]);
        for (input, expected) in probes.into_iter().zip([true, false, false, true]) {
            let node = (0..u32::try_from(drawing.node_count()).unwrap())
                .find(|&node| {
                    drawing
                        .site_uses(node)
                        .iter()
                        .any(|use_| use_.input as usize == input)
                })
                .expect("every proof is retained by the quotient drawing");
            let mut hosts: Vec<_> = drawing
                .incident_darts(node)
                .map(|dart| drawing.left_face(dart))
                .collect();
            hosts.extend(
                drawing
                    .isolated_hosts()
                    .filter_map(|(site, face)| (site == node).then_some(face)),
            );
            // Pole and seam scaffolds can make a proof node incident without
            // putting it on a weighted primitive boundary.
            assert!(!hosts.is_empty(), "proof {input} has no face");
            for face in hosts {
                assert_eq!(selected.faces[face as usize], expected, "proof {input}");
            }
        }
    }

    #[test]
    fn native_chart_cycle_publishes_canonical_seam_and_charges_written_occurrences() {
        let frame = GeographicFrame::crs84();
        let points = [[170.0, 0.0], [190.0, 0.0], [190.0, 2.0], [170.0, 2.0], [
            170.0, 0.0,
        ]];
        let mut inputs = Vec::new();
        for pair in points.array_windows::<2>() {
            append_proxy(
                &mut inputs,
                frame,
                pair.map(|[x, y]| Point::new_raw_xy(x, y)),
                Binding::Footprint {
                    source: BoundarySource::Disk(0),
                    ring: 0,
                },
            )
            .unwrap();
        }
        append_proof(&mut inputs, Point::new_raw_xy(0.0, 90.0), 0, 0);
        let drawing = DerivedChartTopology::build(frame, inputs, "buffer").unwrap();
        assert_eq!(simple_cycles(&drawing, 1, |binding| binding.primitive()), [
            true
        ]);
        let selected = patch_faces_from_sources(
            &drawing,
            &[PatchRole::Support],
            FaceComposition::Footprint,
            |binding| binding.primitive().map(|ring| (ring, 1)),
            |binding| binding.proof(),
        )
        .unwrap();
        assert_eq!(selected.valid, [true]);
        let selected = select_surface(&drawing, selected.faces, SurfaceSide::Left);
        let count = selected.coordinate_count();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let before = budget.remaining();
        let Shape::Polygon(polygon) = selected.publish(&mut budget).unwrap() else {
            panic!("one rectangle is one Chart surface");
        };
        let coordinates = polygon.shell().unwrap().coords();
        assert_eq!(count, coordinates.len());
        assert_eq!(before.wrapping_sub(budget.remaining()), count);

        assert!(
            (0..coordinates.len())
                .map(|index| coordinates.nth_coord(index).x)
                .any(|x| matches!(x, -180.0))
        );
    }
}
