//! Construct quotient incidence and attach its occupied-support products.
//!
//! The raw graph retains source ports, spans and face sewing. Membership,
//! residual support and its lookup index stay with their producing traversal.

use super::periodic_embedding::NativePeriodic;
use super::{
    Bounds, ChartPole, ChartSpan, ExactChartPoint, ExactGeographicChartInventory,
    ExactGeographicPointLocation, ExactGeographicQ, ExactGeographicRectangleLocation,
    ExactGeographicTopology, ExactQRectangleWindows, ExactRational, ExpansionBudget,
    GeographicFrame, GeometryErrorKind, GlobalFaceId, GlobalFaceRowOccupancy, HeapSize, Loc,
    NodedExactChart, Point, QComponentId, QDart, QDartId, QLocalFace, QLocalFaceId, QNode,
    QNodeKey, QPort, QPortId, QSpanOwner, QSpatialItem, QuotientFaces, Result, RootCatalog, RootId,
    SourceRowId, build_global_face_topology, build_span_line_rows, lift_query_point, locate_q_node,
    locate_q_span, location_in_area_face, location_in_global_face, make_cut_chart,
    outward_segment_proxy, point_heap_bytes, point_on_exact_segment, q_face_has_row, q_port_node,
    rational_heap_bytes, select_cut, source_range_heap_bytes, span_crosses_north_ray,
};
use crate::geometry::constructive::PlanarGrid;
#[cfg(test)]
use crate::geometry::ordinates::RequestProvenance;
use crate::geometry::ordinates::{RootSourceData, SourceArcMetricAccess};
#[cfg(test)]
use crate::geometry::overlay::overlay_all;
use crate::geometry::space::Space;
use crate::geometry::topology::exact::GridRowSlab;
#[cfg(test)]
use crate::geometry::topology::grid_recovery::GridWork;
use crate::work::Work;

/// Joint Chart selection, including proved admission and publication obstructions.
#[derive(Debug)]
pub(in crate::geometry) enum ChartGridSelection {
    /// Certified selected cells, which can be empty.
    Selected(crate::geometry::Shape),
    /// An original mandatory pin has no admissible lattice literal.
    IncompatibleMandatoryPin,
    /// The selected fixed signed link has no branch-preserving lattice encoding.
    IncompatibleSelectedSignedBranch,
    /// Supported drawing authority was not established.
    Unresolved,
}

impl From<Option<crate::geometry::Shape>> for ChartGridSelection {
    fn from(shape: Option<crate::geometry::Shape>) -> Self {
        shape.map_or(Self::Unresolved, Self::Selected)
    }
}

/// A nonpolar drawing in one open strip already has its final chart ports.
/// Transfer the noder's ordinal columns directly without a second sort,
/// longitude shift or public source record reconstruction.
#[cfg(test)]
fn closed_chart_grid_drawing(
    sources: &ExactGeographicChartInventory,
    chart: &NodedExactChart,
    strip: [f64; 2],
    work: &mut impl Work,
) -> Result<Option<(super::CutChart, Vec<QNodeKey>)>> {
    closed_chart_grid_drawing_in_cut(sources, chart, strip.map(ExactRational::from_f64), work)
}

fn closed_chart_grid_drawing_in_cut(
    sources: &ExactGeographicChartInventory,
    chart: &NodedExactChart,
    [west, east]: [ExactRational; 2],
    work: &mut impl Work,
) -> Result<Option<(super::CutChart, Vec<QNodeKey>)>> {
    use super::{ChartSpanId, CutChart, ExactQuotientKey, QNodeId};
    use crate::error::ResourceError;
    work.charge_product_into_error(chart.ports.len(), 1)?;
    let mut ports = Vec::with_capacity(chart.ports.len());
    for port in &chart.ports {
        work.charge_into_error(1)?;
        if !port.point.x.try_cmp_with_work(&west, work)?.is_gt()
            || !port.point.x.try_cmp_with_work(&east, work)?.is_lt()
        {
            return Ok(None);
        }
        ports.push(QPort {
            id: QPortId(port.id.0),
            point: port.point.try_clone_with_work(work)?,
            node: QNodeId(port.node.0),
            cut: false,
        });
    }
    work.charge_product_into_error(chart.nodes.len(), 2)?;
    let mut nodes = Vec::with_capacity(chart.nodes.len());
    let mut keys = Vec::with_capacity(chart.nodes.len());
    for (node, members) in chart.nodes_with_ports() {
        work.charge_into_error(1)?;
        let pole = match &node.key {
            ExactQuotientKey::NorthPole => Some(ChartPole::North),
            ExactQuotientKey::SouthPole => Some(ChartPole::South),
            ExactQuotientKey::Coordinate(_) => None,
            ExactQuotientKey::Seam(_) if members.len() == 1 => None,
            ExactQuotientKey::Seam(_) => return Ok(None),
        };
        nodes.push(QNode {
            id: QNodeId(node.id.0),
            pole,
        });
        keys.push(QNodeKey::Source(node.id));
    }
    work.charge_product_into_error(chart.atoms.len(), 1)?;
    let mut spans = Vec::with_capacity(chart.atoms.len());
    for atom in &chart.atoms {
        work.charge_into_error(1)?;
        let endpoints @ [first, last] = atom.ports.map(|port| {
            ports
                .get(port.0 as usize)
                .expect("cut-free input atom names an admitted port")
                .node
        });
        if first == last
            && nodes
                .get(first.0 as usize)
                .expect("cut-free input port names an admitted physical node")
                .pole
                .is_some()
        {
            // The coordinate transition between two gauges is not a
            // physical span and must supply neither support nor donors.
            continue;
        }
        work.charge_product_into_error(atom.owners.len(), 1)?;
        let mut owners = Vec::with_capacity(atom.owners.len());
        for owner in &atom.owners {
            work.charge_into_error(1)?;
            if owner.lift != 0 {
                return Ok(None);
            }
            owners.push(QSpanOwner {
                source_edge: owner.source_edge,
                source_range: sources.original_grid_range(
                    owner.source_edge,
                    &owner.source_range,
                    work,
                )?,
                reversed: owner.reversed,
                lift: 0,
                ring_transition: super::source_ring_transition(
                    sources,
                    owner.source_edge,
                    owner.reversed,
                )?,
            });
        }
        spans.push(ChartSpan {
            id: ChartSpanId(u32::try_from(spans.len()).map_err(|_| ResourceError::SizeOverflow)?),
            ports: atom.ports.map(|port| QPortId(port.0)),
            nodes: endpoints,
            owners: owners.into_boxed_slice(),
        });
    }
    let node_ports = chart.port_memberships();
    work.charge_product_into_error(node_ports.values().len(), 1)?;
    work.charge_product_into_error(chart.source_edge_ports.len(), 2)?;
    work.charge_product_into_error(chart.source_point_ports.len(), 1)?;
    Ok(Some((
        CutChart {
            cut: west,
            cut_east: east,
            ports,
            nodes,
            node_ports: node_ports.map_values(|port| QPortId(port.0)),
            spans,
            source_edge_ports: chart
                .source_edge_ports
                .iter()
                .map(|pair| pair.map(|port| QPortId(port.0)))
                .collect(),
            source_point_ports: chart
                .source_point_ports
                .iter()
                .map(|port| QPortId(port.0))
                .collect(),
        },
        keys,
    )))
}

impl NativePeriodic {
    /// Publish support verified against this same quotient and its sewn faces.
    pub(super) fn into_supported_quotient(
        self,
        sources: &ExactGeographicChartInventory,
        support: super::AreaState,
        work: &mut impl Work,
    ) -> Result<ExactGeographicQ> {
        ExactGeographicQ::attach_support(
            sources,
            self.quotient,
            self.keys,
            self.faces,
            support,
            work,
        )
    }
}

/// Consume one candidate's native layout once. `None` declines this
/// drawing; typed work refusal and broken internal invariants propagate.
fn certify_closed_chart_grid(
    sources: &ExactGeographicChartInventory,
    frame: GeographicFrame,
    chart: &NodedExactChart,
    strip: [ExactRational; 2],
    work: &mut impl Work,
) -> Result<Option<ExactGeographicQ>> {
    let original = if chart.grid_polar_station.is_some() {
        let original = sources.grid_polar_original(&strip[0], work)?;
        let old_strip = [
            strip[0].try_clone_with_work(work)?,
            strip[1].try_clone_with_work(work)?,
        ];
        let Some((cut, keys)) =
            closed_chart_grid_drawing_in_cut(sources, &original, old_strip, work)?
        else {
            return Ok(None);
        };
        let native = QuotientFaces::build_with_work(frame, cut, work)?;
        let faces = super::global_faces::signed_grid_faces(frame, &native, work)?;
        Some(NativePeriodic {
            quotient: native,
            keys,
            faces,
        })
    } else {
        None
    };
    let Some((cut, keys)) = closed_chart_grid_drawing_in_cut(sources, chart, strip, work)? else {
        return Ok(None);
    };
    let native = QuotientFaces::build_with_work(frame, cut, work)?;
    let face = if original.is_some() {
        super::global_faces::signed_grid_faces(frame, &native, work)?
    } else {
        let Some(face) = super::global_faces::cut_free_grid_faces(&native, work)? else {
            return Ok(None);
        };
        face
    };
    let drawn = NativePeriodic {
        quotient: native,
        keys,
        faces: face,
    };
    let support = if sources.polygons.is_empty() {
        GlobalFaceRowOccupancy::ringless_grid_support(
            sources,
            &drawn.quotient,
            drawn.faces.count,
            work,
        )?
    } else {
        let Some(support) = GlobalFaceRowOccupancy::grid_member_area_support(
            sources,
            &drawn.quotient,
            &drawn.faces,
            work,
        )?
        else {
            return Ok(None);
        };
        support
    };
    if let (Some(original), Some(station)) = (original, chart.grid_polar_station.as_ref())
        && !super::periodic_embedding::certify_grid_polar_station(
            sources,
            &original,
            &drawn,
            station,
            &support,
            &chart.grid_forced_wires,
            work,
        )?
    {
        return Ok(None);
    }
    drawn
        .into_supported_quotient(sources, support, work)
        .map(Some)
}

/// Reserve a cut outside all retained nonpolar source intervals and their
/// snapped envelopes. Chart pieces here are inventory splits, not a noded
/// drawing. Both signed seam endpoints bound their own sheet conservatively.
fn chart_grid_common_cut(
    sources: &ExactGeographicChartInventory,
    grid: PlanarGrid,
    work: &mut impl Work,
) -> Result<Option<ExactRational>> {
    let half = sources.frame.longitude().half_period();
    let mut coverage = Vec::new();
    let bound = |xs: [&ExactRational; 2], work: &mut _| -> Result<_> {
        let [a, b] = xs;
        let (a, b) = if a.try_cmp_with_work(b, work)?.is_gt() {
            (b, a)
        } else {
            (a, b)
        };
        let lo =
            ExactRational::from_f64(grid.axis_literal_with_work(0, a, work)?.clamp(-half, half));
        let hi =
            ExactRational::from_f64(grid.axis_literal_with_work(0, b, work)?.clamp(-half, half));
        Ok((
            if a.try_cmp_with_work(&lo, work)?.is_lt() {
                a.try_clone_with_work(work)?
            } else {
                lo
            },
            if b.try_cmp_with_work(&hi, work)?.is_gt() {
                b.try_clone_with_work(work)?
            } else {
                hi
            },
        ))
    };
    for piece in &sources.pieces {
        work.charge_into_error(1)?;
        coverage.push(bound([&piece.start.x, &piece.end.x], work)?);
    }
    for root in &sources.source_catalog.points {
        work.charge_into_error(1)?;
        let x = ExactRational::from_f64(root.point.x);
        coverage.push(bound([&x, &x], work)?);
    }
    super::cut_selection::grid_edge_free_cut(sources.frame, coverage, work)
}

#[test]
fn chart_grid_common_gap_excludes_retained_edges_and_literal_marks() {
    let frame = GeographicFrame::crs84();
    let shapes = [
        "POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))",
        "POINT(0 1)",
        "LINESTRING(0 20,120 20,-120 20,0 20)",
    ]
    .map(|text| crate::io::parse_wkt(text).unwrap());
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for (n, expected) in [(2, Some(-85.0)), (3, None)] {
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, shapes[..n].iter())
                .unwrap();
        let sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
        let mut work = GridWork::new("Chart cut envelopes", 20_000);
        let actual = chart_grid_common_cut(&sources, grid, &mut work).unwrap();
        assert_eq!(
            actual.map(|cut| cut.round_with_work(&mut work).unwrap()),
            expected
        );
    }
}

#[test]
fn chart_grid_latitude_split_rejects_touching_or_overlapping_winding_rows() {
    let frame = GeographicFrame::crs84();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    for (y, separates) in [(20., true), (10.25, false), (9., false)] {
        let shapes = [
            crate::io::parse_wkt(
                "POLYGON((169.75 -9.75,-169.75 -9.75,-169.75 9.75,169.75 9.75,169.75 -9.75))",
            )
            .unwrap(),
            crate::io::parse_wkt(&format!("LINESTRING(0 {y},120 {y},-120 {y},0 {y})")).unwrap(),
        ];
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
        let mut work = crate::work::Unmetered;
        let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
            frame,
            inputs.views().iter().copied(),
            grid,
            &mut work,
        )
        .unwrap();
        assert_eq!(
            sources.grid_row_slabs(grid, &mut work).unwrap().is_some(),
            separates
        );
    }
}

#[test]
fn periodic_moved_station_preserves_its_original_directed_clock() {
    use super::super::exact::PeriodicRouteProof;
    let frame = GeographicFrame::crs84();
    let shapes = [
        "POLYGON((0 70.25,90 78,180 78,-90 70.25,0 70.25))",
        "POLYGON((0 74,90 74,180 74,-90 74,0 74))",
    ]
    .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
    let views = crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let mut work = crate::work::Unmetered;
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
        frame,
        views.views().iter().copied(),
        grid,
        &mut work,
    )
    .unwrap();
    let route = sources
        .contact_grid_periodic_rings(grid, crate::geometry::CoordinateAxes::XY, &mut work)
        .unwrap()
        .unwrap();
    let super::super::exact::PeriodicGridRoute::Ready {
        chart,
        proof: PeriodicRouteProof::Moved { .. },
        ..
    } = route
    else {
        panic!("expected moved certified partition");
    };
    let expected = ExactRational::from_f64(15.)
        .try_quotient(&ExactRational::from_f64(31.))
        .unwrap();
    let x = ExactRational::from_f64(44.);
    let y = ExactRational::from_f64(74.);
    let mut incident = 0;
    for atom in &chart.atoms {
        let owner = &atom.owners[0];
        if owner.source_edge.0 != 0 {
            continue;
        }
        for (port, clock) in atom.ports.into_iter().zip(if owner.reversed {
            [&owner.source_range.end, &owner.source_range.start]
        } else {
            [&owner.source_range.start, &owner.source_range.end]
        }) {
            let point = &chart.port(port).point;
            if point.x == x && point.y == y {
                assert_eq!(*clock, expected);
                incident += 1;
            }
        }
    }
    assert_eq!(incident, 2);
}

#[test]
fn periodic_grid_many_distinct_meridians_scale_subquadratically() {
    use std::fmt::Write as _;

    use crate::geometry::{CoordinateAxes, OverlayOp, Shape, Strictness, TopologyDomain};
    #[derive(Default)]
    struct Counted(u64);
    impl Work for Counted {
        type Error = crate::error::Error;
        fn charge(&mut self, ticks: u64) -> Result<()> {
            self.0 += ticks;
            Ok(())
        }
        fn charge_product(&mut self, count: usize, ticks: usize) -> Result<()> {
            self.charge(crate::work::work_product_ticks(count, ticks)?)
        }
    }
    let frame = GeographicFrame::crs84();
    let lower = crate::io::parse_wkt("POLYGON((0 70,90 75,180 80,-90 75,0 70))").unwrap();
    let upper = crate::io::parse_wkt("POLYGON((0 81,90 86,180 84,-90 86,0 81))").unwrap();
    let belt = overlay_all(
        &[lower, upper],
        TopologyDomain::Chart(frame),
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    let mut spent = Vec::new();
    for count in [24, 96, 384] {
        let mut wkt = String::from("MULTILINESTRING(");
        for i in 0..count {
            if i != 0 {
                wkt.push(',');
            }
            let x = f64::from(i - count / 2) * 0.25;
            write!(&mut wkt, "({x} 68,{x} 88)").unwrap();
        }
        wkt.push(')');
        let lines = crate::io::parse_wkt(&wkt).unwrap();
        let inputs = crate::geographic::GeographicInputs::try_from_shapes(
            frame,
            [&belt, &lines].into_iter(),
        )
        .unwrap();
        let select = |work: &mut Counted| {
            ExactGeographicTopology::select_grid_chart::<crate::crs::GeodesicMetric>(
                frame,
                inputs.views(),
                (0.25, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XY,
                OverlayOp::Intersection,
                None,
                work,
            )
        };
        let mut work = Counted::default();
        let ChartGridSelection::Selected(Shape::MultiLineString(selected)) =
            select(&mut work).unwrap()
        else {
            panic!("funded periodic selection must retain all {count} intervals");
        };
        assert_eq!(selected.iter().count(), count as usize);
        let mut actual_x = selected
            .iter()
            .map(|line| {
                let mut points = line.points();
                let a = points.next().unwrap();
                let b = points.next().unwrap();
                assert_eq!(a.x, b.x);
                assert!(points.next().is_none());
                a.x
            })
            .collect::<Vec<_>>();
        actual_x.sort_unstable_by(f64::total_cmp);
        assert!(
            actual_x
                .into_iter()
                .eq((0..count).map(|i| f64::from(i - count / 2) * 0.25))
        );
        spent.push(work.0);
        if count == 384 {
            let mut limited = GridWork::new("Chart many meridians", work.0 / 2);
            let refusal = ExactGeographicTopology::select_grid_chart::<crate::crs::GeodesicMetric>(
                frame,
                inputs.views(),
                (0.25, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XY,
                OverlayOp::Intersection,
                None,
                &mut limited,
            )
            .unwrap_err();
            assert!(matches!(
                refusal.kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
        }
    }
    // Four times as many distinct meridians should stay well below the
    // sixteen-fold growth of a pairwise inventory scan. No timed budget.
    assert!(
        spent.array_windows().all(|[smaller, larger]| {
            *larger < smaller.checked_mul(8).expect("fixture work bound fits u64")
        }),
        "work for 24, 96, 384 through meridians: {spent:?}"
    );
    eprintln!("work for 24, 96, 384 through meridians: {spent:?}");
}

#[test]
fn periodic_grid_batches_isolated_hosts_across_many_meridians() {
    use std::fmt::Write as _;

    use crate::geometry::{CoordinateAxes, OverlayOp, Shape, Strictness, TopologyDomain};
    #[derive(Default)]
    struct Counted(u64);
    impl Work for Counted {
        type Error = crate::error::Error;
        fn charge(&mut self, ticks: u64) -> Result<()> {
            self.0 += ticks;
            Ok(())
        }
        fn charge_product(&mut self, count: usize, ticks: usize) -> Result<()> {
            self.charge(crate::work::work_product_ticks(count, ticks)?)
        }
    }
    let frame = GeographicFrame::crs84();
    let lower = crate::io::parse_wkt("POLYGON((0 70,90 75,180 80,-90 75,0 70))").unwrap();
    let upper = crate::io::parse_wkt("POLYGON((0 81,90 86,180 84,-90 86,0 81))").unwrap();
    let belt = overlay_all(
        &[lower, upper],
        TopologyDomain::Chart(frame),
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    let mut spent = Vec::new();
    for count in [24, 96, 384] {
        let longitude = |i| f64::from(i - count / 2) * 0.25;
        let mut line_wkt = String::from("MULTILINESTRING(");
        let mut point_wkt = String::from("MULTIPOINT(");
        for i in 0..count {
            if i != 0 {
                line_wkt.push(',');
                point_wkt.push(',');
            }
            let x = longitude(i);
            write!(&mut line_wkt, "({x} 68,{x} 88)").unwrap();
            let x = x + 0.125;
            write!(&mut point_wkt, "({x} 77),({x} 89)").unwrap();
        }
        line_wkt.push(')');
        point_wkt.push(')');
        let lines = crate::io::parse_wkt(&line_wkt).unwrap();
        let points = crate::io::parse_wkt(&point_wkt).unwrap();
        let inputs = crate::geographic::GeographicInputs::try_from_shapes(
            frame,
            [&belt, &lines, &points].into_iter(),
        )
        .unwrap();
        let select = |work: &mut Counted| {
            ExactGeographicTopology::select_grid_chart::<crate::crs::GeodesicMetric>(
                frame,
                inputs.views(),
                (0.125, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XY,
                OverlayOp::Union,
                None,
                work,
            )
        };
        let mut work = Counted::default();
        let ChartGridSelection::Selected(Shape::GeometryCollection(selected)) =
            select(&mut work).unwrap()
        else {
            panic!("expected belt, tails and detached exterior probes");
        };
        let mut exterior = Vec::new();
        let mut polygons = 0;
        let mut tails = 0;
        for shape in &selected {
            match shape {
                Shape::Point(point) => exterior.push((point.x, point.y)),
                Shape::MultiPoint(points) => exterior.extend(points.points().map(|p| (p.x, p.y))),
                Shape::MultiLineString(lines) => tails += lines.iter().count(),
                Shape::LineString(_) => tails += 1,
                Shape::Polygon(_) => polygons += 1,
                Shape::MultiPolygon(_) | Shape::GeometryCollection(_) | Shape::Empty(..) => {
                    panic!("unexpected result member: {shape:?}")
                },
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            }
        }
        exterior.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        assert!(
            exterior
                .into_iter()
                .eq((0..count).map(|i| (longitude(i) + 0.125, 89.0)))
        );
        assert_eq!(polygons, 1);
        assert_eq!(tails, 2 * count as usize);
        spent.push(work.0);
        if count == 384 {
            let mut limited = GridWork::new("Chart periodic isolated hosts", work.0 / 2);
            let error = ExactGeographicTopology::select_grid_chart::<crate::crs::GeodesicMetric>(
                frame,
                inputs.views(),
                (0.125, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XY,
                OverlayOp::Union,
                None,
                &mut limited,
            )
            .unwrap_err();
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            ));
        }
    }
    eprintln!("work for 24, 96, 384 through meridians with twice as many probes: {spent:?}");
    assert!(
        spent.array_windows().all(|[smaller, larger]| {
            *larger < smaller.checked_mul(8).expect("fixture work bound fits u64")
        }),
        "periodic mixed work grew too quickly: {spent:?}"
    );
}

#[test]
fn periodic_grid_keeps_distinct_native_sectors_with_the_same_winding() {
    use crate::geometry::{OverlayOp, Strictness, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let lower = crate::io::parse_wkt("POLYGON((0 70,90 75,180 80,-90 75,0 70))").unwrap();
    let upper = crate::io::parse_wkt("POLYGON((0 81,90 86,180 84,-90 86,0 81))").unwrap();
    let belt = overlay_all(
        &[lower, upper],
        TopologyDomain::Chart(frame),
        OverlayOp::Difference,
        Strictness::Strict,
    )
    .unwrap();
    let lines = crate::io::parse_wkt("MULTILINESTRING((36 68,36 88),(-36 88,-36 68))").unwrap();
    let probes = crate::io::parse_wkt("MULTIPOINT((0 77),(180 82),(0 68),(180 86))").unwrap();
    let mut work = GridWork::new("Chart distinct periodic sectors", 500_000);
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for shapes in [vec![&belt, &probes], vec![&belt, &lines, &probes]] {
        let includes_lines = shapes.len() == 3;
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.into_iter())
                .unwrap();
        let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
            frame,
            inputs.views().iter().copied(),
            grid,
            &mut work,
        )
        .unwrap();
        let (chart, ..) = sources
            .direct_grid_periodic_rings(grid, &mut work)
            .unwrap()
            .unwrap();
        let cut = super::cut_selection::select_cut_from_ports_with_work(frame, &chart, &mut work)
            .unwrap();
        let (cut_chart, _) =
            super::cut_chart::make_cut_chart_with_work(frame, &sources, &chart, &cut, &mut work)
                .unwrap();
        let native = QuotientFaces::build_with_work(frame, cut_chart, &mut work).unwrap();
        let faces = super::global_faces::periodic_grid_faces(
            &native,
            Some(sources.rings.len()),
            &[],
            &mut work,
        )
        .unwrap()
        .unwrap();
        assert_eq!(faces.count, if includes_lines { 4 } else { 3 });
        let support =
            GlobalFaceRowOccupancy::periodic_grid_support(&sources, &native, &faces, &mut work)
                .unwrap()
                .unwrap();
        let super::AreaState::Admitted { support, .. } = support else {
            panic!("expected admitted belt");
        };
        let a = faces.source_point_faces[0].unwrap();
        let b = faces.source_point_faces[1].unwrap();
        assert_eq!(a != b, includes_lines);
        for face in [a, b] {
            assert_eq!(support.face_rows.rows_for(face), [SourceRowId(0)]);
        }
        for point in &faces.source_point_faces[2..] {
            assert!(support.face_rows.rows_for(point.unwrap()).is_empty());
        }
        if includes_lines {
            let separating = native
                .spans
                .iter()
                .zip(&faces.span_global_faces)
                .filter(|(span, pair)| {
                    span.owners[0].ring_transition.is_none()
                        && pair.is_some_and(|[u, v]| (u == a && v == b) || (u == b && v == a))
                })
                .count();
            assert_eq!(separating, 2);
        }
    }
}

#[test]
fn chart_grid_frontier_keeps_siblings_after_candidate_decline() {
    use crate::geometry::CoordinateAxes;

    let frame = GeographicFrame::crs84();
    let shapes = [
        "LINESTRING(-0.25 0.25,3.75 4.25)",
        "LINESTRING(1.25 0.75,5.25 4.75)",
    ]
    .map(|text| crate::io::parse_wkt(text).unwrap());
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
    let mut first = None;
    let mut calls = 0;
    let mut work = GridWork::new("Chart native proof after candidate decline", 500_000);
    let (chart, q) = sources
        .find_grid_anchored_words(
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XY,
            false,
            None,
            |chart, work| {
                calls += 1;
                let q = certify_closed_chart_grid(
                    &sources,
                    frame,
                    chart,
                    [-180.0, 180.0].map(ExactRational::from_f64),
                    work,
                )?
                .expect("native certification of the retained control words");
                if first.is_none() {
                    first = Some(
                        chart
                            .ports
                            .iter()
                            .map(|port| port.point.clone())
                            .collect::<Vec<_>>(),
                    );
                    // Controlled candidate-only decline. Both drawings in this
                    // control naturally pass the native certificate.
                    Ok(None)
                } else {
                    Ok(Some(q))
                }
            },
            &mut work,
        )
        .unwrap()
        .expect("later sibling remains available");
    assert_eq!(calls, 2);
    let first = first.unwrap();
    assert!(
        first.len() != chart.ports.len()
            || first
                .iter()
                .zip(&chart.ports)
                .any(|(a, b)| !a.compare_lex(&b.point).unwrap().is_eq())
    );
    assert_eq!(chart.atoms.len(), q.spans.len());

    // Refusal at the same boundary aborts the operation, instead of
    // becoming a rejected candidate and trying another sibling.
    for budget_failure in [true, false] {
        let mut calls = 0;
        let mut work = GridWork::new("Chart failed native proof", 500_000);
        let result = sources.find_grid_anchored_words(
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XY,
            false,
            None,
            |_, work| -> Result<Option<()>> {
                calls += 1;
                if budget_failure {
                    work.charge_into_error(u64::MAX)?;
                }
                Err(GeometryErrorKind::Invalid("test native invariant".into()).into())
            },
            &mut work,
        );
        let Err(error) = result else {
            panic!("failure is not candidate absence")
        };
        assert_eq!(calls, 1);
        assert!(if budget_failure {
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::GeographicGridWorkLimit { .. }
                )
            )
        } else {
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::Invalid(_))
            )
        });
    }
}

#[test]
fn chart_grid_sibling_fragments_keep_distinct_geometry_and_one_original_donor() {
    let frame = GeographicFrame::crs84();
    let shape = crate::io::parse_wkt(
        "POLYGON Z((0 0 0,8 0 80,8 8 80,0 8 0,0 0 0),(2 0 99,6 0 99,4 3 99,2 0 99))",
    )
    .unwrap();
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter()).unwrap();
    let mut sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
    let mut work = GridWork::new("Chart sibling fragment sources", 200_000);
    sources
        .deactivate_grid_shared_return(crate::geometry::CoordinateAxes::XY, &mut work)
        .unwrap();
    let chart = sources
        .direct_grid_anchored_words(
            (1.0, 1.0),
            (0.0, 0.0),
            crate::geometry::CoordinateAxes::XY,
            &mut work,
        )
        .unwrap()
        .unwrap();
    let (cut, _) = closed_chart_grid_drawing(&sources, &chart, [-180.0, 180.0], &mut work)
        .unwrap()
        .unwrap();
    let mut intervals = Vec::new();
    let mut donor = None;
    for span in &cut.spans {
        for owner in &span.owners {
            if RootCatalog::source_edge(&sources, RootId::from_index(owner.source_edge.0)) != 0 {
                continue;
            }
            let identity = sources.grid_donor_edge(owner.source_edge);
            assert_eq!(*donor.get_or_insert(identity), identity);
            intervals.push((owner.source_edge, &owner.source_range));
        }
    }
    let [a, b] = intervals.as_slice() else {
        panic!("exactly two active siblings on the original edge");
    };
    assert_ne!(a.0, b.0);
    let mut spans = [a.1, b.1];
    if !spans[0].start.is_zero() {
        spans.swap(0, 1);
    }
    for (span, (start, end)) in spans.into_iter().zip([(0.0, 0.25), (0.75, 1.0)]) {
        assert!(
            span.start
                .try_eq_with_work(&ExactRational::from_f64(start), &mut work)
                .unwrap()
        );
        assert!(
            span.end
                .try_eq_with_work(&ExactRational::from_f64(end), &mut work)
                .unwrap()
        );
    }
    let root = RootId::from_index(donor.unwrap().0);
    let Some(RootSourceData::ChartEdge { points, .. }) = RootCatalog::source_root(&sources, root)
    else {
        panic!("sibling donor must still be the original edge");
    };
    assert_eq!(points.map(Point::z), [Some(0.0), Some(80.0)]);
    let value = |fragment: super::SourceEdgeId, clock| {
        RootCatalog::source_value_id(
            &sources,
            RootId::from_index(fragment.0),
            &ExactRational::from_f64(clock),
            false,
            RequestProvenance::Retained,
        )
    };
    // Generated identities coincide across fragments; their original clocks
    // do not. The endpoints are two different stored vertex identities.
    assert_eq!(value(a.0, 0.25), value(b.0, 0.75));
    assert_ne!(value(a.0, 0.0), value(b.0, 1.0));
    assert_ne!(value(a.0, 0.25), value(a.0, 0.0));
}

#[test]
fn chart_grid_partial_return_keeps_original_span_clocks_and_root() {
    use super::SourceEdgeId;
    let frame = GeographicFrame::crs84();
    let shape = crate::io::parse_wkt(
        "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1.5 -0.1875,2 -1,0 0))",
    )
    .unwrap();
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, [&shape].into_iter()).unwrap();
    let mut sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
    let mut work = GridWork::new("Chart partial return clock binding", 200_000);
    sources
        .deactivate_grid_shared_return(crate::geometry::CoordinateAxes::XY, &mut work)
        .unwrap();
    let chart = sources
        .direct_grid_anchored_words(
            (1.0, 1.0),
            (0.0, 0.0),
            crate::geometry::CoordinateAxes::XY,
            &mut work,
        )
        .unwrap()
        .unwrap();
    let (cut, _) = closed_chart_grid_drawing(&sources, &chart, [-180.0, 180.0], &mut work)
        .unwrap()
        .unwrap();
    let retained = cut
        .spans
        .iter()
        .flat_map(|span| &span.owners)
        .filter(|owner| owner.source_edge == SourceEdgeId(2))
        .collect::<Vec<_>>();
    let [owner] = retained.as_slice() else {
        panic!("one live remainder, not the entire original carrier");
    };
    assert!(owner.source_range.start.is_zero());
    assert!(
        owner
            .source_range
            .end
            .try_eq_with_work(&ExactRational::from_f64(0.5), &mut work)
            .unwrap()
    );
    let Some(RootSourceData::ChartEdge { points, .. }) =
        RootCatalog::source_root(&sources, RootId::from_index(2))
    else {
        panic!("live range keeps its original chart root");
    };
    assert_eq!(points.map(|p| (p.x, p.y)), [(1.0, 0.625), (2.0, -1.0)]);
}

#[test]
fn ringless_chart_grid_places_detached_trees_on_opposite_sides_of_cycle() {
    let frame = GeographicFrame::crs84();
    let shapes = [
        "LINESTRING(0 0,6 0)",
        "LINESTRING(6 0,6 6)",
        "LINESTRING(6 6,0 6)",
        "LINESTRING(0 6,0 0)",
        "LINESTRING(2 2,3 2)",
        "LINESTRING(9 2,10 2)",
    ]
    .map(|text| crate::io::parse_wkt(text).unwrap());
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
    let mut work = GridWork::new("Chart hosts", 100_000);
    let chart = sources
        .direct_grid_anchored_words(
            (1.0, 1.0),
            (0.0, 0.0),
            crate::geometry::CoordinateAxes::XY,
            &mut work,
        )
        .unwrap()
        .unwrap();
    let (cut, _) = closed_chart_grid_drawing(&sources, &chart, [-180.0, 180.0], &mut work)
        .unwrap()
        .unwrap();
    let native = QuotientFaces::build_with_work(frame, cut, &mut work).unwrap();
    let faces = super::global_faces::cut_free_grid_faces(&native, &mut work)
        .unwrap()
        .unwrap();
    assert_eq!(faces.count, 2);
    for (source, is_outside) in [(4, false), (5, true)] {
        let span = native
            .spans
            .iter()
            .position(|span| {
                span.owners
                    .iter()
                    .any(|owner| owner.source_edge.0 == source)
            })
            .unwrap();
        let [left, right] = faces.span_global_faces[span].unwrap();
        assert_eq!(left, right, "a tree does not split its host face");
        assert_eq!(left == faces.cut_interval_faces[0], is_outside);
    }
}

#[test]
fn ringless_chart_grid_keeps_nested_cycle_faces_distinct() {
    use crate::geometry::overlay::OverlayOp;
    use crate::geometry::{CoordinateAxes, Shape};

    let frame = GeographicFrame::crs84();
    let shapes = [
        "LINESTRING(0 0,12 0)",
        "LINESTRING(12 0,0 12)",
        "LINESTRING(0 12,0 0)",
        "LINESTRING(2 2,6 2)",
        "LINESTRING(6 2,2 6)",
        "LINESTRING(2 6,2 2)",
        "LINESTRING(3 3,4 3)",
        "LINESTRING(15 2,16 2)",
    ]
    .map(|text| crate::io::parse_wkt(text).unwrap());
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
    let mut work = GridWork::new("Chart nested hosts", 100_000);
    let chart = sources
        .direct_grid_anchored_words(
            (1.0, 1.0),
            (0.0, 0.0),
            crate::geometry::CoordinateAxes::XY,
            &mut work,
        )
        .unwrap()
        .unwrap();
    let (cut, _) = closed_chart_grid_drawing(&sources, &chart, [-180.0, 180.0], &mut work)
        .unwrap()
        .unwrap();
    let native = QuotientFaces::build_with_work(frame, cut, &mut work).unwrap();
    let faces = super::global_faces::cut_free_grid_faces(&native, &mut work)
        .unwrap()
        .unwrap();
    assert_eq!(faces.count, 3);
    let sides = |id| {
        let span = native
            .spans
            .iter()
            .position(|span| span.owners.iter().any(|owner| owner.source_edge.0 == id))
            .unwrap();
        faces.span_global_faces[span].unwrap()
    };
    let outside = faces.cut_interval_faces[0];
    let [inside, other_side] = sides(6);
    assert_eq!(inside, other_side);
    assert_eq!(sides(7), [outside; 2]);
    let outer = sides(0);
    let inner = sides(3);
    assert!(outer.contains(&outside) && !outer.contains(&inside));
    assert!(inner.contains(&inside) && !inner.contains(&outside));
    let annulus = outer.into_iter().find(|&face| face != outside).unwrap();
    assert!(inner.contains(&annulus));

    let selected = ExactGeographicTopology::select_grid_chart::<crate::crs::GeodesicMetric>(
        frame,
        inputs.views(),
        (1.0, 1.0),
        (0.0, 0.0),
        CoordinateAxes::XY,
        OverlayOp::Union,
        None,
        &mut work,
    )
    .unwrap();
    assert!(matches!(
        selected,
        ChartGridSelection::Selected(Shape::MultiLineString(_))
    ));
}

#[test]
fn routed_chart_point_selection_reads_original_field_records() {
    use crate::geometry::overlay::OverlayOp;
    use crate::geometry::{CoordinateAxes, Shape};

    let frame = GeographicFrame::crs84();
    for (mark, incident) in [("POINT Z(2.25 0 50)", true), ("POINT Z(2.25 3 50)", false)] {
        let shapes = [
            crate::io::parse_wkt("LINESTRING Z(0.25 0 10,4.25 0 30)").unwrap(),
            crate::io::parse_wkt(mark).unwrap(),
        ];
        let inputs =
            crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
        let sources = ExactGeographicChartInventory::collect(&inputs).unwrap();
        let mut work = GridWork::new("Chart port selection", 100_000);
        let chart = sources
            .direct_grid_marked_line((1.0, 1.0), (0.0, 0.0), &mut work)
            .unwrap()
            .unwrap();
        // Exercise the real Q consumer before enabling any planner dispatch.
        // Q construction is not on the grid account yet; this is a test-only seam.
        let (cut, keys) = closed_chart_grid_drawing(&sources, &chart, [-180.0, 180.0], &mut work)
            .unwrap()
            .unwrap();
        let (ordinary_cut, ordinary_keys) =
            make_cut_chart(frame, &sources, &chart, &cut.cut).unwrap();
        assert_eq!(keys, ordinary_keys);
        assert_eq!(cut.source_edge_ports, ordinary_cut.source_edge_ports);
        assert_eq!(cut.source_point_ports, ordinary_cut.source_point_ports);
        assert_eq!(cut.node_ports, ordinary_cut.node_ports);
        assert_eq!(cut.spans.len(), ordinary_cut.spans.len());
        for (direct, ordinary) in cut.spans.iter().zip(&ordinary_cut.spans) {
            assert_eq!(direct.ports, ordinary.ports);
            assert_eq!(direct.nodes, ordinary.nodes);
            assert_eq!(direct.owners.len(), ordinary.owners.len());
            for (direct, ordinary) in direct.owners.iter().zip(&ordinary.owners) {
                assert_eq!(direct.source_edge, ordinary.source_edge);
                assert_eq!(direct.source_range.start, ordinary.source_range.start);
                assert_eq!(direct.source_range.end, ordinary.source_range.end);
                assert_eq!(direct.reversed, ordinary.reversed);
                assert_eq!(direct.lift, ordinary.lift);
            }
        }
        let mut low = GridWork::new("Chart quotient rotation", 1);
        let Err(error) = QuotientFaces::build_with_work(frame, ordinary_cut, &mut low) else {
            panic!("underfunded quotient must refuse before building fans");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        let native = QuotientFaces::build_with_work(frame, cut, &mut work).unwrap();
        let direct_face = super::global_faces::cut_free_grid_faces(&native, &mut work)
            .unwrap()
            .unwrap();
        let ordinary_face = build_global_face_topology(frame, &sources, &native).unwrap();
        assert_eq!(direct_face.local_to_global, ordinary_face.local_to_global);
        assert_eq!(
            direct_face.span_global_faces,
            ordinary_face.span_global_faces
        );
        assert_eq!(direct_face.component_hosts, ordinary_face.component_hosts);
        assert_eq!(
            direct_face.cut_interval_faces,
            ordinary_face.cut_interval_faces
        );
        assert_eq!(
            direct_face.source_node_faces,
            ordinary_face.source_node_faces
        );
        assert_eq!(
            direct_face.source_point_faces,
            ordinary_face.source_point_faces
        );
        let support = GlobalFaceRowOccupancy::ringless_grid_support(
            &sources,
            &native,
            direct_face.count,
            &mut work,
        )
        .unwrap();
        let q = ExactGeographicQ::attach_support(
            &sources,
            native,
            keys,
            direct_face,
            support,
            &mut work,
        )
        .unwrap();
        let topology = ExactGeographicTopology {
            sources,
            chart,
            q,
            publication_frame: Space::default(),
            construction_budget: ExpansionBudget::new("Chart port selection", "computed edges"),
        };
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let access = || Ok(&metric);
        let mut growth = topology.expansion_budget("Chart port selection", "computed edges");
        let selected =
            super::OriginalChartSelection::new(&topology, OverlayOp::Intersection, &mut work)
                .unwrap()
                .realize_grid(
                    OverlayOp::Intersection,
                    CoordinateAxes::XYZ,
                    Some(&access),
                    &mut growth,
                    &mut work,
                )
                .unwrap()
                .unwrap();
        if incident {
            let Shape::Point(point) = selected else {
                panic!("expected only the common literal point");
            };
            assert_eq!([point.x, point.y], [2.0, 0.0]);
            assert!((point.z().unwrap() - 35.0).abs() < 1e-11);
        } else {
            assert!(selected.is_empty());
        }
    }
}

#[test]
fn literal_chart_realization_does_not_round_a_new_crossing() {
    use crate::geometry::overlay::OverlayOp;
    use crate::geometry::{CoordinateAxes, Shape};
    let frame = GeographicFrame::crs84();
    let shapes = [
        crate::io::parse_wkt("LINESTRING(0 0,1 1)").unwrap(),
        crate::io::parse_wkt("LINESTRING(0 1,0.5 0)").unwrap(),
    ];
    let inputs =
        crate::geographic::GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
    let topology =
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap();
    let mut work = crate::work::Unmetered;
    let op = OverlayOp::Intersection;
    let selection = super::OriginalChartSelection::new(&topology, op, &mut work).unwrap();
    let mut growth = topology.expansion_budget("Chart literal control", "computed edges");
    assert!(
        selection
            .realize_grid::<crate::crs::GeodesicMetric>(
                op,
                CoordinateAxes::XY,
                None,
                &mut growth,
                &mut work
            )
            .unwrap()
            .is_none()
    );
    let ordinary = selection
        .realize::<crate::crs::GeodesicMetric>(
            op,
            CoordinateAxes::XY,
            false,
            None,
            &mut growth,
            &mut work,
        )
        .unwrap();
    assert!(
        matches!(ordinary, Shape::Point(point) if point.x.to_bits() == (1.0_f64 / 3.0).to_bits())
    );
}

impl ExactGeographicQ {
    /// Borrow known occupied support; a rejected source ring still retains
    /// its raw quotient for validity inspection and explicit repair.
    pub(in crate::geometry::topology) fn support(&self) -> Result<&super::GlobalFaceRowProducts> {
        match &self.support {
            super::AreaState::Admitted { support, .. } => Ok(support),
            super::AreaState::Rejected { rejected, .. } => Err(GeometryErrorKind::Invalid(
                format!(
                    "geographic source ring {} does not establish a single-sheet region",
                    rejected
                        .issues
                        .first()
                        .expect("rejected support has an issue")
                        .ring
                        .0
                )
                .into(),
            )
            .into()),
        }
    }

    pub(in crate::geometry::topology) fn build(
        frame: GeographicFrame,
        sources: &ExactGeographicChartInventory,
        chart: &NodedExactChart,
    ) -> Result<Self> {
        if sources.frame != frame {
            return Err(GeometryErrorKind::Invalid(
                "exact geographic Q frame differs from its source inventory".into(),
            )
            .into());
        }
        let cut = select_cut(frame, chart)?;
        let (cut_chart, node_keys) = make_cut_chart(frame, sources, chart, &cut)?;
        Self::finish_cut_chart(
            frame,
            sources,
            cut_chart,
            node_keys,
            &mut crate::work::Unmetered,
        )
    }

    fn finish_cut_chart(
        frame: GeographicFrame,
        sources: &ExactGeographicChartInventory,
        cut_chart: super::CutChart,
        node_keys: Vec<QNodeKey>,
        work: &mut impl Work,
    ) -> Result<Self> {
        let topology = QuotientFaces::build_with_work(frame, cut_chart, work)?;
        let global = build_global_face_topology(frame, sources, &topology)?;
        let support = GlobalFaceRowOccupancy::build(global.count, sources, &topology, &global)?;
        Self::attach_support(sources, topology, node_keys, global, support, work)
    }

    fn attach_support(
        sources: &ExactGeographicChartInventory,
        topology: QuotientFaces,
        node_keys: Vec<QNodeKey>,
        global: super::GlobalFaceTopology,
        support: super::AreaState,
        work: &mut impl Work,
    ) -> Result<Self> {
        let cut = topology.cut.try_clone_with_work(work)?;
        let span_line_rows = build_span_line_rows(sources, &topology.spans, work)?;
        let node_line_boundary_rows =
            super::row_support::build_node_line_boundary_rows_with_work(sources, &topology, work)?;
        Ok(Self {
            cut,
            ports: topology.ports.into_boxed_slice(),
            nodes: topology.nodes.into_boxed_slice(),
            node_keys: node_keys.into_boxed_slice(),
            node_ports: topology.node_ports,
            spans: topology.spans.into_boxed_slice(),
            darts: topology.darts.into_boxed_slice(),
            span_darts: topology.span_darts.into_boxed_slice(),
            fans: topology.fans,
            dart_positions: topology.dart_positions.into_boxed_slice(),
            dart_faces: topology.dart_faces.into_boxed_slice(),
            local_faces: topology.local_faces.into_boxed_slice(),
            node_components: topology.node_components.into_boxed_slice(),
            span_local_faces: topology.span_local_faces.into_boxed_slice(),
            source_edge_ports: topology.source_edge_ports.into_boxed_slice(),
            source_point_ports: topology.source_point_ports.into_boxed_slice(),
            cut_index: topology.cut_index,
            component_hosts: global.component_hosts.into_boxed_slice(),
            global_face_of_local: global.local_to_global.into_boxed_slice(),
            span_global_faces: global.span_global_faces.into_boxed_slice(),
            cut_interval_faces: global.cut_interval_faces.into_boxed_slice(),
            source_node_faces: global.source_node_faces.into_boxed_slice(),
            source_point_faces: global.source_point_faces.into_boxed_slice(),
            global_face_count: global.count,
            support,
            span_line_rows,
            node_line_boundary_rows,
            #[cfg(test)]
            host_status_comparisons: global.host_status_comparisons,
            #[cfg(test)]
            host_status_max_height: global.host_status_max_height,
            #[cfg(test)]
            seed_face: global.seed_face,
            #[cfg(test)]
            seed_winding: global.seed_winding.into_boxed_slice(),
        })
    }

    pub(in crate::geometry::topology) fn span_is_collapsed_pole(
        &self,
        span_index: usize,
    ) -> Result<bool> {
        let span = self
            .spans
            .get(span_index)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q span index is out of range".into()))?;
        if span.nodes[0] != span.nodes[1] {
            return Ok(false);
        }
        let node = self
            .nodes
            .get(span.nodes[0].0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q span has an unknown node".into()))?;
        Ok(node.pole.is_some())
    }

    pub(in crate::geometry::topology::q) fn locate_point(
        &self,
        topology: &ExactGeographicTopology,
        source_point: &ExactChartPoint,
        row: SourceRowId,
    ) -> Result<ExactGeographicPointLocation> {
        let support = self.support()?;
        let point = lift_query_point(topology.sources.frame, &self.cut, source_point)?;
        let frame = topology.sources.frame;
        if point
            .y
            .try_cmp(&ExactRational::from_f64(
                frame.chart_pole_latitude(ChartPole::North),
            ))?
            .is_eq()
        {
            if let Some(node) = self
                .nodes
                .iter()
                .find(|node| node.pole == Some(ChartPole::North))
            {
                return locate_q_node(self, support, node.id, row);
            }
            let interval = self.cut_index.pole_interval_id(ChartPole::North)?;
            let face = *self
                .cut_interval_faces
                .get(interval.0 as usize)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q north-pole interval has no global face".into())
                })?;
            return Ok(location_in_global_face(support, face, row));
        }
        if point
            .y
            .try_cmp(&ExactRational::from_f64(
                frame.chart_pole_latitude(ChartPole::South),
            ))?
            .is_eq()
        {
            if let Some(node) = self
                .nodes
                .iter()
                .find(|node| node.pole == Some(ChartPole::South))
            {
                return locate_q_node(self, support, node.id, row);
            }
            let interval = self.cut_index.pole_interval_id(ChartPole::South)?;
            let face = *self
                .cut_interval_faces
                .get(interval.0 as usize)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q south-pole interval has no global face".into())
                })?;
            return Ok(location_in_global_face(support, face, row));
        }

        let cut_east = self
            .cut
            .try_add(&ExactRational::from_f64(frame.longitude().period()))?;
        let mut matched_node = q_port_node(&self.ports, &point)?;
        if matched_node.is_none() && point.x.try_cmp(&self.cut)?.is_eq() {
            let east_alias = ExactChartPoint::from_rationals(cut_east.clone(), point.y.clone());
            matched_node = q_port_node(&self.ports, &east_alias)?;
        } else if matched_node.is_none() && point.x.try_cmp(&cut_east)?.is_eq() {
            let west_alias = ExactChartPoint::from_rationals(self.cut.clone(), point.y.clone());
            matched_node = q_port_node(&self.ports, &west_alias)?;
        }
        if let Some(node) = matched_node {
            return locate_q_node(self, support, node, row);
        }
        if point.x.try_cmp(&self.cut)?.is_eq() || point.x.try_cmp(&cut_east)?.is_eq() {
            return self.location_at_cut(support, &point.y, row);
        }

        let query = outward_segment_proxy(&point, &point)?;
        let mut boundary_span = None;
        let mut boundary_node = None;
        let mut failure = None;
        let candidates = support
            .spatial_index
            .for_each_candidate(query, |item| match item {
                QSpatialItem::Span(span_index) => {
                    let Some(span) = self.spans.get(span_index) else {
                        failure = Some(
                            GeometryErrorKind::Invalid("Q point index has an unknown span".into())
                                .into(),
                        );
                        return std::ops::ControlFlow::Break(());
                    };
                    let Some(start) = self.ports.get(span.ports[0].0 as usize) else {
                        failure = Some(
                            GeometryErrorKind::Invalid("Q point span has no start port".into())
                                .into(),
                        );
                        return std::ops::ControlFlow::Break(());
                    };
                    let Some(end) = self.ports.get(span.ports[1].0 as usize) else {
                        failure = Some(
                            GeometryErrorKind::Invalid("Q point span has no end port".into())
                                .into(),
                        );
                        return std::ops::ControlFlow::Break(());
                    };
                    match point_on_exact_segment(&point, &start.point, &end.point) {
                        Ok(true) => {
                            if boundary_span.is_some_and(|previous| previous != span_index) {
                                failure = Some(
                                    GeometryErrorKind::Invalid(
                                        "an exact Q query meets un-noded spans".into(),
                                    )
                                    .into(),
                                );
                                std::ops::ControlFlow::Break(())
                            } else {
                                boundary_span = Some(span_index);
                                std::ops::ControlFlow::Break(())
                            }
                        },
                        Ok(false) => std::ops::ControlFlow::Continue(()),
                        Err(error) => {
                            failure = Some(error);
                            std::ops::ControlFlow::Break(())
                        },
                    }
                },
                QSpatialItem::Point(port_id) => {
                    let Some(port) = self.ports.get(port_id.0 as usize) else {
                        failure = Some(
                            GeometryErrorKind::Invalid("Q point index has an unknown port".into())
                                .into(),
                        );
                        return std::ops::ControlFlow::Break(());
                    };
                    match port.point.same_position(&point) {
                        Ok(true) => {
                            boundary_node = Some(port.node);
                            std::ops::ControlFlow::Break(())
                        },
                        Ok(false) => std::ops::ControlFlow::Continue(()),
                        Err(error) => {
                            failure = Some(error);
                            std::ops::ControlFlow::Break(())
                        },
                    }
                },
            })?;
        if let Some(error) = failure {
            return Err(error);
        }
        if let Some(node) = boundary_node {
            return locate_q_node(self, support, node, row);
        }
        if let Some(span) = boundary_span {
            return Ok(locate_q_span(self, support, span, row));
        }
        if candidates.is_break() {
            return Err(GeometryErrorKind::Invalid(
                "Q point index stopped without an exact contact".into(),
            )
            .into());
        }
        if topology.sources.polygons.is_empty() {
            return Ok(location_in_area_face(false));
        }
        self.location_from_cut_ray(support, &point, row)
    }

    pub(in crate::geometry::topology::q) fn location_at_cut(
        &self,
        support: &super::GlobalFaceRowLocations,
        latitude: &ExactRational,
        row: SourceRowId,
    ) -> Result<ExactGeographicPointLocation> {
        let interval = self.cut_index.interval_at(latitude, 1)?;
        let face = *self
            .cut_interval_faces
            .get(interval.id.0 as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("Q cut interval has no global face".into())
            })?;
        Ok(location_in_global_face(support, face, row))
    }

    pub(in crate::geometry::topology::q) fn location_from_cut_ray(
        &self,
        support: &super::GlobalFaceRowProducts,
        point: &ExactChartPoint,
        row: SourceRowId,
    ) -> Result<ExactGeographicPointLocation> {
        let interval = self.cut_index.interval_at(&point.y, 1)?;
        let face = *self
            .cut_interval_faces
            .get(interval.id.0 as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("Q cut interval has no global face".into())
            })?;
        let mut area_inside = q_face_has_row(support, face, row);
        let cut_point = ExactChartPoint::from_rationals(self.cut.clone(), point.y.clone());
        let query = outward_segment_proxy(&cut_point, point)?;
        let mut failure = None;
        let candidates = support.spatial_index.for_each_candidate(query, |item| {
            let QSpatialItem::Span(span_index) = item else {
                return std::ops::ControlFlow::Continue(());
            };
            match span_crosses_north_ray(self, support, span_index, point, row) {
                Ok(crosses) => {
                    if crosses {
                        area_inside = !area_inside;
                    }
                    std::ops::ControlFlow::Continue(())
                },
                Err(error) => {
                    failure = Some(error);
                    std::ops::ControlFlow::Break(())
                },
            }
        })?;
        if let Some(error) = failure {
            return Err(error);
        }
        if candidates.is_break() {
            return Err(GeometryErrorKind::Invalid(
                "Q point ray stopped without an exact query result".into(),
            )
            .into());
        }
        Ok(location_in_area_face(area_inside))
    }

    pub(in crate::geometry::topology::q) fn classify_rectangle(
        &self,
        topology: &ExactGeographicTopology,
        bounds: Bounds,
        row: SourceRowId,
    ) -> Result<Option<ExactGeographicRectangleLocation>> {
        let support = self.support()?;
        let Some(windows) = ExactQRectangleWindows::new(topology.sources.frame, &self.cut, bounds)?
        else {
            return Ok(None);
        };
        let corners = [
            Point::new_raw_xy(bounds.minx(), bounds.miny()),
            Point::new_raw_xy(bounds.maxx(), bounds.miny()),
            Point::new_raw_xy(bounds.maxx(), bounds.maxy()),
            Point::new_raw_xy(bounds.minx(), bounds.maxy()),
        ];
        let mut corners_covered = true;
        let mut intersects = false;
        for corner in corners {
            let location = topology.locate_point(corner)?;
            corners_covered &= location.area != Loc::Exterior;
            intersects |= location.geometry != Loc::Exterior;
        }
        let center = Point::new_raw_xy(
            f64::midpoint(bounds.minx(), bounds.maxx()),
            f64::midpoint(bounds.miny(), bounds.maxy()),
        );
        let center_location = topology.locate_point(center)?;
        let covered = corners_covered && center_location.area == Loc::Interior;
        intersects |= center_location.geometry != Loc::Exterior;
        if intersects && !covered {
            return Ok(Some(ExactGeographicRectangleLocation::Boundary));
        }

        let mut area_boundary_enters = false;
        let mut support_intersects = false;
        for rectangle in windows.iter() {
            let query = rectangle.outward_query_segment()?;
            let mut failure: Option<crate::error::Error> = None;
            let candidates = support.spatial_index.for_each_candidate(query, |item| {
                match item {
                    QSpatialItem::Span(span_index) => {
                        let Some(span) = self.spans.get(span_index) else {
                            failure = Some(
                                GeometryErrorKind::Invalid(
                                    "Q rectangle index has an unknown span".into(),
                                )
                                .into(),
                            );
                            return std::ops::ControlFlow::Break(());
                        };
                        let Some(start) = self.ports.get(span.ports[0].0 as usize) else {
                            failure = Some(
                                GeometryErrorKind::Invalid(
                                    "Q rectangle span has no start port".into(),
                                )
                                .into(),
                            );
                            return std::ops::ControlFlow::Break(());
                        };
                        let Some(end) = self.ports.get(span.ports[1].0 as usize) else {
                            failure = Some(
                                GeometryErrorKind::Invalid(
                                    "Q rectangle span has no end port".into(),
                                )
                                .into(),
                            );
                            return std::ops::ControlFlow::Break(());
                        };
                        let faces = self.span_global_faces.get(span_index).copied().flatten();
                        let (area_left, area_right) =
                            faces.map_or((false, false), |[left, right]| {
                                (
                                    q_face_has_row(support, left, row),
                                    q_face_has_row(support, right, row),
                                )
                            });
                        let line = self.span_line_rows.contains(span_index, row);
                        let collapsed = support.span_collapsed_rows.contains(span_index, row);
                        let support = area_left || area_right || line || collapsed;
                        match rectangle.segment_intersects_closed(&start.point, &end.point) {
                            Ok(true) if support => support_intersects = true,
                            Ok(_) => {},
                            Err(error) => {
                                failure = Some(error);
                                return std::ops::ControlFlow::Break(());
                            },
                        }
                        if area_left != area_right {
                            match rectangle.segment_intersects_open(&start.point, &end.point) {
                                Ok(true) => area_boundary_enters = true,
                                Ok(false) => {},
                                Err(error) => {
                                    failure = Some(error);
                                    return std::ops::ControlFlow::Break(());
                                },
                            }
                        }
                    },
                    QSpatialItem::Point(port_id) => {
                        let Some(port) = self.ports.get(port_id.0 as usize) else {
                            failure = Some(
                                GeometryErrorKind::Invalid(
                                    "Q rectangle index has an unknown point port".into(),
                                )
                                .into(),
                            );
                            return std::ops::ControlFlow::Break(());
                        };
                        let node_index = port.node.0 as usize;
                        if support.node_point_rows.contains(node_index, row) {
                            match rectangle.contains_closed(&port.point) {
                                Ok(true) => support_intersects = true,
                                Ok(false) => {},
                                Err(error) => {
                                    failure = Some(error);
                                    return std::ops::ControlFlow::Break(());
                                },
                            }
                        }
                    },
                }
                if (covered && area_boundary_enters) || (!covered && support_intersects) {
                    std::ops::ControlFlow::Break(())
                } else {
                    std::ops::ControlFlow::Continue(())
                }
            })?;
            if let Some(error) = failure {
                return Err(error);
            }
            if candidates.is_break() {
                break;
            }
        }
        if covered && !area_boundary_enters {
            Ok(Some(ExactGeographicRectangleLocation::Interior))
        } else if intersects || support_intersects || area_boundary_enters {
            Ok(Some(ExactGeographicRectangleLocation::Boundary))
        } else {
            Ok(Some(ExactGeographicRectangleLocation::Outside))
        }
    }
}

impl HeapSize for ExactGeographicQ {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the already-owned Q buffers as an estimate"
    )]
    fn heap_bytes(&self) -> usize {
        self.ports.len() * std::mem::size_of::<QPort>()
            + self
                .ports
                .iter()
                .map(|port| point_heap_bytes(&port.point))
                .sum::<usize>()
            + self.nodes.len() * std::mem::size_of::<QNode>()
            + self.node_keys.len() * std::mem::size_of::<QNodeKey>()
            + self
                .node_keys
                .iter()
                .map(|key| match key {
                    QNodeKey::Source(_) => 0,
                    QNodeKey::Cut(latitude) => rational_heap_bytes(latitude),
                })
                .sum::<usize>()
            + self.node_ports.buffer_bytes()
            + self.spans.len() * std::mem::size_of::<ChartSpan>()
            + self
                .spans
                .iter()
                .map(|span| {
                    span.owners.len() * std::mem::size_of::<QSpanOwner>()
                        + span
                            .owners
                            .iter()
                            .map(|owner| source_range_heap_bytes(&owner.source_range))
                            .sum::<usize>()
                })
                .sum::<usize>()
            + self.darts.len() * std::mem::size_of::<QDart>()
            + self.span_darts.len() * std::mem::size_of::<Option<QDartId>>()
            + self.fans.buffer_bytes()
            + self.dart_positions.len() * std::mem::size_of::<usize>()
            + self.dart_faces.len() * std::mem::size_of::<QLocalFaceId>()
            + self.local_faces.len() * std::mem::size_of::<QLocalFace>()
            + self.node_components.len() * std::mem::size_of::<QComponentId>()
            + self.span_local_faces.len() * std::mem::size_of::<Option<[QLocalFaceId; 2]>>()
            + self.source_edge_ports.len() * std::mem::size_of::<[QPortId; 2]>()
            + self.source_point_ports.len() * std::mem::size_of::<QPortId>()
            + self.cut_index.heap_bytes()
            + self.component_hosts.len() * std::mem::size_of::<Option<GlobalFaceId>>()
            + self.global_face_of_local.len() * std::mem::size_of::<GlobalFaceId>()
            + self.span_global_faces.len() * std::mem::size_of::<Option<[GlobalFaceId; 2]>>()
            + self.cut_interval_faces.len() * std::mem::size_of::<GlobalFaceId>()
            + self.source_node_faces.len() * std::mem::size_of::<Option<GlobalFaceId>>()
            + self.source_point_faces.len() * std::mem::size_of::<Option<GlobalFaceId>>()
            + self.support.heap_bytes()
            + self.span_line_rows.heap_bytes()
            + self.node_line_boundary_rows.heap_bytes()
            + {
                #[cfg(test)]
                {
                    self.seed_winding.len() * std::mem::size_of::<i64>()
                }
                #[cfg(not(test))]
                {
                    0
                }
            }
    }
}

impl RootCatalog for ExactGeographicTopology {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        if let Some(edge) = self.sources.edges.get(root.index()) {
            let source = RootCatalog::source_root(&self.sources, root)?;
            let RootSourceData::ChartEdge { points, .. } = source else {
                return None;
            };
            return Some(RootSourceData::ChartEdge {
                frame: &self.sources.frame,
                points,
                longitude: Some(edge.retained_longitude()),
            });
        }
        RootCatalog::source_root(&self.sources, root)
    }

    fn source_record(&self, root: RootId) -> usize {
        RootCatalog::source_record(&self.sources, root)
    }

    fn source_edge(&self, root: RootId) -> usize {
        RootCatalog::source_edge(&self.sources, root)
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        RootCatalog::source_vertex(&self.sources, root, end)
    }

    fn source_weight(&self, record: usize) -> Option<&crate::geometry::ExactDyadic> {
        RootCatalog::source_weight(&self.sources, record)
    }
}
impl ExactGeographicTopology {
    pub(crate) fn from_views<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = crate::geographic::ScalarGeographicView<'a>>,
    ) -> Result<Self> {
        Self::from_views_with_publication_frame(frame, Space::default(), views)
    }

    pub(in crate::geometry) fn from_views_with_publication_frame<'a>(
        frame: GeographicFrame,
        publication_frame: Space,
        views: impl ExactSizeIterator<Item = crate::geographic::ScalarGeographicView<'a>>,
    ) -> Result<Self> {
        let mut budget =
            crate::geometry::ExpansionBudget::new("geographic topology", "exact chart noding");
        let mut work = crate::work::Unmetered;
        let sources =
            ExactGeographicChartInventory::collect_views_with_work(frame, views, &mut work)?;
        Self::build_with_publication_frame(
            frame,
            sources,
            publication_frame,
            &mut budget,
            &mut work,
        )
    }

    /// Select bounded nonpolar Chart cells on the grid account.
    /// Point-domain incompatibility and missing route authority are distinct from Empty.
    pub(in crate::geometry) fn select_grid_chart<M: crate::geometry::ChartMetric>(
        frame: GeographicFrame,
        views: &[crate::geographic::ScalarGeographicView<'_>],
        size: (f64, f64),
        origin: (f64, f64),
        axes: crate::geometry::CoordinateAxes,
        operation: crate::geometry::OverlayOp,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut impl Work,
    ) -> Result<ChartGridSelection> {
        Self::select_grid_chart_in_slab(
            frame, views, size, origin, axes, operation, metric, None, work,
        )
    }

    fn select_grid_chart_in_slab<M: crate::geometry::ChartMetric, W: Work>(
        frame: GeographicFrame,
        views: &[crate::geographic::ScalarGeographicView<'_>],
        size: (f64, f64),
        origin: (f64, f64),
        axes: crate::geometry::CoordinateAxes,
        operation: crate::geometry::OverlayOp,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        slab: Option<[f64; 2]>,
        work: &mut W,
    ) -> Result<ChartGridSelection> {
        use ChartGridSelection::{
            IncompatibleMandatoryPin, IncompatibleSelectedSignedBranch, Selected, Unresolved,
        };

        use super::super::exact::PeriodicGridRoute;
        let inside_slab = |chart: &NodedExactChart, work: &mut W| -> Result<bool> {
            let Some([lo, hi]) = slab else {
                return Ok(true);
            };
            let [lo, hi] = [lo, hi].map(ExactRational::from_f64);
            // Every real station, optional knot and routed endpoint has a
            // port. Affine Chart spans and their cut subdivisions cannot
            // leave the interval between two admitted endpoint latitudes.
            for port in &chart.ports {
                work.charge_into_error(1)?;
                if port.point.y.try_cmp_with_work(&lo, work)?.is_lt()
                    || port.point.y.try_cmp_with_work(&hi, work)?.is_gt()
                {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        let grid = PlanarGrid::new(size, origin);
        let mut collection_input = false;
        let input = views.iter().copied().inspect(|view| {
            collection_input |=
                matches!(view.shape(), crate::geometry::Shape::GeometryCollection(_));
        });
        let mut sources =
            ExactGeographicChartInventory::collect_grid_nonareal_views(frame, input, grid, work)?;
        if !sources.prepare_grid_point_pins(grid, work)?
            || (slab.is_none() && !sources.admits_grid_line_boundary_latitudes(grid, work)?)
        {
            return Ok(IncompatibleMandatoryPin);
        }
        sources.deactivate_grid_shared_return(axes, work)?;
        // A retired boundary owns no active edge or endpoint port.
        // Retained paths still resolve fields against their original records.
        sources.deactivate_forced_grid_rings(size, origin, work)?;
        if sources.polygons.is_empty()
            && sources.edges.is_empty()
            && sources.source_catalog.points.is_empty()
        {
            return Ok(Selected(crate::geometry::Shape::typed_empty(
                crate::geometry::GeometryKind::LineString,
                axes,
            )));
        }
        let half = frame.longitude().half_period();
        let principal = |chart: &NodedExactChart, work: &mut _| {
            certify_closed_chart_grid(
                &sources,
                frame,
                chart,
                [-half, half].map(ExactRational::from_f64),
                work,
            )
        };
        let periodic = if let Some((chart, synthetic, proof)) =
            sources.direct_grid_periodic_rings(grid, work)?
        {
            Some(PeriodicGridRoute::Ready {
                chart,
                synthetic,
                proof,
            })
        } else {
            // Recovery admits original ring ownership, not a particular
            // container type. Its native geometry/row restrictions still apply.
            sources.contact_grid_periodic_rings(grid, axes, work)?
        };
        if let Some(route) = periodic {
            let paired = matches!(&route, PeriodicGridRoute::Ready {
                proof: super::super::exact::PeriodicRouteProof::PairedMeridians(_),
                ..
            });
            let Some((chart, synthetic, drawn, groups)) =
                super::periodic_embedding::certify_route(&sources, route, grid, work)?
            else {
                return Ok(Unresolved);
            };
            if !inside_slab(&chart, work)? {
                return Ok(Unresolved);
            }
            let support = if paired {
                GlobalFaceRowOccupancy::grid_member_area_support(
                    &sources,
                    &drawn.quotient,
                    &drawn.faces,
                    work,
                )?
            } else {
                GlobalFaceRowOccupancy::periodic_grid_support(
                    &sources,
                    &drawn.quotient,
                    &drawn.faces,
                    work,
                )?
            };
            let Some(support) = support else {
                return Ok(Unresolved);
            };
            if let Some(groups) = groups
                && !super::periodic_embedding::certify_grouped_faces(
                    groups, &drawn, &support, work,
                )?
            {
                return Ok(Unresolved);
            }
            let q = drawn.into_supported_quotient(&sources, support, work)?;
            let topology = Self {
                sources,
                chart,
                q,
                publication_frame: Space::default(),
                construction_budget: ExpansionBudget::new("Chart grid cap", "computed edges"),
            };
            return super::OriginalChartSelection::new(&topology, operation, work)?
                .emit_literal_periodic(&synthetic, axes, metric, work)
                .map(ChartGridSelection::from);
        }
        // The ordinary closed proof certifies each source polygon and
        // unions its support with other members of the same original row.
        // The periodic collection-specific belt/tail proof above is unchanged.
        let shortcut = match (collection_input, sources.edges.len()) {
            (false, 1) if !sources.source_catalog.points.is_empty() => {
                sources.direct_grid_marked_line(size, origin, work)?
            },
            (false, 2) if sources.lines.len() == 2 && sources.source_catalog.points.is_empty() => {
                sources.direct_grid_pair(size, origin, work)?
            },
            _ => None,
        };
        let mut drawing = if let Some(chart) = shortcut {
            principal(&chart, work)?.map(|q| (chart, q))
        } else {
            None
        };
        let mut located_pins = Vec::new();
        if drawing.is_none() {
            drawing = sources.find_grid_anchored_words(
                size,
                origin,
                axes,
                false,
                Some(&mut located_pins),
                principal,
                work,
            )?;
        }
        // A seam vertex can end two signed pieces without increasing the
        // piece count. Unlike a synthetic interior split, it is an authored
        // station, but still needs a continuous lift off the signed cut.
        let period = frame.longitude().period();
        let mut uses_seam = sources.pieces.len() > sources.edges.len();
        if drawing.is_none() && !uses_seam && !sources.polygons.is_empty() {
            for index in 0..sources.edges.len() {
                work.charge_into_error(1)?;
                if sources
                    .source_edge_points(super::super::exact::SourceEdgeId(index as u32))
                    .iter()
                    .any(|p| frame.is_literal_seam(p.x))
                {
                    uses_seam = true;
                    break;
                }
            }
        }
        if drawing.is_none() && located_pins.is_empty() && uses_seam {
            drawing = sources.find_grid_anchored_words(
                size,
                origin,
                axes,
                true,
                Some(&mut located_pins),
                |chart, work| {
                    certify_closed_chart_grid(
                        &sources,
                        frame,
                        chart,
                        [0.0, period].map(ExactRational::from_f64),
                        work,
                    )
                },
                work,
            )?;
        }
        // Closed-strip certification transfers only source ports. An
        // edge-free cut changes their longitude lift, not their clocks
        // or which signed literal is written.
        if drawing.is_none()
            && located_pins.is_empty()
            && uses_seam
            && let Some(west) = chart_grid_common_cut(&sources, grid, work)?
            && !west.is_zero()
        {
            drawing = sources.find_grid_words_in_cut(
                size,
                origin,
                axes,
                Some(&west),
                Some(&mut located_pins),
                |chart, work| {
                    let east = west.try_add_with_work(&ExactRational::from_f64(period), work)?;
                    certify_closed_chart_grid(
                        &sources,
                        frame,
                        chart,
                        [west.try_clone_with_work(work)?, east],
                        work,
                    )
                },
                work,
            )?;
        }
        if drawing.is_none()
            && located_pins.is_empty()
            && uses_seam
            && let Some((chart, synthetic)) = sources.aligned_grid_chart(grid, work)?
        {
            if !inside_slab(&chart, work)? {
                return Ok(Unresolved);
            }
            let drawn = super::periodic_embedding::signed_grid_faces(&sources, &chart, work)?;
            let support = if sources.polygons.is_empty() {
                GlobalFaceRowOccupancy::ringless_grid_support(
                    &sources,
                    &drawn.quotient,
                    drawn.faces.count,
                    work,
                )?
            } else {
                let Some(support) = GlobalFaceRowOccupancy::grid_member_area_support(
                    &sources,
                    &drawn.quotient,
                    &drawn.faces,
                    work,
                )?
                else {
                    return Ok(Unresolved);
                };
                support
            };
            let q = drawn.into_supported_quotient(&sources, support, work)?;
            let topology = Self {
                sources,
                chart,
                q,
                publication_frame: Space::default(),
                construction_budget: ExpansionBudget::new(
                    "Chart grid unchanged layout",
                    "computed edges",
                ),
            };
            return super::OriginalChartSelection::new(&topology, operation, work)?
                .emit_literal_periodic(&synthetic, axes, metric, work)
                .map(ChartGridSelection::from);
        }
        // Identity words preserve all source events exactly. Ordinary set
        // occupancy, not the moved-member profile, decides which of their
        // boundaries actually separate occupied rows.
        if drawing.is_none()
            && located_pins.is_empty()
            && !uses_seam
            && let Some((chart, synthetic)) = sources.aligned_grid_chart(grid, work)?
            && inside_slab(&chart, work)?
        {
            let cut = super::cut_selection::select_cut_from_ports_with_work(frame, &chart, work)?;
            let (cut_chart, keys) =
                super::cut_chart::make_cut_chart_with_work(frame, &sources, &chart, &cut, work)?;
            let q = ExactGeographicQ::finish_cut_chart(frame, &sources, cut_chart, keys, work)?;
            let topology = Self {
                sources,
                chart,
                q,
                publication_frame: Space::default(),
                construction_budget: ExpansionBudget::new(
                    "Chart grid identity layout",
                    "computed edges",
                ),
            };
            return super::OriginalChartSelection::new(&topology, operation, work)?
                .emit_literal_periodic(&synthetic, axes, metric, work)
                .map(ChartGridSelection::from);
        }
        let Some((chart, q)) = drawing else {
            // Only the whole operation can delegate row slabs. Each child
            // still owns the same single-drawing recovery and publication.
            let slabs = if slab.is_none() {
                sources.grid_row_slabs(grid, work)?
            } else {
                None
            };
            let Some(slabs) = slabs else {
                let Some(route) =
                    sources.moved_signed_grid_chart(grid, uses_seam, &located_pins, work)?
                else {
                    return Ok(Unresolved);
                };
                let Some((chart, synthetic, drawn)) =
                    super::periodic_embedding::certify_moved_signed_grid(
                        &sources, route, grid, work,
                    )?
                else {
                    return Ok(Unresolved);
                };
                if !inside_slab(&chart, work)? {
                    return Ok(Unresolved);
                }
                let Some(support) = GlobalFaceRowOccupancy::grid_member_area_support(
                    &sources,
                    &drawn.quotient,
                    &drawn.faces,
                    work,
                )?
                else {
                    return Ok(Unresolved);
                };
                let q = drawn.into_supported_quotient(&sources, support, work)?;
                let topology = Self {
                    sources,
                    chart,
                    q,
                    publication_frame: Space::default(),
                    construction_budget: ExpansionBudget::new(
                        "Chart signed station layout",
                        "computed edges",
                    ),
                };
                return super::OriginalChartSelection::new(&topology, operation, work)?
                    .emit_literal_periodic(&synthetic, axes, metric, work)
                    .map(ChartGridSelection::from);
            };
            let empty =
                crate::geometry::Shape::typed_empty(crate::geometry::GeometryKind::Point, axes);
            let empty = crate::geographic::ScalarGeographicView::previously_admitted(frame, &empty);
            work.charge_product_into_error(views.len(), 1)?;
            let mut local = vec![empty; views.len()];
            let mut parts = Vec::new();
            for GridRowSlab { latitude, rows } in slabs {
                work.charge_product_into_error(views.len(), 1)?;
                for &row in &rows {
                    let (target, value) = local
                        .get_mut(row)
                        .zip(views.get(row))
                        .expect("slab rows belong to the original input views");
                    *target = *value;
                }
                // Select with the same row order, absent row slots, axes,
                // metric and operation account; never combine inputs from
                // different logical rows or discard their multiplicity.
                let selected = match Self::select_grid_chart_in_slab(
                    frame,
                    &local,
                    size,
                    origin,
                    axes,
                    operation,
                    metric,
                    Some(latitude),
                    work,
                )? {
                    Selected(shape) => shape,
                    terminal @ (IncompatibleMandatoryPin
                    | IncompatibleSelectedSignedBranch
                    | Unresolved) => return Ok(terminal),
                };
                super::retained::append_selected_parts(selected, &mut parts, work)?;
                for row in rows {
                    *local
                        .get_mut(row)
                        .expect("slab row was activated in this view buffer") = empty;
                }
            }
            return super::retained::assemble(parts, axes).map(Selected);
        };
        if !inside_slab(&chart, work)? {
            return Ok(Unresolved);
        }
        let topology = Self {
            sources,
            chart,
            q,
            publication_frame: Space::default(),
            construction_budget: ExpansionBudget::new("Chart grid intersection", "computed edges"),
        };

        super::OriginalChartSelection::new(&topology, operation, work)?
            .emit_literal_grid(grid, axes, metric, work)
    }

    pub(crate) fn from_views_with_work_and_expansion_budget<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = crate::geographic::ScalarGeographicView<'a>>,
        budget: &mut ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<Self> {
        let sources = ExactGeographicChartInventory::collect_views_with_work(frame, views, work)?;
        Self::build(frame, sources, budget, work)
    }

    pub(crate) fn from_views_as_set<'a>(
        frame: GeographicFrame,
        views: impl ExactSizeIterator<Item = crate::geographic::ScalarGeographicView<'a>>,
    ) -> Result<Self> {
        Self::from_views_as_set_with_publication_frame(frame, Space::default(), views)
    }

    pub(in crate::geometry) fn from_views_as_set_with_publication_frame<'a>(
        frame: GeographicFrame,
        publication_frame: Space,
        views: impl ExactSizeIterator<Item = crate::geographic::ScalarGeographicView<'a>>,
    ) -> Result<Self> {
        let mut budget =
            crate::geometry::ExpansionBudget::new("geographic topology", "exact chart noding");
        let mut work = crate::work::Unmetered;
        let sources =
            ExactGeographicChartInventory::collect_views_as_set_with_work(frame, views, &mut work)?;
        Self::build_with_publication_frame(
            frame,
            sources,
            publication_frame,
            &mut budget,
            &mut work,
        )
    }

    pub(in crate::geometry::topology::q) fn build(
        frame: GeographicFrame,
        sources: ExactGeographicChartInventory,
        budget: &mut ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<Self> {
        Self::build_with_publication_frame(frame, sources, Space::default(), budget, work)
    }

    pub(in crate::geometry::topology::q) fn build_with_publication_frame(
        frame: GeographicFrame,
        sources: ExactGeographicChartInventory,
        publication_frame: Space,
        budget: &mut ExpansionBudget,
        work: &mut impl Work,
    ) -> Result<Self> {
        let chart = sources.node_with_work(budget, work)?;
        let q = ExactGeographicQ::build(frame, &sources, &chart)?;
        Ok(Self {
            sources,
            chart,
            q,
            publication_frame,
            construction_budget: budget.clone(),
        })
    }

    /// Continue this source preparation's account for one constructive consumer.
    pub(in crate::geometry::topology) fn expansion_budget(
        &self,
        operation: &'static str,
        parameter: &'static str,
    ) -> ExpansionBudget {
        self.construction_budget.continue_for(operation, parameter)
    }

    pub(in crate::geometry) const fn publication_frame(&self) -> &Space {
        &self.publication_frame
    }
}

impl HeapSize for ExactGeographicTopology {
    #[expect(
        clippy::arithmetic_side_effects,
        reason = "HeapSize sums the retained source inventory, exact chart, global Q, and publication-frame estimates"
    )]
    fn heap_bytes(&self) -> usize {
        self.sources.heap_bytes()
            + self.chart.heap_bytes()
            + self.q.heap_bytes()
            + std::mem::size_of_val(&self.publication_frame)
    }
}
