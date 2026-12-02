//! Selection and publication from the canonical spherical cell complex.
//!
//! Selected adjacent faces merge through their omitted interfaces. Boundary
//! walks follow the existing world darts; no angular re-noding, rounded nesting
//! test or second membership engine participates. Source bindings end here.

use super::atoms::AtomGeometry;
use super::cells::{OriginalCells, SphericalCells};
use super::graph::SourceFragment;
use super::graph::original::events::EventOrigin;
use super::support::{Occurrences, SupportCells};
use crate::error::Result;
use crate::geographic::NormalArc;
#[cfg(test)]
use crate::geometry::graph::selected_layout;
use crate::geometry::graph::support::{OriginalSupport, PolygonCell};
use crate::geometry::graph::{ArealLayout, CellSelection, CellTopology, CellWalk, SelectedLayout};
use crate::geometry::ordinates::{
    RequestRowInput, RootEvaluationContext, RootEvaluationStates, RootId, RootRequest,
    SourceParameterUncertainty,
};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, CoordSeq, CoordinateAxes, ExactDyadic, ExactRational, GeometryErrorKind, LineSeq,
    MOrdinate, OverlayOp, Point, Polygon, Ring, Shape, SourceArcContext, ZOrdinate, graph,
};
use crate::work::{Unmetered, Work};

/// Keep only requested ordinates carried by every selected output site.
fn shared_axes<I: Iterator<Item = Point>>(points: I, mut axes: CoordinateAxes) -> CoordinateAxes {
    if axes != CoordinateAxes::XY {
        for point in points {
            axes = axes.intersection(point.axes());
            if axes == CoordinateAxes::XY {
                break;
            }
        }
    }
    axes
}

/// Drop fields excluded by the selected component's axes, without changing XY.
fn retain_axes(point: Point, axes: CoordinateAxes) -> Point {
    Point::new_raw_axes(
        point.x,
        point.y,
        ZOrdinate(point.z().filter(|_| axes.has_z())),
        MOrdinate(point.m().filter(|_| axes.has_m())),
    )
}

/// Resolve an eligible original edge's angular field parameter from its
/// direction. The caller supplies the retained source interval and decides
/// eligibility; this inverse cannot establish incidence or endpoint identity.
pub(super) fn projected_field_parameter<'a>(
    frame: crate::geographic::GeographicFrame,
    records: [Point; 2],
    interval: [f64; 2],
    direction: impl FnOnce() -> Result<&'a [ExactDyadic; 3]>,
) -> Result<ExactRational> {
    projected_field_parameter_with_work(frame, records, interval, direction, &mut Unmetered)
}

pub(super) fn projected_field_parameter_with_work<'a>(
    frame: crate::geographic::GeographicFrame,
    records: [Point; 2],
    interval: [f64; 2],
    direction: impl FnOnce() -> Result<&'a [ExactDyadic; 3]>,
    work: &mut impl Work,
) -> Result<ExactRational> {
    work.charge_into_error(1)?;
    match NormalArc::from_admitted_with_work(frame, &records, work)? {
        Some(arc) => arc.project_direction_unqualified_with_work(
            frame,
            records,
            direction()?,
            interval,
            work,
        ),
        None => Ok(ExactRational::from_f64(interval[0])),
    }
}

/// Collect one field request per original root carried by a span interior.
pub(super) fn interior_field_requests<const RETAIN_OCCURRENCES: bool>(
    sources: &SourceCatalog,
    axes: CoordinateAxes,
    mut roots: Vec<(RootId, [f64; 2])>,
    direction: impl Fn() -> Result<[ExactDyadic; 3]>,
) -> Result<RequestRowInput> {
    let mut row = RequestRowInput {
        axes,
        requests: Vec::new(),
    };
    if roots.is_empty() || (!RETAIN_OCCURRENCES && !axes.has_z() && !axes.has_m()) {
        return Ok(row);
    }
    let ray = std::cell::OnceCell::new();
    roots.sort_unstable_by_key(|(root, _)| root.index());
    for group in roots.chunk_by(|a, b| a.0 == b.0) {
        let [first, ..] = group else {
            continue;
        };
        let root = first.0;
        let (_, path) = sources
            .original_edge_path(root.index())
            .expect("carrier field root belongs to an original edge");
        let interval = group
            .iter()
            .fold([1.0_f64, 0.0_f64], |[lower, upper], (_, interval)| {
                [lower.min(interval[0]), upper.max(interval[1])]
            });
        let parameter = projected_field_parameter(
            sources.spherical_frame(),
            path.edge_points(root.index()),
            interval,
            || ray.get_or_try_init(&direction),
        )?;
        row.requests.push(RootRequest::projected_with_work(
            root,
            parameter,
            SourceParameterUncertainty::Unqualified,
            &mut Unmetered,
        )?);
    }
    Ok(row)
}

/// Field demands attached to selected world components, separate from donor rows.
struct OverlayRequests {
    /// Indexed by selected-face root.
    polygons: Vec<CoordinateAxes>,
    /// Selected residual walks in layout order.
    lines: Vec<CoordinateAxes>,
    /// Selected point nodes in layout order.
    points: Vec<CoordinateAxes>,
    /// Difference restricts demands but retains aggregate donor eligibility.
    first_row_only: bool,
    /// Whether loss of a requested field is an error.
    strict: bool,
    /// Operation associated with a strict field-loss error.
    operation: &'static str,
}

impl OverlayRequests {
    /// Check a selected component against its own original field demand.
    #[expect(
        clippy::indexing_slicing,
        reason = "selected components keep their partition-issued demand ordinals"
    )]
    fn check(
        &self,
        requested: &[CoordinateAxes],
        component: usize,
        axes: CoordinateAxes,
    ) -> Result<()> {
        if self.strict {
            let demand = requested[component];
            if axes.intersection(demand) != demand {
                return Err(GeometryErrorKind::ordinate_dropped(self.operation));
            }
        }
        Ok(())
    }
}

impl OriginalCells {
    /// Reconcile fields at the retained vertices of an undirected merge. The
    /// original spherical events own vertex and arc-interior incidence; their
    /// noding and chart cuts do not enter the chain geometry.
    pub(in crate::geometry) fn resolve_merge_chains<M: ChartMetric>(
        input: &Shape,
        chains: Vec<CoordSeq>,
        frame: crate::geographic::GeographicFrame,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        let mut sites = crate::collections::try_hash_map()?;
        for chain in &chains {
            for point in chain.iter() {
                sites
                    .entry(frame.original_spherical_site_key(point))
                    .or_insert(None);
            }
        }
        let original = Self::build(SourceCatalog::collect(
            context.domain(),
            std::iter::once(input),
            input.axes(),
        )?)?;
        let events = original.atlas.events();
        let mut live = Vec::with_capacity(sites.len());
        for (index, _) in events.events().iter().enumerate() {
            let node = u32::try_from(index).expect("settled source events have u32 IDs");
            if let Some(point) = original.authored_node_point(node)
                && let Some(slot) = sites.get_mut(&frame.original_spherical_site_key(point))
            {
                *slot = Some(live.len());
                live.push(node);
            }
        }
        let requests = original.support_cells().site_requests::<false>(
            &live,
            input.axes(),
            |_, _| true,
            |node| {
                events
                    .predicates()
                    .direction_nomination(events.direction(node))
            },
        )?;
        let evaluated = RootEvaluationContext::new(
            &original.sources,
            context.metric_access(),
            &mut RootEvaluationStates::default(),
        )
        .resolve_rows(&requests, &mut Unmetered)?;
        drop(original);
        let axes = evaluated.iter().fold(input.axes(), |axes, value| {
            CoordinateAxes::new(
                crate::geometry::HasZ(axes.has_z() && value.z_value().is_some()),
                crate::geometry::HasM(axes.has_m() && value.m_value().is_some()),
            )
        });
        let resolved = chains
            .into_iter()
            .map(|chain| {
                chain
                    .try_map_points(|point| {
                        let slot = sites
                            .get(&frame.original_spherical_site_key(point))
                            .copied()
                            .flatten()
                            .expect("a retained vertex belongs to the original event roster");
                        let fields = evaluated
                            .get(slot)
                            .expect("field rows follow requested sites");
                        Ok::<_, crate::error::Error>(Point::new_raw_axes(
                            point.x,
                            point.y,
                            ZOrdinate(fields.z_value().filter(|_| axes.has_z())),
                            MOrdinate(fields.m_value().filter(|_| axes.has_m())),
                        ))
                    })
                    .map(LineSeq::from_proven)
            })
            .collect::<Result<_>>()?;
        Ok(Shape::narrow_lines(axes, resolved))
    }

    /// Publish a selected layout using the same original events for geometry and fields.
    pub(super) fn emit_layout<M: ChartMetric>(
        &self,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        uniform: bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        self.emit_layout_filtered(layout, axes, uniform, |_| true, context)
    }

    pub(super) fn emit_layout_filtered<M: ChartMetric>(
        &self,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        uniform: bool,
        source_rows: impl Fn(usize) -> bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        let events = self.atlas.events();
        self.support_cells().emit_layout_with_requests(
            layout,
            axes,
            source_rows,
            uniform,
            context,
            None,
            |node| self.node_xy(node),
            |node| {
                events
                    .predicates()
                    .direction_nomination(events.direction(node))
            },
            &mut Unmetered,
        )
    }

    /// Retain eligible field roots independently of a cut's angular spelling.
    pub(super) fn computational_field_requests<const RETAIN_OCCURRENCES: bool>(
        &self,
        node: u32,
        axes: CoordinateAxes,
    ) -> Result<RequestRowInput> {
        use super::decomposition::CutOrigin;

        let events = self.atlas.events();
        let direction = || {
            events
                .predicates()
                .direction_nomination(self.atlas.direction(node))
        };
        match self.atlas.node_origin(node) {
            CutOrigin::Semantic(semantic) => Ok(self
                .support_cells()
                .site_requests::<RETAIN_OCCURRENCES>(
                    &[*semantic],
                    axes,
                    |_, _| true,
                    |_| direction(),
                )?
                .pop()
                .expect("one semantic node")),
            CutOrigin::Carrier { atom, .. } => {
                let atoms = events.atoms();
                let roots = atoms
                    .occurrences(atoms.atom(*atom))
                    .iter()
                    .flat_map(|&occurrence| events.occurrence_fragments(occurrence))
                    .filter_map(|fragment| match fragment {
                        SourceFragment::Edge {
                            source, section, ..
                        } => Some((
                            RootId::from_index(u32::try_from(source).expect("native source width")),
                            section.interval(),
                        )),
                        SourceFragment::Point { .. } => None,
                    })
                    .collect();
                interior_field_requests::<RETAIN_OCCURRENCES>(&self.sources, axes, roots, direction)
            },
            CutOrigin::Corner => Ok(RequestRowInput {
                axes,
                requests: Vec::new(),
            }),
        }
    }

    /// Resolve the sewn mesh's site records in one original field evaluation.
    pub(in crate::geometry) fn mesh_records<M: ChartMetric>(
        &self,
        points: &[Point],
        nodes: impl Iterator<Item = Option<(bool, u32)>>,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        let requests = nodes
            .zip(points)
            .map(|(node, &point)| match node {
                Some((true, node)) => self.computational_field_requests::<false>(node, axes),
                Some((false, dart)) => {
                    use crate::geographic::spherical_angles::predicates::Direction;
                    let events = self.atlas.events();
                    let roots = self
                        .span_bindings(dart)
                        .filter_map(|(binding, _)| {
                            binding
                                .interval()
                                .map(|interval| (binding.root(), interval))
                        })
                        .collect();
                    let predicates = events.predicates();
                    interior_field_requests::<false>(&self.sources, axes, roots, || {
                        let written = predicates.original(self.mesh_frame(), point)?;
                        predicates.direction_nomination(Direction::Original(&written))
                    })
                },
                None => Ok(RequestRowInput {
                    axes,
                    requests: Vec::new(),
                }),
            })
            .collect::<Result<Vec<_>>>()?;
        debug_assert_eq!(points.len(), requests.len());
        let mut states = RootEvaluationStates::default();
        let values =
            RootEvaluationContext::new(&self.sources, context.metric_access(), &mut states)
                .resolve_rows(&requests, &mut Unmetered)?;
        Ok(points
            .iter()
            .zip(values)
            .map(|(point, value)| {
                Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(value.z_value()),
                    MOrdinate(value.m_value()),
                )
            })
            .collect())
    }

    /// One representative spelling from the actual input occurrences of this event.
    pub(super) fn authored_node_point(&self, node: u32) -> Option<Point> {
        let events = self.atlas.events();
        events
            .event_at_id(node)
            .origins()
            .iter()
            .find_map(|&origin| match origin {
                EventOrigin::Point { source } => {
                    Some(self.sources.admitted_point_record(source).point)
                },
                EventOrigin::Endpoint { source, end } => {
                    let (_, path) = self
                        .sources
                        .original_edge_path(source)
                        .expect("original edge");
                    Some(path.edge_endpoint(source, end))
                },
                EventOrigin::Conditioning { .. } | EventOrigin::Crossing { .. } => None,
            })
    }

    /// Nominate a settled event in the canonical output frame. Generated
    /// coordinates require separate admission when publication owes incidence.
    pub(super) fn node_xy(&self, node: u32) -> Result<[f64; 2]> {
        let events = self.atlas.events();
        if let Some(xy) = events.routed_xy(node) {
            return xy;
        }
        let frame = self.sources.spherical_frame();
        let point = match self.authored_node_point(node) {
            Some(point) => point,
            None => frame.point_from_spherical_direction(
                events
                    .predicates()
                    .approximate_direction(events.direction(node))?,
            )?,
        };
        frame
            .canonical_computed_point(point)
            .map(|point| [point.x, point.y])
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    }

    /// Select before rounding any of the original event locations.
    pub(super) fn overlay<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        self.overlay_with_work(operation, axes, strict, context, &mut Unmetered)
    }

    /// Select and resolve original field requests on the caller's account.
    pub(super) fn overlay_with_work<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        work: &mut impl Work,
    ) -> Result<Shape> {
        self.overlay_using_admission(operation, axes, strict, context, None, work)
    }

    /// Select on the identity atlas already used to admit the ring host labels.
    pub(super) fn overlay_admitted_with_work<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        context: &SourceArcContext<'_, '_, M>,
        winding: &super::validity::AdmittedPolygonWinding,
        work: &mut impl Work,
    ) -> Result<Shape> {
        self.overlay_using_admission(operation, axes, false, context, Some(winding), work)
    }

    fn overlay_using_admission<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        winding: Option<&super::validity::AdmittedPolygonWinding>,
        work: &mut impl Work,
    ) -> Result<Shape> {
        let cells = self.support_cells();
        let events = self.atlas.events();
        let coordinate = |node| self.node_xy(node);
        let direction = |node| {
            events
                .predicates()
                .direction_nomination(events.direction(node))
        };
        let members = axes.has_z() || axes.has_m();
        let support = cells.original_composition_with_admission(members, winding, work)?;
        if !members {
            let selection = CellSelection::overlay_with_work(&support.rows, operation, work)?;
            let layout = graph::selected_layout_with_work(&cells, &selection, work)?;
            return cells.emit_layout_with_requests(
                layout,
                axes,
                |_| true,
                false,
                context,
                None,
                coordinate,
                direction,
                work,
            );
        }
        cells.emit_overlay(
            operation, axes, strict, context, &support, coordinate, direction, work,
        )
    }
}

#[test]
fn original_clock_inverse_and_metric_center_debit_without_changing_values() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = crate::geographic::GeographicFrame::crs84();
    let records = [Point::new_raw_xy(-60.0, 0.4), Point::new_raw_xy(60.0, 0.4)];
    let mut low = GridWork::new("normal arc setup", 4);
    let Err(error) = NormalArc::from_admitted_with_work(frame, &records, &mut low) else {
        panic!("underfunded setup must not produce an arc");
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let ray = [1.0, 0.001, 0.014].map(ExactDyadic::from_f64);
    let mut setup = GridWork::new("normal arc setup", 100_000);
    NormalArc::from_admitted_with_work(frame, &records, &mut setup)
        .unwrap()
        .unwrap();
    let mut low = GridWork::new("angular inverse", setup.spent() + 4);
    assert!(matches!(
        projected_field_parameter_with_work(frame, records, [0.0, 1.0], || Ok(&ray), &mut low)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut funded = GridWork::new("angular inverse", 100_000);
    let clock =
        projected_field_parameter_with_work(frame, records, [0.0, 1.0], || Ok(&ray), &mut funded)
            .unwrap();
    assert_eq!(
        clock,
        projected_field_parameter(frame, records, [0.0, 1.0], || Ok(&ray)).unwrap()
    );
    assert!((clock.round().unwrap() - 0.5).abs() < 0.001);
    let arc = NormalArc::from_admitted(frame, &records).unwrap().unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let mut low = GridWork::new("metric center", 4);
    assert!(matches!(
        metric
            .normal_arc_arclength_ratio_with_work(&arc, 0.25, false, &mut low)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut funded = GridWork::new("metric center", 100_000);
    let ratio = metric
        .normal_arc_arclength_ratio_with_work(&arc, 0.25, false, &mut funded)
        .unwrap();
    assert_eq!(
        ratio.to_bits(),
        metric
            .normal_arc_arclength_ratio(&arc, 0.25, false)
            .unwrap()
            .to_bits()
    );
}

#[test]
fn short_source_arc_clock_meters_both_directed_endpoint_bases() {
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = crate::geographic::GeographicFrame::crs84();
    let endpoints = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(1e-8, 0.0)];
    let ray = [1.0, 1e-10, 0.0].map(ExactDyadic::from_f64);
    for records in [endpoints, [endpoints[1], endpoints[0]]] {
        let mut setup = GridWork::new("short source arc setup", 100_000);
        NormalArc::from_admitted_with_work(frame, &records, &mut setup)
            .unwrap()
            .unwrap();
        let run = |work: &mut GridWork| {
            projected_field_parameter_with_work(frame, records, [0.0, 1.0], || Ok(&ray), work)
        };
        let mut funded = GridWork::new("short source arc clock", 100_000);
        let clock = run(&mut funded).unwrap();
        assert_eq!(
            clock,
            projected_field_parameter(frame, records, [0.0, 1.0], || Ok(&ray)).unwrap()
        );
        assert!((0.40..0.60).contains(&clock.round().unwrap()));
        assert!(funded.spent() > setup.spent());
        let mut low = GridWork::new("short source arc clock", funded.spent() - 1);
        assert!(matches!(
            run(&mut low).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn original_crossing_field_requests_obey_the_publication_account() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let a = crate::io::parse_wkt("LINESTRING M(-60 0.4 0,60 0.4 120)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(-0.6 -5,0.6 5)").unwrap();
    let sources =
        SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XYM).unwrap();
    let cells = OriginalCells::build(sources).unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let emit = |work: &mut GridWork| {
        cells.overlay_with_work(
            OverlayOp::Intersection,
            CoordinateAxes::XYM,
            false,
            &context,
            work,
        )
    };
    let support_cells = cells.support_cells();
    let mut prefix = GridWork::new("crossing layout", 100_000);
    let support = support_cells
        .original_composition_with_work(true, &mut prefix)
        .unwrap();
    let selection =
        CellSelection::overlay_with_work(&support.rows, OverlayOp::Intersection, &mut prefix)
            .unwrap();
    prefix
        .charge_product_into_error(selection.faces.len(), 1)
        .unwrap();
    let (layout, _) =
        graph::selected_layout_with_components_and_work(&support_cells, &selection, &mut prefix)
            .unwrap();
    assert_eq!(layout.points.len(), 1);
    let mut low = GridWork::new("crossing field publication", prefix.spent() + 10);
    assert!(matches!(
        emit(&mut low).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut funded = GridWork::new("crossing field publication", 100_000);
    let Shape::Point(point) = emit(&mut funded).unwrap() else {
        panic!("one original crossing")
    };
    assert!(
        point
            .m()
            .is_some_and(|m| (m - 60.095_750_479_733_84).abs() < 1e-7)
    );
}

#[test]
fn original_support_rows_refuse_or_compose_both_crossing_operands() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let domain = TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let a = crate::io::parse_wkt("LINESTRING(-10 0,10 0)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
    let sources = SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XY).unwrap();
    let original = OriginalCells::build(sources).unwrap();
    let cells = original.support_cells();
    let mut low = GridWork::new("crossing row support", 40);
    let Err(error) = cells.original_composition_with_work(false, &mut low) else {
        panic!("no partial support rows")
    };
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut funded = GridWork::new("crossing row support", 100_000);
    let support = cells
        .original_composition_with_work(false, &mut funded)
        .unwrap();
    let crossing = original
        .atlas
        .events()
        .events()
        .iter()
        .position(|e| {
            e.origins()
                .iter()
                .any(|o| matches!(o, EventOrigin::Crossing { .. }))
        })
        .unwrap();
    assert_eq!(
        support.rows.node(0, crossing),
        crate::geometry::Loc::Interior
    );
    assert_eq!(
        support.rows.node(1, crossing),
        crate::geometry::Loc::Interior
    );
}

#[test]
fn original_boolean_layout_refuses_before_selecting_a_partial_crossing() {
    use crate::geometry::TopologyDomain;
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    let domain = TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let a = crate::io::parse_wkt("LINESTRING(-10 0,10 0)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(0 -10,0 10)").unwrap();
    let sources = SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XY).unwrap();
    let cells = OriginalCells::build(sources).unwrap();
    let emit = |work: &mut GridWork| {
        cells.overlay_with_work(
            OverlayOp::Intersection,
            CoordinateAxes::XY,
            false,
            &context,
            work,
        )
    };
    let support_cells = cells.support_cells();
    let mut prefix = GridWork::new("crossing support", 100_000);
    support_cells
        .original_composition_with_work(false, &mut prefix)
        .unwrap();
    let mut low = GridWork::new("crossing layout", prefix.spent() + 15);
    assert!(matches!(
        emit(&mut low).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut funded = GridWork::new("crossing layout", 100_000);
    assert_eq!(
        emit(&mut funded).unwrap(),
        Shape::Point(Point::new_raw_xy(0.0, 0.0))
    );
}

#[test]
fn original_meridian_cut_lends_its_root_without_an_authored_record() {
    use super::decomposition::CutOrigin;
    use crate::geometry::sources::SourceCatalog;
    let frame = crate::geographic::GeographicFrame::crs84();
    let input = crate::io::parse_wkt("LINESTRING Z (37 0 10,37 80 90)").unwrap();
    let original = OriginalCells::build(
        SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(frame),
            std::iter::once(&input),
            input.axes(),
        )
        .unwrap(),
    )
    .unwrap();
    let mut cuts = original
        .atlas
        .patches()
        .flat_map(|(chart, _)| chart.world_nodes.iter().copied())
        .filter(|&node| matches!(original.atlas.node_origin(node), CutOrigin::Carrier { .. }))
        .collect::<Vec<_>>();
    cuts.sort_unstable();
    cuts.dedup();
    assert_eq!(
        cuts.len(),
        1,
        "the meridian crosses into the north cube chart"
    );
    let node = cuts[0];
    let requests = original
        .computational_field_requests::<false>(node, input.axes())
        .unwrap();
    let [request] = requests.requests.as_slice() else {
        panic!("the private cut retains exactly one original edge root");
    };
    assert_eq!(request.root().index(), 0);
    let latitude = (f64::to_radians(37.0).cos()).atan().to_degrees();
    assert!((request.parameter().round().unwrap() - latitude / 80.0).abs() < 1e-14);
}

#[test]
fn original_field_requests_keep_each_literal_slot_at_a_shared_event() {
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION Z (LINESTRING Z (37 0 10,397 0 20),POINT Z (37 0 30),LINESTRING Z (37 -20 40,37 20 50))",
    )
    .unwrap();
    let original = OriginalCells::build(
        SourceCatalog::collect(
            crate::geometry::TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            std::iter::once(&input),
            input.axes(),
        )
        .unwrap(),
    )
    .unwrap();
    let events = original.atlas.events();
    let [node, last] = events.original_edge_endpoints(0);
    assert_eq!(node, last, "the authored endpoint spellings are aliases");
    let row = original
        .support_cells()
        .site_requests::<false>(
            &[node],
            input.axes(),
            |_, _| true,
            |node| {
                events
                    .predicates()
                    .direction_nomination(events.direction(node))
            },
        )
        .unwrap()
        .pop()
        .unwrap();
    let requests = row
        .requests
        .iter()
        .map(|request| (request.root().index(), request.parameter().round().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[..2], [(0, 0.0), (0, 1.0)]);
    assert_eq!(requests[2].0, 1);
    assert!((requests[2].1 - 0.5).abs() < 1e-14);
    assert_eq!(requests[3], (2, 0.0));
}

impl CellTopology for SphericalCells {
    fn node_count(&self) -> usize {
        self.world.node_count()
    }

    fn span_count(&self) -> usize {
        self.world.span_atoms().len()
    }

    fn face_count(&self) -> usize {
        self.world.face_count()
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        let AtomGeometry::Span(nodes) = self.world.span_atom(&self.atoms, span).geometry else {
            unreachable!("world spans have two endpoints");
        };
        nodes
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).face
    }

    fn successor(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).next
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.world.incident_darts(node).iter().copied()
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.world
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face))
    }
}

impl<O: Occurrences> SupportCells<'_, O> {
    /// Select overlay components and retain their original field demands.
    pub(super) fn emit_overlay<M: ChartMetric>(
        &self,
        operation: OverlayOp,
        axes: CoordinateAxes,
        strict: bool,
        context: &SourceArcContext<'_, '_, M>,
        support: &OriginalSupport,
        coordinate: impl Fn(u32) -> Result<[f64; 2]>,
        direction: impl Fn(u32) -> Result<[crate::geometry::ExactDyadic; 3]>,
        work: &mut impl Work,
    ) -> Result<Shape> {
        let selection = CellSelection::overlay_with_work(&support.rows, operation, work)?;
        work.charge_product_into_error(selection.faces.len(), 1)?;
        let selected_faces = selection.faces.clone();
        let (layout, roots) =
            graph::selected_layout_with_components_and_work(self, &selection, work)?;
        let membership = support.polygons.membership(&support.rows, self.sources);
        let first_row_only = operation == OverlayOp::Difference;
        let mut polygons = vec![CoordinateAxes::XY; roots.len()];
        debug_assert_eq!(selected_faces.len(), roots.len());
        for (face, (&selected, &root)) in selected_faces.iter().zip(&roots).enumerate() {
            if selected {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "selected face roots index the polygon demand census for this layout"
                )]
                let demand = &mut polygons[root];
                *demand = demand
                    .union(membership.cell_axes(
                        PolygonCell::Face(u32::try_from(face).expect("admitted spherical face")),
                        first_row_only,
                    ))
                    .intersection(axes);
            }
        }
        let lines = layout
            .lines
            .iter()
            .map(|walk| {
                walk.darts()
                    .iter()
                    .fold(CoordinateAxes::XY, |mut demand, &dart| {
                        let span = (dart / 2) as usize;
                        demand = demand
                            .union(membership.cell_axes(PolygonCell::Span(span), first_row_only));
                        let atom = self.world.span_atom(self.atoms, span);
                        for fragment in self.atom_fragments(atom) {
                            if let SourceFragment::Edge { source, .. } = fragment
                                && let Some((_, path)) = self.sources.original_edge_path(source)
                                && let SourcePathKind::Line { row, .. } = path.kind
                                && (!first_row_only || row == 0)
                            {
                                demand = demand.union(path.coordinates.axes());
                            }
                        }
                        demand
                    })
                    .intersection(axes)
            })
            .collect();
        let points = layout
            .points
            .iter()
            .map(|&node| {
                membership
                    .node_axes(node as usize, first_row_only)
                    .intersection(axes)
            })
            .collect();
        let requests = OverlayRequests {
            polygons,
            lines,
            points,
            first_row_only,
            strict,
            operation: operation.name(),
        };
        self.emit_layout_with_requests(
            layout,
            axes,
            |_| true,
            false,
            context,
            Some(requests),
            coordinate,
            direction,
            work,
        )
    }
}

impl SphericalCells {
    /// Group all labelled areal recipients in one traversal of this arrangement.
    ///
    /// Labels are admitted recipient indices, independent of source-row scope.
    /// Interfaces between different recipients survive on both directed sides.
    /// Residual curves and points may be added by a closed-intersection owner.
    pub(super) fn partition_layouts(
        &self,
        owners: &[Option<usize>],
        row_count: usize,
    ) -> Vec<SelectedLayout> {
        graph::partition_layouts(self, owners, row_count)
    }

    /// Publish selected support with aggregate or recipient-row source scope.
    #[cfg(test)]
    pub(super) fn emit<M: ChartMetric>(
        &self,
        selection: &CellSelection,
        axes: CoordinateAxes,
        scope: Option<usize>,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        self.emit_layout(
            selected_layout(self, selection),
            axes,
            scope,
            scope.is_some(),
            context,
        )
    }

    /// Serialize an already grouped layout with recipient-owned attributes.
    pub(super) fn emit_layout<M: ChartMetric>(
        &self,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        scope: Option<usize>,
        uniform: bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        self.emit_layout_filtered(
            layout,
            axes,
            |row| scope.is_none_or(|scope| row == scope),
            uniform,
            context,
        )
    }

    /// Publish a layout with an explicit original-row donor set.
    ///
    /// Geometry still comes from this drawing. The filter changes only field
    /// eligibility, allowing shared interfaces to aggregate their candidate
    /// records while excluding clip and predicate-probe operands.
    pub(super) fn emit_layout_filtered<M: ChartMetric>(
        &self,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        source_rows: impl Fn(usize) -> bool,
        uniform: bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Shape> {
        self.support_cells().emit_layout_with_requests(
            layout,
            axes,
            source_rows,
            uniform,
            context,
            None,
            |node| Ok(self.admitted_site(node).coordinates),
            |node| {
                Ok(self
                    .admitted_site(node)
                    .ray
                    .map(crate::geometry::ExactDyadic::from_f64))
            },
            &mut Unmetered,
        )
    }

    pub(super) fn resolve_sites<M: ChartMetric>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        source_rows: impl Fn(u32, usize) -> bool,
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        self.support_cells().resolve_sites_inner(
            nodes,
            axes,
            source_rows,
            context,
            None,
            |node| Ok(self.admitted_site(node).coordinates),
            |node| {
                Ok(self
                    .admitted_site(node)
                    .ray
                    .map(crate::geometry::ExactDyadic::from_f64))
            },
            &mut Unmetered,
        )
    }

    pub(super) fn site_requests(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        source_rows: impl Fn(u32, usize) -> bool,
    ) -> Result<Vec<RequestRowInput>> {
        self.support_cells()
            .site_requests::<false>(nodes, axes, source_rows, |node| {
                Ok(self
                    .admitted_site(node)
                    .ray
                    .map(crate::geometry::ExactDyadic::from_f64))
            })
    }
}

impl<O: Occurrences> SupportCells<'_, O> {
    fn emit_layout_with_requests<M: ChartMetric>(
        &self,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        source_rows: impl Fn(usize) -> bool,
        uniform: bool,
        context: &SourceArcContext<'_, '_, M>,
        mut overlay: Option<OverlayRequests>,
        coordinate: impl Fn(u32) -> Result<[f64; 2]>,
        direction: impl Fn(u32) -> Result<[crate::geometry::ExactDyadic; 3]>,
        work: &mut impl Work,
    ) -> Result<Shape> {
        let SelectedLayout {
            areal,
            lines,
            points,
        } = layout;
        let walks = match &areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty | ArealLayout::Full => &[],
        };
        work.charge_product_into_error(points.len(), 1)?;
        for walk in walks.iter().map(|(_, walk)| walk).chain(lines.iter()) {
            work.charge_product_into_error(walk.darts().len().saturating_add(1), 1)?;
        }
        let mut live = walks
            .iter()
            .flat_map(|(_, walk)| walk.nodes(self))
            .chain(lines.iter().flat_map(|walk| walk.nodes(self)))
            .chain(points.iter().copied())
            .collect::<Vec<_>>();
        live.sort_unstable();
        live.dedup();
        let mut coordinates = self.resolve_sites_inner(
            &live,
            axes,
            |_, row| source_rows(row),
            context,
            overlay
                .as_mut()
                .map(|requests| (points.as_slice(), requests)),
            coordinate,
            direction,
            work,
        )?;
        if uniform {
            let common = shared_axes(coordinates.iter().copied(), axes);
            for point in &mut coordinates {
                *point = retain_axes(*point, common);
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the coordinates were resolved in the same order as the admitted live nodes"
        )]
        let point = |node| coordinates[live.binary_search(&node).expect("live output site")];
        // The caller has resolved the axes for the entire output component.
        let sequence = |walk: &CellWalk, axes: CoordinateAxes| -> Result<CoordSeq> {
            CoordSeq::try_from_points(
                &walk
                    .nodes(self)
                    .map(|node| retain_axes(point(node), axes))
                    .collect::<Vec<_>>(),
            )
        };
        let mut parts = Vec::new();
        let mut walks = match areal {
            ArealLayout::Full => {
                parts.push(Shape::Polygon(Polygon::full()));
                Vec::new()
            },
            ArealLayout::Empty => Vec::new(),
            ArealLayout::Boundaries(walks) => walks,
        };
        walks.sort_unstable_by_key(|(component, _)| *component);
        for group in walks.chunk_by(|left, right| left.0 == right.0) {
            let polygon_axes = shared_axes(
                group
                    .iter()
                    .flat_map(|(_, walk)| walk.nodes(self))
                    .map(point),
                axes,
            );
            if let Some(requests) = &overlay {
                let root = group.first().expect("nonempty component group").0;
                requests.check(&requests.polygons, root, polygon_axes)?;
            }
            let mut rings = group
                .iter()
                .map(|(_, nodes)| {
                    Ok(SurfaceRing::new(
                        Ring::try_from_closed(sequence(nodes, polygon_axes)?)?,
                        SurfaceSide::Left,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            let shell = rings.remove(0);
            parts.push(Shape::Polygon(Polygon::surface(shell, rings)));
        }
        for (index, nodes) in lines.into_iter().enumerate() {
            let component_axes = shared_axes(nodes.nodes(self).map(point), axes);
            if let Some(requests) = &overlay {
                requests.check(&requests.lines, index, component_axes)?;
            }
            parts.push(Shape::LineString(LineSeq::try_new(sequence(
                &nodes,
                component_axes,
            )?)?));
        }
        for (index, node) in points.into_iter().enumerate() {
            let value = point(node);
            if let Some(requests) = &overlay {
                requests.check(&requests.points, index, value.axes())?;
            }
            parts.push(Shape::Point(value));
        }
        Shape::assemble_atomic_parts(parts, crate::geometry::GeometryKind::Polygon, axes)
    }

    /// Overlay supplies its sorted live nodes and point demands in layout order.
    fn resolve_sites_inner<M: ChartMetric>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        source_rows: impl Fn(u32, usize) -> bool,
        context: &SourceArcContext<'_, '_, M>,
        overlay: Option<(&[u32], &mut OverlayRequests)>,
        coordinate: impl Fn(u32) -> Result<[f64; 2]>,
        direction: impl Fn(u32) -> Result<[crate::geometry::ExactDyadic; 3]>,
        work: &mut impl Work,
    ) -> Result<Vec<Point>> {
        work.charge_product_into_error(nodes.len(), 1)?;
        if !axes.has_z() && !axes.has_m() {
            return nodes
                .iter()
                .map(|&node| {
                    let [x, y] = coordinate(node)?;
                    Ok(Point::new_raw_xy(x, y))
                })
                .collect();
        }
        let requests =
            self.site_requests_with_work::<false>(nodes, axes, source_rows, direction, work)?;
        if let Some((points, overlay)) = overlay {
            use crate::geometry::ordinates::RootCatalog as _;
            debug_assert_eq!(points.len(), overlay.points.len());
            for (&node, demand) in points.iter().zip(&mut overlay.points) {
                let index = nodes.binary_search(&node).expect("selected point is live");
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the request rows follow the live node census used for this binary search"
                )]
                let row = &requests[index];
                for request in &row.requests {
                    work.charge_into_error(1)?;
                    let record = self.sources.source_record(request.root());
                    if let Some(fields) = self
                        .sources
                        .original_non_areal_axes(record, overlay.first_row_only)
                    {
                        *demand = demand.union(fields.intersection(axes));
                    }
                }
            }
        }
        let mut states = RootEvaluationStates::default();
        let values = RootEvaluationContext::new(self.sources, context.metric_access(), &mut states)
            .resolve_rows(&requests, work)?;
        nodes
            .iter()
            .zip(values)
            .map(|(&node, value)| {
                let [x, y] = coordinate(node)?;
                Ok(Point::new_raw_axes(
                    x,
                    y,
                    ZOrdinate(value.z_value()),
                    MOrdinate(value.m_value()),
                ))
            })
            .collect()
    }

    /// Build original-root requests for admitted source nodes without evaluating ordinates.
    /// Resolve authored visits for retained Source even when no fields are
    /// requested. XY-only geometry emission does not need these visits.
    pub(super) fn site_requests<const RETAIN_OCCURRENCES: bool>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        source_rows: impl Fn(u32, usize) -> bool,
        direction: impl Fn(u32) -> Result<[crate::geometry::ExactDyadic; 3]>,
    ) -> Result<Vec<RequestRowInput>> {
        self.site_requests_with_work::<RETAIN_OCCURRENCES>(
            nodes,
            axes,
            source_rows,
            direction,
            &mut Unmetered,
        )
    }

    fn site_requests_with_work<const RETAIN_OCCURRENCES: bool>(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
        source_rows: impl Fn(u32, usize) -> bool,
        direction: impl Fn(u32) -> Result<[crate::geometry::ExactDyadic; 3]>,
        work: &mut impl Work,
    ) -> Result<Vec<RequestRowInput>> {
        work.charge_product_into_error(nodes.len(), 1)?;
        if !RETAIN_OCCURRENCES && !axes.has_z() && !axes.has_m() {
            return Ok(nodes
                .iter()
                .map(|_| RequestRowInput {
                    axes,
                    requests: Vec::new(),
                })
                .collect());
        }
        let mut requests = nodes
            .iter()
            .map(|_| RequestRowInput {
                axes,
                requests: Vec::new(),
            })
            .collect::<Vec<_>>();
        let mut contributors = Vec::new();
        let source_index = |fragment: u32| match self.occurrences.input(fragment).0 {
            SourceFragment::Point { source } => self.sources.edge_count().wrapping_add(source),
            SourceFragment::Edge { source, .. } => source,
        };
        for (&node, request_row) in nodes.iter().zip(&mut requests) {
            self.node_inputs_with_work(node, &mut contributors, work)?;
            let levels = contributors.len().bit_width();
            work.charge_product_into_error(contributors.len(), levels as usize + 1)?;
            let ray = std::cell::OnceCell::new();
            contributors.sort_unstable_by_key(|&fragment| (source_index(fragment), fragment));
            contributors.dedup();
            for fragments in
                contributors.chunk_by(|&left, &right| source_index(left) == source_index(right))
            {
                let first = *fragments
                    .first()
                    .expect("a chunk of source fragments is nonempty");
                let fragment = self.occurrences.input(first).0;
                let (source, parameters, projected) = match fragment {
                    SourceFragment::Point { source } => {
                        let record = self.sources.admitted_point_record(source);
                        if !source_rows(node, record.row)
                            || !self.occurrences.literal_endpoints(node, fragment)[0]
                        {
                            continue;
                        }
                        (
                            self.sources.edge_count().wrapping_add(source),
                            [Some(ExactRational::zero()), None],
                            false,
                        )
                    },
                    SourceFragment::Edge { source, .. } => {
                        let (_, path) = self
                            .sources
                            .original_edge_path(source)
                            .expect("original edge");
                        let row = match path.kind {
                            SourcePathKind::Line { row, .. } => row,
                            SourcePathKind::Ring { polygon, .. } => {
                                self.sources.polygon_row(polygon)
                            },
                        };
                        if !source_rows(node, row) {
                            continue;
                        }
                        let [start, end] = if fragments.iter().any(|&fragment| {
                            self.occurrences.collapsed_field_endpoints(node, fragment)
                        }) {
                            [true; 2]
                        } else {
                            self.occurrences.literal_endpoints(node, fragment)
                        };
                        let mut parameters = [
                            start.then(ExactRational::zero),
                            end.then(ExactRational::one),
                        ];
                        let mut interior = None;
                        for &fragment in fragments {
                            work.charge_into_error(1)?;
                            if let Some(parameter) =
                                self.occurrences.retained_field_parameter(node, fragment)
                            {
                                if parameter.is_zero() {
                                    parameters[0] = Some(ExactRational::zero());
                                } else if parameter.is_one() {
                                    parameters[1] = Some(ExactRational::one());
                                } else if interior.is_none() {
                                    interior = Some(parameter);
                                }
                            }
                        }
                        let estimated = if parameters.iter().all(Option::is_none)
                            && let Some(parameter) = interior
                        {
                            parameters[0] = Some(parameter.try_clone_with_work(work)?);
                            true
                        } else {
                            false
                        };
                        let mut projected = parameters.iter().all(Option::is_none);
                        if projected {
                            let mut lower = 1.0_f64;
                            let mut upper = 0.0_f64;
                            let mut retained = None;
                            for &fragment in fragments {
                                let (SourceFragment::Edge { section, .. }, ends) =
                                    self.occurrences.input(fragment)
                                else {
                                    unreachable!("one original edge owns this fragment group")
                                };
                                let [start, end] = section.interval();
                                // The three possible intervals form a connected
                                // union, so its extrema retain exactly that union.
                                lower = lower.min(start);
                                upper = upper.max(end);
                                for (image, parameter) in ends.into_iter().zip([start, end]) {
                                    if image == node && parameter > 0.0 && parameter < 1.0 {
                                        retained = Some(parameter);
                                    }
                                }
                            }
                            if let Some(parameter) = retained {
                                // Conditioning retains this original angular
                                // parameter even when construction moves its
                                // endpoint image. It adds no original record.
                                parameters[0] = Some(ExactRational::from_f64(parameter));
                                projected = false;
                            } else {
                                parameters[0] = Some(projected_field_parameter_with_work(
                                    self.sources.spherical_frame(),
                                    path.edge_points(source),
                                    [lower, upper],
                                    || ray.get_or_try_init(|| direction(node)),
                                    work,
                                )?);
                            }
                        }
                        {
                            projected |= estimated;
                        }
                        (source, parameters, projected)
                    },
                };
                let root = RootId::from_index(u32::try_from(source).expect("native source width"));
                for parameter in parameters.into_iter().flatten() {
                    let request = if projected {
                        RootRequest::projected_with_work(
                            root,
                            parameter,
                            SourceParameterUncertainty::Unqualified,
                            work,
                        )?
                    } else {
                        RootRequest::new_with_work(root, parameter, work)?
                    };
                    request_row.requests.push(request);
                }
            }
        }
        Ok(requests)
    }
}
