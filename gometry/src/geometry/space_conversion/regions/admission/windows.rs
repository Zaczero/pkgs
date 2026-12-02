//! Requested source-cover normalization and complete enlarged-bank qualification.
//!
//! Each original rectangle remains admitted independently. Redundant covers may
//! disappear; a larger rectangle needs its own regularity before construction.

use super::{Bounds, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::graph::{CellSelection, SourceCell};

/// Determine whether a native Cartesian window contains selected closed support.
///
/// Restrict the same source and its actual selection, including face interiors;
/// a field-only window or an unoccupied hole does not acquire area from its
/// original polygon's bounding box. This inspection publishes no target points
/// and retains no current-view IDs after returning.
pub(super) fn contains_selected_support<C: super::RegionSource>(
    source: &C,
    selection: &CellSelection,
    window: Bounds,
) -> Result<bool> {
    let restricted =
        super::super::window::WindowSource::build_windows(source, &[window], selection)?;
    let selected = restricted.selection();
    Ok(selected.faces.iter().any(|selected| *selected)
        || selected.spans.iter().any(|selected| *selected)
        || selected.nodes.iter().any(|selected| *selected))
}

/// Check actual field spans and point ties in an existing source restriction.
///
/// Field interest belongs to the same unchanged source namespace as `source`;
/// restricted IDs are projected through the restriction's actual ancestry.
/// A source-free guard never acquires original field authority.
pub(super) fn contains_restricted_fields<C: super::RegionSource, R: super::RegionSource>(
    source: &C,
    restricted: &super::super::window::WindowSource<R>,
    fields: &super::super::field_interest::PolygonFieldInterest,
) -> bool {
    use crate::geometry::graph::CellTopology as _;

    let field_cells = FieldCells::new(source, fields);
    for span in 0..restricted.span_count() {
        if field_cells.contains(restricted.source_span_cell(span).map(SourceCell::Span)) {
            return true;
        }
    }
    for node in 0..restricted.node_count() {
        if field_cells.contains(restricted.source_node_cell(node as u32)) {
            return true;
        }
    }
    false
}

/// Native source cells carrying independently demanded fields.
///
/// A native point can carry an explicit field point or an endpoint of a field
/// span. A restricted span interior retains its original span's demand; guards
/// have no source cell and cannot create field eligibility.
pub(super) struct FieldCells {
    members: std::collections::BTreeSet<(FieldCell, usize)>,
}

/// A native cell in the field-member index.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FieldCell {
    Node(u32),
    Span(usize),
}

impl FieldCells {
    /// Index the active original field carriers and their native endpoints once.
    pub(super) fn new<C: super::RegionSource>(
        source: &C,
        fields: &super::super::field_interest::PolygonFieldInterest,
    ) -> Self {
        let mut members = std::collections::BTreeSet::new();
        for field in &fields.points {
            members.insert((FieldCell::Node(field.node), field.polygon));
        }
        for field in &fields.spans {
            members.insert((FieldCell::Span(field.span), field.polygon));
            for node in source.span_nodes(field.span) {
                members.insert((FieldCell::Node(node), field.polygon));
            }
        }
        Self { members }
    }

    /// Test source ancestry; source-free guards do not carry field authority.
    pub(super) fn contains(&self, cell: Option<SourceCell>) -> bool {
        self.members(cell).next().is_some()
    }

    /// Original polygon members whose field work uses this native source cell.
    pub(super) fn members(&self, cell: Option<SourceCell>) -> impl Iterator<Item = usize> + '_ {
        cell.map(|cell| match cell {
            SourceCell::Node(node) => FieldCell::Node(node),
            SourceCell::Span(span) => FieldCell::Span(span),
        })
        .into_iter()
        .flat_map(move |cell| {
            self.members
                .range((cell, usize::MIN)..=(cell, usize::MAX))
                .map(|&(_, polygon)| polygon)
        })
    }
}

/// Coalesce longitude-overlapping covers when their complete hull is regular.
///
/// Containment does not enlarge demand. If a genuine enlargement cannot be
/// qualified, the caller retains the exact union for its source-owned builder.
pub(super) fn coalesce_regular(
    windows: &[Bounds],
    coordinates: &SpaceCoordinateRequest<'_>,
    reversed: bool,
) -> Result<Option<Vec<Bounds>>> {
    let mut windows = windows.to_vec();
    windows.sort_unstable_by(|a, b| {
        a.minx()
            .total_cmp(&b.minx())
            .then_with(|| b.maxx().total_cmp(&a.maxx()))
            .then_with(|| a.miny().total_cmp(&b.miny()))
            .then_with(|| b.maxy().total_cmp(&a.maxy()))
    });
    let mut result: Vec<Bounds> = Vec::with_capacity(windows.len());
    for window in windows {
        let Some(previous) = result.last_mut() else {
            result.push(window);
            continue;
        };
        if previous.maxx() < window.minx() {
            result.push(window);
            continue;
        }
        let hull = Bounds::new_raw(
            previous.minx().min(window.minx()),
            previous.miny().min(window.miny()),
            previous.maxx().max(window.maxx()),
            previous.maxy().max(window.maxy()),
        );
        if hull != *previous && hull != window {
            let Some(proof) = coordinates.coordinate_box_regularity(hull)? else {
                return Ok(None);
            };
            if proof.reversed()? != reversed {
                return Ok(None);
            }
        }
        *previous = hull;
    }
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::graph::{ArealLayout, CellTopology as _};
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::regions::source_preparation::{
        NativePreparation, PreparedSourceImage, prepare_source,
    };
    use crate::geometry::space_conversion::regions::{
        FieldDemand, RegionSource as _, SelectedRegionSource,
    };
    use crate::geometry::space_conversion::{RequestedImage, SpaceShapeTransform};
    use crate::geometry::{ExpansionBudget, OriginalSource, SourceArcContext, TopologyDomain};

    #[test]
    fn shared_field_carrier_keeps_each_member_at_spans_and_endpoints() {
        use super::super::super::field_interest::{
            PolygonFieldInterest, PolygonFieldPoint, PolygonFieldSpan,
        };
        use crate::geometry::graph::SourceCell;

        let shape = crate::io::parse_wkt(
            "MULTIPOLYGON Z(((0 0 1,1 0 1,1 1 1,0 1 1,0 0 1)),\
             ((1 0 2,2 0 2,2 1 2,1 1 2,1 0 2)))",
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "field member index"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let span = (0..source.span_count())
            .find(|&span| {
                source.span_nodes(span).into_iter().all(|node| {
                    crate::geometry::same_topological_coordinate(source.node(node).x, 1.0)
                })
            })
            .expect("the polygon members share an actual native carrier");
        let node = source.span_endpoint(span, false);
        let fields = PolygonFieldInterest {
            spans: vec![PolygonFieldSpan { polygon: 0, span }, PolygonFieldSpan {
                polygon: 1,
                span,
            }],
            points: vec![PolygonFieldPoint { polygon: 0, node }],
        };
        let index = FieldCells::new(source.as_ref(), &fields);
        assert_eq!(
            index
                .members(Some(SourceCell::Span(span)))
                .collect::<Vec<_>>(),
            [0, 1]
        );
        assert_eq!(
            index
                .members(Some(SourceCell::Node(node)))
                .collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(!index.contains(None));
    }

    #[test]
    fn field_window_demand_uses_selected_interiors_not_polygon_bounds() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),\
             POINT(5 5))",
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "source demand"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let selection = source.conversion_selection();
        assert!(
            !contains_selected_support(
                source.as_ref(),
                &selection,
                Bounds::new_raw(3.0, 3.0, 4.0, 4.0),
            )
            .unwrap(),
            "an actual hole is not occupied merely because it lies in the shell's bounds"
        );
        assert!(
            contains_selected_support(
                source.as_ref(),
                &selection,
                Bounds::new_raw(0.5, 0.5, 1.0, 1.0),
            )
            .unwrap(),
            "a boundary-free window inside the selected face remains geometry demand"
        );
        assert!(
            contains_selected_support(
                source.as_ref(),
                &selection,
                Bounds::new_raw(4.5, 4.5, 5.5, 5.5),
            )
            .unwrap(),
            "an independent selected point in the hole remains geometry demand"
        );
    }

    #[test]
    fn bounded_cover_directories_preserve_one_source_and_its_actual_uses() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        for (text, requested, demand, line_parts) in [
            (
                "POLYGON Z((-3 -3 11,0.5 -3 11,0.5 3 11,-3 3 11,-3 -3 11),\
                 (10 10 23,11 10 23,11 11 23,10 11 23,10 10 23))",
                vec![
                    Bounds::new_raw(-4.0, -4.0, 4.0, 4.0),
                    Bounds::new_raw(-1.0, -1.0, 1.0, 1.0),
                    Bounds::new_raw(9.0, 9.0, 12.0, 12.0),
                ],
                FieldDemand::GridEligibility,
                0,
            ),
            (
                "LINESTRING(-3 0,3 0)",
                vec![
                    Bounds::new_raw(1.0, -1.0, 4.0, 1.0),
                    Bounds::new_raw(-4.0, -1.0, -1.0, 1.0),
                ],
                FieldDemand::NodeAttributes,
                2,
            ),
            (
                "POLYGON((-3 -3,0.5 -3,0.5 3,-3 3,-3 -3))",
                vec![
                    Bounds::new_raw(-4.0, -4.0, 1.0, 1.0),
                    Bounds::new_raw(-1.0, -1.0, 4.0, 4.0),
                ],
                FieldDemand::NodeAttributes,
                0,
            ),
        ] {
            let shape = crate::io::parse_wkt(text).unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                std::slice::from_ref(&shape),
                &mut ExpansionBudget::new("to_space", "bounded original"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let requested = RequestedImage::Bounded(requested.into_boxed_slice());
            transform.coordinates.with_request(|held| {
                let selected = super::super::select_planar_source(
                    std::sync::Arc::clone(source), shape.axes(), held, demand,
                )?;
                let SelectedRegionSource::Planar(mut seed) = selected else { unreachable!() };
                seed.requested_image = &requested;
                let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                    TopologyDomain::Cartesian, None,
                );
                let mut accounts = ExpansionBudget::new("to_space", "bounded generated output");
                accounts.add(7)?;
                let PreparedSourceImage { proposal: plan, preparation: _setup } = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed, &context, transform.precision()?, &mut accounts,
                )?;
                assert!(std::ptr::eq(plan.assignment.complex.source_catalog(), original.catalog()));
                assert!(accounts.used() >= 7, "source replacement retains cumulative work");
                assert_eq!(plan.assignment.layout.lines.len(), line_parts);
                if line_parts == 0 {
                    assert!(matches!(&plan.assignment.layout.areal, ArealLayout::Boundaries(walks) if !walks.is_empty()));
                }
                if matches!(demand, FieldDemand::GridEligibility) {
                    assert!(!plan.assignment.recipients.fields.is_empty(),
                        "fresh preparation retains the independent external-hole field demand");
                }
                let mut original_uses = 0;
                for span in 0..plan.assignment.complex.span_count() {
                    let mut uses = 0;
                    plan.assignment.complex.visit_original_carriers((span as u32).wrapping_mul(2), |_| {
                        uses += 1;
                        Ok(())
                    })?;
                    assert!(uses <= 1, "overlapping covers do not duplicate one original use");
                    original_uses += uses;
                }
                assert!(original_uses > 0, "the prepared drawing retains actual original carriers");
                Ok(())
            }).unwrap();
        }
    }

    #[test]
    fn bounded_request_restricts_even_when_geometry_is_already_known() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let shape = crate::io::parse_wkt("MULTIPOINT((-2 0),(0 0),(2 0))").unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::new("to_space", "bounded original"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let requested =
            RequestedImage::Bounded(vec![Bounds::new_raw(-0.5, -0.5, 0.5, 0.5)].into_boxed_slice());
        transform
            .coordinates
            .with_request(|held| {
                let selected = super::super::select_planar_source(
                    std::sync::Arc::clone(source),
                    shape.axes(),
                    held,
                    FieldDemand::NodeAttributes,
                )?;
                let SelectedRegionSource::Planar(mut seed) = selected else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                seed.admission =
                    super::super::RequestedAdmission::Known(super::super::TargetAdmission::Plane {
                        reverse_native: false,
                    });
                let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                    TopologyDomain::Cartesian,
                    None,
                );
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut ExpansionBudget::new("to_space", "bounded generated output"),
                )?
                .proposal;
                assert!(matches!(
                    &plan.assignment.complex,
                    super::super::SourceView::Banked(_)
                ));
                assert_eq!(plan.assignment.layout.points.len(), 1);
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
    fn bounded_gnomonic_restricts_an_undefined_original_before_native_staging() {
        let source_space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        // The first original is behind the Gnomonic horizon. The other
        // original is inside the requested image and must survive source
        // replacement before any complete target XY is staged.
        let shape = crate::io::parse_wkt("MULTIPOINT((120 0),(0 0))").unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::new("to_space", "bounded original"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let requested = RequestedImage::Bounded(
            vec![Bounds::new_raw(
                -100_000.0, -100_000.0, 100_000.0, 100_000.0,
            )]
            .into_boxed_slice(),
        );
        transform
            .coordinates
            .with_request(|held| {
                let observation =
                    held.observe_source_execution(crate::geometry::Point::new_raw_xy(120.0, 0.0))?;
                observation.outcome().unwrap_err();
                assert!(
                    !observation
                        .phases(crate::crs::NativePhaseKind::PreparedInput)
                        .is_empty(),
                    "a failed final execution retains an actual successful native phase",
                );
                let selected = super::super::select_planar_source(
                    std::sync::Arc::clone(source),
                    shape.axes(),
                    held,
                    FieldDemand::NodeAttributes,
                )?;
                let SelectedRegionSource::Planar(mut seed) = selected else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                    TopologyDomain::Cartesian,
                    None,
                );
                let mut accounts = ExpansionBudget::new("to_space", "bounded generated output");
                accounts.add(7)?;
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut accounts,
                )?
                .proposal;
                assert!(matches!(
                    &plan.assignment.complex,
                    super::super::SourceView::Banked(_)
                ));
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                assert!(accounts.used() >= 7);
                assert_eq!(plan.assignment.layout.points.len(), 1);
                assert!(
                    plan.assignment
                        .image
                        .points()
                        .iter()
                        .all(|point| { point.x.is_finite() && point.y.is_finite() })
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
    fn bounded_inverse_mercator_gnomonic_keeps_the_successful_prefix_source_owned() {
        let source_space = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let shape = crate::io::parse_wkt("MULTIPOINT((3.141592653589793 0),(0 0))").unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            std::slice::from_ref(&shape),
            &mut ExpansionBudget::new("to_space", "multistage original"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let requested =
            RequestedImage::Bounded(vec![Bounds::new_raw(-0.5, -0.5, 0.5, 0.5)].into_boxed_slice());
        transform
            .coordinates
            .with_request(|held| {
                let observation = held.observe_source_execution(
                    crate::geometry::Point::new_raw_xy(std::f64::consts::PI, 0.0),
                )?;
                observation.outcome().unwrap_err();
                assert!(
                    observation
                        .phases(crate::crs::NativePhaseKind::KernelOutput)
                        .iter()
                        .any(|phase| phase.mapping.method() == Some("merc")
                            && phase.mapping.direction() < 0),
                    "the same failed execution actually completed inverse Mercator"
                );
                let selected = super::super::select_planar_source(
                    std::sync::Arc::clone(source),
                    shape.axes(),
                    held,
                    FieldDemand::NodeAttributes,
                )?;
                let SelectedRegionSource::Planar(mut seed) = selected else {
                    unreachable!()
                };
                seed.requested_image = &requested;
                let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                    TopologyDomain::Cartesian,
                    None,
                );
                let mut accounts = ExpansionBudget::new("to_space", "multistage generated output");
                accounts.add(7)?;
                let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                    seed,
                    &context,
                    transform.precision()?,
                    &mut accounts,
                )?
                .proposal;
                assert!(matches!(
                    &plan.assignment.complex,
                    super::super::SourceView::Banked(_)
                ));
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.catalog()
                ));
                assert!(accounts.used() >= 7);
                assert_eq!(plan.assignment.layout.points.len(), 1);
                assert!(
                    plan.assignment
                        .image
                        .points()
                        .iter()
                        .all(|point| point.x.is_finite() && point.y.is_finite())
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native PROJ")]
    fn individually_regular_covers_do_not_qualify_their_enlarged_hull() {
        let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +ellps=WGS84 +lat_0=45 +lon_0=0 +type=crs".into(),
        ));
        let transform =
            SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
                .unwrap();
        transform
            .coordinates
            .with_request(|held| {
                let covers = [
                    Bounds::new_raw(-1.0, -1.0, 1.0, 1.0),
                    Bounds::new_raw(0.0, 69.0, 120.0, 71.0),
                ];
                for cover in covers {
                    assert!(held.coordinate_box_regularity(cover)?.is_some());
                }
                let error = held
                    .map_sample_xy(crate::geometry::Point::new_raw_xy(120.0, 0.0))
                    .unwrap_err();
                assert!(
                    matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                        )
                    ),
                    "the enlarged hull actually contains an excluded source position"
                );
                assert!(
                    coalesce_regular(&covers, held, false)?.is_none(),
                    "enlargement retains its independent complete-region obligation"
                );
                Ok(())
            })
            .unwrap();
    }
}
