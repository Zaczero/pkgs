//! Residual source admission for a fixed forward grid with an affine outer map.
//!
//! The same held operation supplies complete effective strata and actual input
//! thresholds. Known source restrictions retain original ties and qualify every
//! shifted guard corridor before local C0 interfaces enter the common sewing
//! owner. No target drawing is used as a source-domain certificate.

use super::super::sampling::SourceSiteSampler as _;
use super::super::source_view::{BankAssembly, BankPiece, DerivedBankView, SourceReplacement};
use super::interior::observe_selected_interior_in_stratum;
use super::{
    ConversionPrecision, Error, RegionMapping, RegionSource, RequestedImage, Result,
    SourceAdmission, SourceObligations, SourceView, SpaceCoordinateRequest, TargetAdmission,
    corridors,
};
use crate::geometry::graph::{ArealLayout, CellSelection, selected_layout};
use crate::geometry::{Bounds, TopologyDomain};

mod groups;
mod interfaces;

#[cfg(test)]
use super::interior::{observe_selected_interior_in_bounds, signed_input_cell};

impl SourceObligations {
    /// Consume the actual fixed-grid source partition, or retain unresolved work.
    ///
    /// This first driver handles the original Cartesian carrier model, including
    /// independent active field linework on those same native cells. Other source
    /// models/families remain with the residual controller, not public rejection.
    pub(super) fn try_grid<'map, 'request, C, G>(
        &self,
        source: &SourceView<C>,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        requested_image: &RequestedImage,
        fields: Option<&super::super::field_interest::PolygonFieldInterest>,
        geometry: G,
        precision: &ConversionPrecision,
        observed_seed: Option<(
            super::DemandRole,
            u32,
            crate::geometry::Point,
            super::observed::SourceProbeView<'_, 'map, 'request>,
        )>,
    ) -> Result<Option<SourceAdmission>>
    where
        C: RegionSource,
        G: RegionMapping<Error = Error>,
    {
        let SourceView::Native(native) = source else {
            return Ok(None);
        };
        if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian)
            || !matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
            || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        {
            return Ok(None);
        }
        // Known geometry still owes independently activated field admission.
        // Its source owner retains the current masks even when a restriction
        // has no original-row shortcut. A layout is not a face-selection oracle.
        let owned_selection;
        let selection = match self {
            Self::Inspect { selection, .. } => selection,
            Self::Fields { .. } => {
                owned_selection = native.geometry_selection()?;
                &owned_selection
            },
        };
        let Some(boxes) = self.coordinate_boxes(source, coordinates, fields)? else {
            return Ok(None);
        };
        let Some(bounds) = boxes.into_iter().reduce(hull) else {
            return Ok(None);
        };
        let layout = selected_layout(native, selection);
        let seed = if let Some((_, _, seed, _)) = observed_seed {
            seed
        } else if !layout.points.is_empty()
            || !layout.lines.is_empty()
            || matches!(&layout.areal, ArealLayout::Boundaries(walks) if !walks.is_empty())
        {
            super::super::domain::selected_seed(native, &layout)?
        } else if let Some(field) = fields.and_then(|fields| fields.spans.first()) {
            native
                .site_sampler(native.span_endpoint(field.span, false))
                .sample_xy()?
        } else if let Some(field) = fields.and_then(|fields| fields.points.first()) {
            native.site_sampler(field.node).sample_xy()?
        } else {
            return Ok(None);
        };
        let partition = if let Some((_, _, _, observation)) = observed_seed {
            match observation {
                super::observed::SourceProbeView::SourceExecution(observation) => {
                    coordinates.forward_grid_partition_observed(bounds, seed, observation)?
                },
                super::observed::SourceProbeView::Successful(observation) => {
                    coordinates.forward_grid_partition_observed(bounds, seed, observation)?
                },
            }
        } else {
            coordinates.forward_grid_partition(bounds, seed)?
        };
        let Some(partition) = partition else {
            return Ok(None);
        };
        let Some(cells) = partition.working_cells()? else {
            return Ok(None);
        };
        if cells.is_empty() {
            // No returned stratum is not proof that current source is empty.
            return Ok(None);
        }
        let failed_seed_cover = if let Some((role, node, _, observation)) = observed_seed
            && observation.failed()
        {
            let cover = match role {
                super::DemandRole::Geometry => super::seed_positioning_cover(source, node)?,
                super::DemandRole::Field => super::field_seed_covers(source, fields, node)?
                    .and_then(|covers| covers.into_iter().reduce(hull)),
            };
            let Some(cover) = cover else {
                return Ok(None);
            };
            if cover.minx() < bounds.minx()
                || cover.miny() < bounds.miny()
                || bounds.maxx() < cover.maxx()
                || bounds.maxy() < cover.maxy()
            {
                return Ok(None);
            }
            Some(cover)
        } else {
            None
        };
        let mut failed_seed_seen = failed_seed_cover.is_none();
        if let Some(cover) = failed_seed_cover {
            for cell in &cells {
                if cell_intersects_source_cover(cell, cover)? {
                    failed_seed_seen = true;
                    break;
                }
            }
        }
        let mut retained = Vec::with_capacity(cells.len());
        for cell in cells {
            if !stratum_has_demand(native, selection, fields, &cell)? {
                // A defined reader wholly inside an unselected hole owes no
                // interface, guard or common-bank law either. Keep every closed
                // original tie and independent field use in the demand test.
                continue;
            }
            if !partition.working_cell(&cell).defined_xy {
                if matches!(requested_image, RequestedImage::Whole) {
                    observe_selected_interior_failure(native, selection, &cell, coordinates)?;
                }
                // An actual selected or independently demanded source use may
                // need this reader. Its native failure or missing family fact
                // must be resolved by the source controller, not omitted here.
                return Ok(None);
            }
            retained.push(cell);
        }
        let mut cells = Vec::with_capacity(retained.len());
        for cell in retained {
            if let RequestedImage::Bounded(windows) = requested_image
                && partition
                    .working_cell(&cell)
                    .excludes_target_windows(windows)?
            {
                // Retire a proven off-window stratum before coalescing. An
                // adjacent retained rectangle cannot restore its failed seed
                // or independent field demand merely by sharing a reader.
                continue;
            }
            cells.push(cell);
        }
        let Some(interfaces) = interfaces::WorkingInterfaces::inspect(&partition, &cells)? else {
            return Ok(None);
        };
        let groups = groups::Group::coalesce(&partition, &cells, &interfaces);
        let interfaces = interfaces.coalesced(&groups)?;
        let owner = std::sync::Arc::new(native);
        let mut pieces = Vec::with_capacity(groups.len());
        let mut piece_bounds = Vec::with_capacity(groups.len());
        let mut failed_seed_retained = false;
        for (group, alignment) in groups.iter().zip(&interfaces.alignment) {
            if let Some(cover) = failed_seed_cover {
                for &member in &group.members {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "coalesced group members are issued by the retained working cell census"
                    )]
                    let cell = &cells[member];
                    failed_seed_retained |= cell_intersects_source_cover(cell, cover)?;
                }
            }
            let mut excluded = std::collections::BTreeSet::new();
            for (node, _) in native.isolated_hosts() {
                // Shared closed midpoint cells do not duplicate a genuine
                // original point. Its own source input has exactly one stratum.
                if !group
                    .product
                    .contains(native.site_sampler(node).sample_xy()?)
                {
                    excluded.insert(node);
                }
            }
            let window = super::super::window::WindowSource::build_exact_window_aligned(
                std::sync::Arc::clone(&owner),
                group.bounds.clone(),
                selection,
                &excluded,
                alignment,
            )?;
            let Some(bindings) = corridors::bind_grid(
                native,
                &window,
                &partition,
                group.product,
                group.reader,
                geometry,
                precision,
            )?
            else {
                return Ok(None);
            };
            let piece = BankPiece::from_bound_window(window, bindings);
            let selected = piece.selected_cells();
            let has_geometry = selected.faces.iter().any(|selected| *selected)
                || selected.spans.iter().any(|selected| *selected)
                || selected.nodes.iter().any(|selected| *selected);
            let geometry_bounds = if has_geometry {
                let Some(bounds) = piece.straight_geometry_input_bounds(owner.as_ref())? else {
                    return Ok(None);
                };
                Some(bounds)
            } else {
                None
            };
            // Independent fields already have this complete defined stratum
            // and its source cuts. Their domain does not need XY injectivity.
            // Exactly one piece per group, in group order; sewing retains that order.
            pieces.push(piece);
            piece_bounds.push(geometry_bounds);
        }
        if !failed_seed_seen || failed_seed_retained {
            return Ok(None);
        }
        let mut assembly = BankAssembly::disjoint(pieces);
        for interface in &interfaces.joins {
            if interface.continuous
                && !assembly.try_identify_interface(
                    interface.pieces,
                    interface.axis,
                    &interface.coordinate,
                    interface.limits.each_ref(),
                )?
            {
                return Ok(None);
            }
        }
        let derived = DerivedBankView::build_shared(owner, |_| Ok(assembly))?;
        let layout = derived.selected_layout();
        let mut geometry_cells = Vec::new();
        for piece in derived.geometry_piece_indices(&layout) {
            #[expect(
                clippy::indexing_slicing,
                reason = "assembly preserves group order, and every piece contributes one cover slot"
            )]
            let (bounds, group) = (piece_bounds[piece], &groups[piece]);
            let bounds = bounds.expect("a geometry piece retains its complete input cover");
            let before = geometry_cells.len();
            for &member in &group.members {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the group's members are the retained working cells that supplied its input"
                )]
                let cell = &cells[member];
                if let Some(scope) = cell.scope_inputs(bounds) {
                    geometry_cells.push(scope);
                }
            }
            if before == geometry_cells.len() {
                return Ok(None);
            }
        }
        let common_reversed = if geometry_cells.is_empty() {
            None
        } else {
            let Some(reversed) = partition.common_source_regularity(&geometry_cells)? else {
                return Ok(None);
            };
            Some(reversed)
        };
        let reverse_native = match self {
            Self::Fields { geometry } => {
                let existing = match geometry {
                    TargetAdmission::Plane { reverse_native }
                    | TargetAdmission::RegionalPlane { reverse_native } => *reverse_native,
                    TargetAdmission::CurvePlane
                    | TargetAdmission::Chart { .. }
                    | TargetAdmission::Spherical { .. } => {
                        return Ok(None);
                    },
                };
                if common_reversed.is_some_and(|common| common != existing) {
                    return Ok(None);
                }
                existing
            },
            Self::Inspect { .. } => common_reversed.unwrap_or(false),
        };
        let drawing = derived.into_drawing();
        Ok(Some(SourceAdmission::Replace {
            replacement: SourceReplacement::Drawing(drawing),
            // Every retained geometry/field source use and generated guard was
            // qualified on these complete strata before the fresh live mapping.
            admission: super::RequestedAdmission::Complete(TargetAdmission::RegionalPlane {
                reverse_native,
            }),
        }))
    }
}

/// Whether a closed stratum intersects a complete source-positioning cover.
fn cell_intersects_source_cover(cell: &crate::crs::WorkingGridCell, cover: Bounds) -> Result<bool> {
    use crate::geometry::ExactRational;

    let lower = [cover.minx(), cover.miny()].map(ExactRational::from_f64);
    let upper = [cover.maxx(), cover.maxy()].map(ExactRational::from_f64);
    let [min_x, min_y, max_x, max_y] = &cell.bounds;
    for ((lo, hi), (cell_lo, cell_hi)) in lower
        .iter()
        .zip(&upper)
        .zip([(min_x, max_x), (min_y, max_y)])
    {
        if hi.try_cmp(cell_lo)?.is_lt() || cell_hi.try_cmp(lo)?.is_lt() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Observe genuine selected interior inputs within an undefined working stratum.
///
/// Nominate finite native inputs from actual selected-face vertices in the
/// stratum, including adjacent values for rounding ties. An occupied open face
/// in a complete closed input-rounding cell has positive-dimensional interior,
/// so some selected original input narrows to that candidate. Only a terminal
/// error from the held operation is actionable; success proves no surrounding
/// domain or side.
fn observe_selected_interior_failure<C: RegionSource>(
    source: &C,
    selection: &CellSelection,
    cell: &crate::crs::WorkingGridCell,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<()> {
    observe_selected_interior_in_stratum(
        source,
        selection,
        cell.bounds.clone(),
        |point| cell.contains_input(point),
        coordinates,
    )
}

/// Check actual current selected and independent-field uses in one closed stratum.
///
/// The caller has a complete native working rectangle, not an image or domain
/// proof. Building the existing exact source restriction includes bounded face
/// interiors and native edge/node ties. An original field can be represented
/// by an interior span or by a point contact at the rectangle boundary; both
/// remain mandatory even when their parent polygon contributes no area here.
fn stratum_has_demand<C: RegionSource>(
    source: &C,
    selection: &CellSelection,
    fields: Option<&super::super::field_interest::PolygonFieldInterest>,
    cell: &crate::crs::WorkingGridCell,
) -> Result<bool> {
    let restricted = super::super::window::WindowSource::build_exact_window(
        source,
        cell.bounds.clone(),
        selection,
    )?;
    let selected = restricted.selection();
    if selected.faces.iter().any(|selected| *selected)
        || selected.spans.iter().any(|selected| *selected)
        || selected.nodes.iter().any(|selected| *selected)
    {
        return Ok(true);
    }
    let Some(fields) = fields else {
        return Ok(false);
    };
    Ok(super::windows::contains_restricted_fields(
        source,
        &restricted,
        fields,
    ))
}

const fn hull(left: Bounds, right: Bounds) -> Bounds {
    Bounds::new_raw(
        left.minx().min(right.minx()),
        left.miny().min(right.miny()),
        left.maxx().max(right.maxx()),
        left.maxy().max(right.maxy()),
    )
}

#[cfg(test)]
mod tests {
    use super::super::closed_cartesian_support;
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::SpaceShapeTransform;
    use crate::geometry::{
        CoordinateAxes, ExpansionBudget, OriginalSource, SourceArcContext, SourceEnvelope,
    };

    #[test]
    fn zero_input_cells_keep_their_signed_subnormal_halves() {
        use crate::geometry::ExactRational;

        let half_subnormal = ExactRational::from_f64(f64::from_bits(1))
            .try_product(&ExactRational::from_f64(0.5))
            .unwrap();
        let positive = signed_input_cell(0.0).unwrap();
        let negative = signed_input_cell(-0.0).unwrap();
        assert_eq!(positive[0], ExactRational::zero());
        assert_eq!(positive[1], half_subnormal);
        assert_eq!(negative[1], ExactRational::zero());
        assert_eq!(
            negative[0],
            ExactRational::zero().try_subtract(&half_subnormal).unwrap()
        );
    }

    #[test]
    fn source_stratum_demand_retains_selected_interiors_and_independent_fields() {
        use super::super::super::field_interest::{PolygonFieldInterest, PolygonFieldSpan};
        use crate::geometry::ExactRational;

        let cell = |bounds: [f64; 4]| crate::crs::WorkingGridCell {
            cell: 0,
            bounds: bounds.map(ExactRational::from_f64),
            native_bounds: bounds,
        };
        let shape =
            crate::io::parse_wkt("POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))")
                .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "source strata"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let selection = source.conversion_selection();
        assert!(
            !stratum_has_demand(
                source.as_ref(),
                &selection,
                None,
                &cell([3.0, 3.0, 4.0, 4.0]),
            )
            .unwrap(),
            "a stratum wholly inside an actual hole has no selected interior"
        );
        assert!(
            stratum_has_demand(
                source.as_ref(),
                &selection,
                None,
                &cell([0.5, 0.5, 1.0, 1.0]),
            )
            .unwrap(),
            "a boundary-free stratum inside the shell still contains selected area"
        );
        let shape =
            crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0),(10 10,11 10,11 11,10 11,10 10))")
                .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "independent field strata"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let selection = source.conversion_selection();
        let ring_span = (0..source.span_count())
            .find(|&span| {
                let [first, last] = source.span_nodes(span).map(|node| source.node(node));
                [first, last]
                    .into_iter()
                    .all(|point| crate::geometry::same_topological_coordinate(point.y, 10.0))
            })
            .expect("the external original hole has its bottom carrier");
        let fields = PolygonFieldInterest {
            spans: vec![PolygonFieldSpan {
                polygon: 0,
                span: ring_span,
            }],
            points: Vec::new(),
        };
        let field_cell = cell([10.25, 9.5, 10.75, 10.5]);
        assert!(
            !stratum_has_demand(source.as_ref(), &selection, None, &field_cell).unwrap(),
            "an external hole supplies no selected geometry"
        );
        assert!(
            stratum_has_demand(source.as_ref(), &selection, Some(&fields), &field_cell,).unwrap(),
            "an actual demanded field carrier is not omitted at a stratum tie"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
    fn native_failure_requires_a_genuine_selected_interior_input() {
        use crate::geometry::ExactRational;

        let bounds = [119.0, -1.0, 121.0, 1.0];
        let cell = crate::crs::WorkingGridCell {
            cell: 0,
            bounds: bounds.map(ExactRational::from_f64),
            native_bounds: bounds,
        };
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
        for (text, selected) in [
            (
                "POLYGON((110 -10,130 -10,130 10,110 10,110 -10),\
                 (118 -2,122 -2,122 2,118 2,118 -2))",
                false,
            ),
            ("POLYGON((110 -10,130 -10,130 10,110 10,110 -10))", true),
            (
                "POLYGON((119.21 0.31,119.22 0.31,119.22 0.32,\
                 119.21 0.32,119.21 0.31))",
                true,
            ),
        ] {
            let shape = crate::io::parse_wkt(text).unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                &[shape],
                &mut ExpansionBudget::new("to_space", "selected native interior"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let selection = source.conversion_selection();
            transform
                .coordinates
                .with_request(|held| {
                    let result =
                        observe_selected_interior_failure(source.as_ref(), &selection, &cell, held);
                    let whole = observe_selected_interior_in_bounds(
                        source.as_ref(),
                        &selection,
                        Bounds::new_raw(bounds[0], bounds[1], bounds[2], bounds[3]),
                        held,
                    );
                    if selected {
                        let error =
                            result.expect_err("the selected native interior is behind the horizon");
                        assert!(matches!(
                            error.kind(),
                            crate::error::ErrorKind::Geometry(
                                crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                            )
                        ));
                        assert!(
                            whole.is_err(),
                            "the same actual selected interior fails for a Whole source demand"
                        );
                    } else {
                        result?;
                        whole?;
                    }
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
    fn selected_sliver_in_outer_rounding_cell_is_not_missed() {
        let x = 120.0_f64;
        let y = 0.3_f64;
        let [minx, maxx] = crate::crs::binary64_cell(x).unwrap();
        let [miny, maxy] = crate::crs::binary64_cell(y).unwrap();
        let cell = crate::crs::WorkingGridCell {
            cell: 0,
            bounds: [minx, miny, maxx, maxy],
            native_bounds: [x, y, x, y],
        };
        // In local ULP units the first edge is 2*x + 3*y = 2.
        // Its selected side meets the outer corner of the input cell but
        // misses the middle-quarter rectangle used by the old nomination.
        let sliver = format!(
            "POLYGON(({} {},{} {},{} {},{} {}))",
            x.next_up(),
            y,
            x.next_down().next_down(),
            y.next_up().next_up(),
            x.next_up(),
            y.next_up(),
            x.next_up(),
            y,
        );
        let hole = "POLYGON((110 -10,130 -10,130 10,110 10,110 -10),\
                    (118 -2,122 -2,122 2,118 2,118 -2))";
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
        for (text, selected) in [(sliver.as_str(), true), (hole, false)] {
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                &[crate::io::parse_wkt(text).unwrap()],
                &mut ExpansionBudget::new("to_space", "selected native interior"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            transform
                .coordinates
                .with_request(|held| {
                    let result = observe_selected_interior_failure(
                        source.as_ref(),
                        &source.conversion_selection(),
                        &cell,
                        held,
                    );
                    if selected {
                        let error = result.expect_err("the actual sliver input fails");
                        assert!(matches!(
                            error.kind(),
                            crate::error::ErrorKind::Geometry(
                                crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                            )
                        ));
                    } else {
                        result?;
                    }
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn native_grid_nodata_distinguishes_a_source_hole_from_selected_interior() {
        use std::ffi::CString;

        use pyo3::prelude::*;
        use pyo3::types::PyTuple;

        use super::super::super::source_preparation::{NativePreparation, prepare_source};
        use super::super::super::{FieldDemand, SelectedRegionSource};

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let source = CString::new(include_str!(
                "../../../../crs/transformer/request/grid_fixture.py"
            ))
            .unwrap();
            let module =
                PyModule::from_code(py, &source, c"<nodata-grid>", c"nodata_grid").unwrap();
            let fixture = module
                .getattr("build")
                .unwrap()
                .call1(("horizontal", true, false, 1.0 / 4096.0))
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            let _owner = fixture.get_item(0).unwrap();
            let path: String = fixture.get_item(1).unwrap().extract().unwrap();
            let source_space = Space::planar(Frame::Crs(
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
            ));
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let transform = SpaceShapeTransform::new(
                &source_space,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            for (text, has_hole) in [
                (
                    "POLYGON((-0.01 -0.01,0.01 -0.01,0.01 0.01,-0.01 0.01,-0.01 -0.01),\
                     (-0.0011 -0.0011,0.0011 -0.0011,0.0011 0.0011,-0.0011 0.0011,-0.0011 -0.0011))",
                    true,
                ),
                (
                    "POLYGON((-0.01 -0.01,0.01 -0.01,0.01 0.01,-0.01 0.01,-0.01 -0.01))",
                    false,
                ),
            ] {
                let shape = crate::io::parse_wkt(text).unwrap();
                let original = OriginalSource::build_rows(
                    TopologyDomain::Cartesian,
                    std::slice::from_ref(&shape),
                    &mut ExpansionBudget::new("to_space", "grid original"),
                )
                .unwrap();
                let OriginalSource::Planar(source) = &original else {
                    unreachable!()
                };
                transform
                    .coordinates
                    .with_request(|held| {
                        let center = held.observe_source_execution(
                            crate::geometry::Point::new_raw_xy(0.0, 0.0),
                        )?;
                        assert!(
                            center.outcome().is_err(),
                            "the actual selected child reader has nodata at the center"
                        );
                        let SelectedRegionSource::Planar(seed) =
                            super::super::select_planar_source(
                                std::sync::Arc::clone(source),
                                shape.axes(),
                                held,
                                FieldDemand::NodeAttributes,
                            )?
                        else {
                            unreachable!()
                        };
                        let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                            TopologyDomain::Cartesian,
                            None,
                        );
                        let result = prepare_source::<_, NativePreparation<'_, '_>>(
                            seed,
                            &context,
                            transform.precision()?,
                            &mut ExpansionBudget::new("to_space", "grid generated output"),
                        );
                        if has_hole {
                            let plan = result?.proposal;
                            assert!(matches!(
                                &plan.assignment.complex,
                                super::super::SourceView::Banked(_)
                            ));
                            assert!(std::ptr::eq(
                                plan.assignment.complex.source_catalog(),
                                original.catalog()
                            ));
                        } else {
                            let error = result
                                .err()
                                .expect("selected interior contains actual native nodata");
                            assert!(matches!(
                                error.kind(),
                                crate::error::ErrorKind::Geometry(
                                    crate::geometry::GeometryErrorKind::Projection(_)
                                )
                            ));
                        }
                        Ok(())
                    })
                    .unwrap();
            }
            let shape = crate::io::parse_wkt("LINESTRING(-0.01 0,0.01 0)").unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                std::slice::from_ref(&shape),
                &mut ExpansionBudget::new("to_space", "grid line original"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            transform
                .coordinates
                .with_request(|held| {
                    let SelectedRegionSource::Planar(seed) = super::super::select_planar_source(
                        std::sync::Arc::clone(source),
                        shape.axes(),
                        held,
                        FieldDemand::NodeAttributes,
                    )?
                    else {
                        unreachable!()
                    };
                    let mut probes = super::super::observed::AdmissionProbes::new(held);
                    super::super::observe_required_sites(
                        &seed.complex,
                        Some(&seed.layout),
                        &mut probes,
                        None,
                    )?;
                    let error = super::super::observe_required_span_interiors(
                        &seed.complex,
                        &seed.layout,
                        &mut probes,
                    )
                    .expect_err("the selected line interior contains native grid nodata");
                    assert!(matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::Projection(_)
                        )
                    ));
                    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                        TopologyDomain::Cartesian,
                        None,
                    );
                    assert!(
                        prepare_source::<_, NativePreparation<'_, '_>>(
                            seed,
                            &context,
                            transform.precision()?,
                            &mut ExpansionBudget::new("to_space", "grid line output"),
                        )
                        .is_err()
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[rstest::rstest]
    #[case::jump("jump", 0.5)]
    #[case::continuous_then_jump("mixed_child", 1.5)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn current_input_products_qualify_separate_grid_images(#[case] field: &str, #[case] east: f64) {
        use std::ffi::CString;

        use pyo3::prelude::*;
        use pyo3::types::PyTuple;

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let code = CString::new(format!(
                "{}\n{}",
                include_str!("../../../../crs/transformer/request/grid_fixture.py"),
                include_str!("../../../../crs/space_transform/stages/subdivision/child_fields.py"),
            ))
            .unwrap();
            let module =
                PyModule::from_code(py, &code, c"<source-grid-banks>", c"source_grid_banks")
                    .unwrap();
            let fixture = module
                .getattr("child_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), field))
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            let _owner = fixture.get_item(0).unwrap();
            let path: String = fixture.get_item(1).unwrap().extract().unwrap();
            let source = Space::planar(Frame::Crs(
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
            ));
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation = SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                Some(0.01),
                false,
            )
            .unwrap();
            operation
                .coordinates
                .with_request(|held| {
                    let bounds = Bounds::new_raw(-0.5, 0.125, east, 0.375);
                    let partition = held
                        .forward_grid_partition(
                            bounds,
                            crate::geometry::Point::new_raw_xy(-0.25, 0.25),
                        )?
                        .expect("the actual fixed reader owns the complete source partition");
                    let cells = partition.working_cells()?.unwrap();
                    assert!(
                        cells.len() > 1,
                        "the current product crosses real native strata"
                    );
                    assert!(
                        cells
                            .iter()
                            .all(|cell| partition.working_cell(cell).defined_xy)
                    );
                    let scopes = cells
                        .iter()
                        .map(|cell| cell.scope_inputs(bounds).unwrap())
                        .collect::<Vec<_>>();
                    assert_eq!(
                        partition.common_source_regularity(&scopes)?,
                        Some(false),
                        "actual open input products have injective continuous or separate images"
                    );
                    let interfaces = interfaces::WorkingInterfaces::inspect(&partition, &cells)?
                        .expect("the actual source interfaces retain their trace facts");
                    let groups = groups::Group::coalesce(&partition, &cells, &interfaces);
                    assert!(
                        groups.len() < cells.len(),
                        "continuous internal strata need not become mapped source vertices"
                    );
                    assert_eq!(
                        groups
                            .iter()
                            .map(|group| group.members.len())
                            .sum::<usize>(),
                        cells.len(),
                        "coalescing retains every native input stratum"
                    );
                    assert!(
                        groups
                            .iter()
                            .all(|group| group.members.iter().all(|&member| {
                                partition.working_cell(&cells[member]).reader == group.reader
                            })),
                        "a reader transition retains its own source piece"
                    );
                    let interfaces = interfaces.coalesced(&groups)?;
                    assert!(
                        interfaces.joins.iter().any(|join| !join.continuous),
                        "the actual child jump remains an unsewn interface"
                    );
                    let line = crate::io::parse_wkt(&format!("LINESTRING(-0.5 0.25,{east} 0.25)"))?;
                    let original = OriginalSource::build_rows(
                        TopologyDomain::Cartesian,
                        &[line],
                        &mut ExpansionBudget::new("grid tie", "original"),
                    )?;
                    let OriginalSource::Planar(original) = original else {
                        unreachable!()
                    };
                    let tie_partition = held
                        .forward_grid_partition(
                            Bounds::new_raw(
                                -0.5,
                                0.25_f64.next_down(),
                                east,
                                0.25_f64.next_up().next_up(),
                            ),
                            crate::geometry::Point::new_raw_xy(-0.25, 0.25),
                        )?
                        .unwrap();
                    let mut ties = 0_usize;
                    for cell in tie_partition.working_cells()?.unwrap() {
                        if !crate::geometry::same_topological_coordinate(
                            cell.native_bounds[0],
                            cell.native_bounds[2],
                        ) || cell.native_bounds[0] >= 0.0
                            || tie_partition.working_cell(&cell).reader != Some(1)
                        {
                            continue;
                        }
                        let window =
                            super::super::super::window::WindowSource::build_exact_window_aligned(
                                std::sync::Arc::clone(&original),
                                cell.bounds.clone(),
                                &original.geometry_selection()?,
                                &std::collections::BTreeSet::new(),
                                &[],
                            )?;
                        if window.selected_layout().lines.is_empty() {
                            continue;
                        }
                        assert!(
                            corridors::bind_grid(
                                &original,
                                &window,
                                &tie_partition,
                                cell.input_product(),
                                tie_partition.working_cell(&cell).reader,
                                super::super::super::RegionGeometry::operation(held, None),
                                operation.precision()?,
                            )?
                            .is_some(),
                            "the actual single-station child tie retains conditional positioning"
                        );
                        ties = ties.wrapping_add(1);
                    }
                    assert!(ties > 0, "the control must exercise the child boundary tie");
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn disconnected_reader_banks_need_more_than_matching_orientation() {
        use std::ffi::CString;

        use pyo3::prelude::*;
        use pyo3::types::PyTuple;

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let code = CString::new(format!(
                "{}\n{}",
                include_str!("../../../../crs/transformer/request/grid_fixture.py"),
                include_str!("../../../../crs/space_transform/stages/subdivision/child_fields.py"),
            ))
            .unwrap();
            let module =
                PyModule::from_code(py, &code, c"<grid-bank-overlap>", c"grid_bank_overlap")
                    .unwrap();
            let fixture = module
                .getattr("child_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), "jump"))
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            let _owner = fixture.get_item(0).unwrap();
            let path: String = fixture.get_item(1).unwrap().extract().unwrap();
            let source_space = Space::planar(Frame::Crs(
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
            ));
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let transform = SpaceShapeTransform::new(
                &source_space,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let shape = crate::io::parse_wkt(
                "MULTIPOLYGON(((0.25 1.2,0.5 1.2,0.5 1.3,0.25 1.3,0.25 1.2)),\
                 ((0.25 0.2,0.5 0.2,0.5 0.3,0.25 0.3,0.25 0.2)))",
            )
            .unwrap();
            let pieces = [
                Bounds::new_raw(0.25, 1.2, 0.5, 1.3),
                Bounds::new_raw(0.25, 0.2, 0.5, 0.3),
            ];
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                std::slice::from_ref(&shape),
                &mut ExpansionBudget::new("to_space", "overlapping reader original"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            transform
                .coordinates
                .with_request(|held| {
                    let outer =
                        held.map_sample_xy(crate::geometry::Point::new_raw_xy(0.25, 1.25))?;
                    let inner =
                        held.map_sample_xy(crate::geometry::Point::new_raw_xy(0.25, 0.25))?;
                    // Float32 reader offsets can separate nearly coincident
                    // lines. These patches instead have positive image overlap
                    // much larger than that rounding difference.
                    let reader_precision = f64::from(f32::EPSILON);
                    approx::assert_abs_diff_eq!(outer.x, inner.x, epsilon = reader_precision);
                    approx::assert_abs_diff_eq!(outer.y, inner.y, epsilon = reader_precision);
                    let mut images = Vec::new();
                    for piece in pieces {
                        let low = held.map_sample_xy(crate::geometry::Point::new_raw_xy(
                            piece.minx(), piece.miny(),
                        ))?;
                        let high = held.map_sample_xy(crate::geometry::Point::new_raw_xy(
                            piece.maxx(), piece.maxy(),
                        ))?;
                        assert!(low.x < high.x && low.y < high.y);
                        images.push(Bounds::new_raw(low.x, low.y, high.x, high.y));
                    }
                    assert!(images[0].maxx().min(images[1].maxx())
                        - images[0].minx().max(images[1].minx()) > 0.24);
                    assert!(images[0].maxy().min(images[1].maxy())
                        - images[0].miny().max(images[1].miny()) > 0.09,
                        "the constant-field image patches genuinely overlap");
                    let partition = held
                        .forward_grid_partition(
                            Bounds::new_raw(0.25, 0.2, 0.5, 1.3),
                            crate::geometry::Point::new_raw_xy(0.25, 0.25),
                        )?
                        .expect("the held grid supplies its native reader partition");
                    let cells = partition
                        .working_cells()?
                        .expect("both reader banks have native working strata");
                    let locate = |point| {
                        cells
                            .iter()
                            .find(|cell| cell.contains_input(point))
                            .expect("the original input belongs to a native stratum")
                    };
                    let outer_cell = locate(crate::geometry::Point::new_raw_xy(0.25, 1.25));
                    let inner_cell = locate(crate::geometry::Point::new_raw_xy(0.25, 0.25));
                    assert_ne!(outer_cell.cell, inner_cell.cell);
                    let outer_cell = partition.working_cell(outer_cell);
                    let inner_cell = partition.working_cell(inner_cell);
                    assert_ne!(outer_cell.reader, inner_cell.reader);
                    assert!(outer_cell.defined_xy && inner_cell.defined_xy);
                    let mut all_scopes = Vec::new();
                    for piece in pieces {
                        let scopes = cells.iter()
                            .filter_map(|cell| cell.scope_inputs(piece))
                            .collect::<Vec<_>>();
                        assert!(!scopes.is_empty());
                        assert_eq!(partition.common_source_regularity(&scopes)?, Some(false),
                            "each complete current patch has the same positive local orientation");
                        all_scopes.extend(scopes);
                    }
                    assert_eq!(partition.common_source_regularity(&all_scopes)?, None,
                        "local parity does not establish injection across genuinely overlapping images");
                    assert!(
                        interfaces::WorkingInterfaces::inspect(&partition, &cells)?.is_some(),
                        "ordinary one-sided source interfaces are available"
                    );
                    let super::super::super::SelectedRegionSource::Planar(seed) =
                        super::super::select_planar_source(
                            std::sync::Arc::clone(source),
                            shape.axes(),
                            held,
                            super::super::super::FieldDemand::NodeAttributes,
                        )?
                    else {
                        unreachable!()
                    };
                    let super::super::RequestedAdmission::Deferred(obligations) = seed.admission
                    else {
                        unreachable!()
                    };
                    let result = obligations.try_grid(
                        &seed.complex,
                        held,
                        &RequestedImage::Whole,
                        None,
                        super::super::super::RegionGeometry::operation(held, None),
                        transform.precision()?,
                        None,
                    )?;
                    assert!(
                        result.is_none(),
                        "local positive orientation does not qualify overlapping reader images"
                    );
                    Ok(())
                })
                .unwrap();

            // The child reader's translated field is independent of the
            // already-admitted parent-reader geometry and selects no area.
            let field_shape = crate::io::parse_wkt(
                "POLYGON Z((0.25 1.1 1,0.5 1.1 1,0.5 1.3 1,0.25 1.3 1,0.25 1.1 1),\
                 (0.25 0.25 2,0.5 0.25 2,0.5 0.5 2,0.25 0.5 2,0.25 0.25 2))",
            )
            .unwrap();
            let field_original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                std::slice::from_ref(&field_shape),
                &mut ExpansionBudget::new("to_space", "field reader original"),
            )
            .unwrap();
            let OriginalSource::Planar(field_source) = &field_original else {
                unreachable!()
            };
            transform
                .coordinates
                .with_request(|held| {
                    let super::super::super::SelectedRegionSource::Planar(seed) =
                        super::super::select_planar_source(
                            std::sync::Arc::clone(field_source),
                            field_shape.axes(),
                            held,
                            super::super::super::FieldDemand::GridEligibility,
                        )?
                    else {
                        unreachable!()
                    };
                    assert!(!seed.recipients.fields.is_empty());
                    let obligations = SourceObligations::Fields {
                        geometry: TargetAdmission::RegionalPlane {
                            reverse_native: false,
                        },
                    };
                    let result = obligations.try_grid(
                        &seed.complex,
                        held,
                        &RequestedImage::Whole,
                        Some(&seed.recipients.fields),
                        super::super::super::RegionGeometry::operation(held, None),
                        transform.precision()?,
                        None,
                    )?;
                    assert!(matches!(
                        result,
                        Some(SourceAdmission::Replace {
                            admission: super::super::RequestedAdmission::Complete(
                                TargetAdmission::RegionalPlane {
                                    reverse_native: false,
                                },
                            ),
                            ..
                        })
                    ));
                    Ok(())
                })
                .unwrap();

            let tie_shape = crate::io::parse_wkt("LINESTRING(0.25 0,0.5 0.25)").unwrap();
            let tie_original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                &[tie_shape],
                &mut ExpansionBudget::new("to_space", "grid tie original"),
            )
            .unwrap();
            let OriginalSource::Planar(tie_source) = &tie_original else {
                unreachable!()
            };
            let tie_obligations =
                SourceObligations::new(&tie_original, tie_source.conversion_selection()).unwrap();
            transform
                .coordinates
                .with_request(|held| {
                    let result = tie_obligations.try_grid(
                        &SourceView::Native(std::sync::Arc::clone(tie_source)),
                        held,
                        &RequestedImage::Whole,
                        None,
                        super::super::super::RegionGeometry::operation(held, None),
                        transform.precision()?,
                        None,
                    )?;
                    assert!(
                        matches!(result, Some(SourceAdmission::Replace { .. })),
                        "a wrong-bank boundary guard must not join the geometry branch proof"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn disconnected_equal_readers_share_a_geometry_bank() {
        use std::ffi::CString;

        use pyo3::prelude::*;
        use pyo3::types::PyTuple;

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let code = CString::new(format!(
                "{}\n{}",
                include_str!("../../../../crs/transformer/request/grid_fixture.py"),
                include_str!("../../../../crs/space_transform/stages/subdivision/child_fields.py"),
            ))
            .unwrap();
            let module =
                PyModule::from_code(py, &code, c"<grid-bank-equal>", c"grid_bank_equal").unwrap();
            let fixture = module
                .getattr("child_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), "equal"))
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            let _owner = fixture.get_item(0).unwrap();
            let path: String = fixture.get_item(1).unwrap().extract().unwrap();
            let source_space = Space::planar(Frame::Crs(
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
            ));
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let transform = SpaceShapeTransform::new(
                &source_space,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let shape =
                crate::io::parse_wkt("MULTILINESTRING((0.25 1.25,0.5 1.25),(0.25 0.25,0.5 0.25))")
                    .unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                &[shape],
                &mut ExpansionBudget::new("to_space", "equal reader original"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let obligations =
                SourceObligations::new(&original, source.conversion_selection()).unwrap();
            transform
                .coordinates
                .with_request(|held| {
                    let result = obligations.try_grid(
                        &SourceView::Native(std::sync::Arc::clone(source)),
                        held,
                        &RequestedImage::Whole,
                        None,
                        super::super::super::RegionGeometry::operation(held, None),
                        transform.precision()?,
                        None,
                    )?;
                    assert!(
                        matches!(result, Some(SourceAdmission::Replace { .. })),
                        "equal native reader fields qualify one common geometry bank"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn bounded_grid_does_not_fail_on_an_unqualified_off_window_seed() {
        use std::ffi::CString;

        use pyo3::prelude::*;
        use pyo3::types::PyTuple;

        use super::super::super::source_preparation::{NativePreparation, prepare_source};
        use super::super::super::{FieldDemand, SelectedRegionSource};

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let code = CString::new(format!(
                "{}\n{}",
                include_str!("../../../../crs/transformer/request/grid_fixture.py"),
                include_str!("../../../../crs/space_transform/stages/subdivision/child_fields.py"),
            ))
            .unwrap();
            let module =
                PyModule::from_code(py, &code, c"<bounded-grid-seed>", c"bounded_grid_seed")
                    .unwrap();
            let fixture = module
                .getattr("child_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), "jump"))
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            let _owner = fixture.get_item(0).unwrap();
            let path: String = fixture.get_item(1).unwrap().extract().unwrap();
            let source_space = Space::planar(Frame::Crs(
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
            ));
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let transform = SpaceShapeTransform::new(
                &source_space,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let shape = crate::io::parse_wkt(
                "GEOMETRYCOLLECTION(POINT(-3 0.25),LINESTRING(-0.5 0.25,-0.25 0.25))",
            )
            .unwrap();
            let original = OriginalSource::build_rows(
                TopologyDomain::Cartesian,
                std::slice::from_ref(&shape),
                &mut ExpansionBudget::new("to_space", "bounded grid original"),
            )
            .unwrap();
            let OriginalSource::Planar(source) = &original else {
                unreachable!()
            };
            let requested = RequestedImage::Bounded(
                vec![Bounds::new_raw(-0.75, 0.0, 0.0, 0.5)].into_boxed_slice(),
            );
            transform
                .coordinates
                .with_request(|held| {
                    let SelectedRegionSource::Planar(mut seed) =
                        super::super::select_planar_source(
                            std::sync::Arc::clone(source),
                            shape.axes(),
                            held,
                            FieldDemand::NodeAttributes,
                        )?
                    else {
                        unreachable!()
                    };
                    let Some((_, _, point)) =
                        super::super::selected_source_seed(&seed.complex, &seed.layout, None)?
                    else {
                        unreachable!()
                    };
                    assert_eq!([point.x, point.y], [-3.0, 0.25]);
                    let observation = held.observe_source_execution(point)?;
                    assert!(
                        observation.outcome().is_err(),
                        "the initial actual point is outside the native grid"
                    );
                    assert!(
                        held.forward_grid_partition_observed(
                            Bounds::new_raw(-3.0, 0.25, -0.25, 0.25),
                            point,
                            &observation,
                        )?
                        .is_some(),
                        "the captured native phase still supplies actual grid partition facts"
                    );
                    seed.requested_image = &requested;
                    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                        TopologyDomain::Cartesian,
                        None,
                    );
                    let plan = prepare_source::<_, NativePreparation<'_, '_>>(
                        seed,
                        &context,
                        transform.precision()?,
                        &mut ExpansionBudget::new("to_space", "bounded grid output"),
                    )?
                    .proposal;
                    assert!(matches!(
                        &plan.assignment.complex,
                        super::super::SourceView::Banked(_)
                    ));
                    assert_eq!(plan.assignment.layout.lines.len(), 1);
                    assert!(plan.assignment.layout.points.is_empty());
                    assert!(std::ptr::eq(
                        plan.assignment.complex.source_catalog(),
                        original.catalog()
                    ));
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    fn known_geometry_cover_excludes_external_holes_but_keeps_point_members() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((0 0,1 0,1 1,0 1,0 0),(10 10,11 10,11 11,10 11,10 10)),\
             POINT(-2 0.5))",
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "known geometry source cover"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = original else {
            unreachable!()
        };
        let selected =
            CellSelection::overlay(source.row_support(), crate::geometry::OverlayOp::Union);
        let Some(cover) = closed_cartesian_support(&source, &selected).unwrap() else {
            panic!("the original bounded native union has a complete source cover");
        };
        let [SourceEnvelope::Coordinates(bounds)] = cover.as_slice() else {
            unreachable!()
        };
        for point in [[-2.0, 0.5], [0.0, 0.0], [1.0, 1.0]] {
            assert!(bounds.minx() <= point[0] && point[0] <= bounds.maxx());
            assert!(bounds.miny() <= point[1] && point[1] <= bounds.maxy());
        }
        assert!(
            bounds.maxx() < 2.0 && bounds.maxy() < 2.0,
            "an outward arithmetic collar cannot restore the external 10/11 hole"
        );
        assert!(bounds.minx() > -3.0 && bounds.miny() > -1.0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
    fn admitted_geometry_still_partitions_its_independent_grid_field_interest() {
        use std::ffi::CString;

        use pyo3::prelude::*;
        use pyo3::types::PyTuple;

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let code = CString::new(format!(
                "{}\n{}",
                include_str!("../../../../crs/transformer/request/grid_fixture.py"),
                include_str!("../../../../crs/space_transform/stages/subdivision/child_fields.py"),
            ))
            .unwrap();
            let module =
                PyModule::from_code(py, &code, c"<known-field-grid>", c"known_field_grid").unwrap();
            let fixture = module
                .getattr("child_grid")
                .unwrap()
                .call1((module.getattr("_page").unwrap(), "jump"))
                .unwrap()
                .cast_into::<PyTuple>()
                .unwrap();
            let _owner = fixture.get_item(0).unwrap();
            let path: String = fixture.get_item(1).unwrap().extract().unwrap();
            let source_space = Space::planar(Frame::Crs(
                format!("+proj=longlat +ellps=WGS84 +nadgrids={path} +type=crs").into(),
            ));
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let transform = SpaceShapeTransform::new(
                &source_space,
                target,
                TransformOptions::default(),
                None,
                false,
            )
            .unwrap();
            let shape = crate::io::parse_wkt(
                "POLYGON Z(\
                 (-0.5 0.1 11,-0.25 0.1 11,-0.25 0.4 11,-0.5 0.4 11,-0.5 0.1 11),\
                 (-0.1 0.1 23,0.5 0.1 23,0.5 0.4 23,-0.1 0.4 23,-0.1 0.1 23))",
            )
            .unwrap();
            let retained = transform.retain_source(&shape).unwrap();
            let super::super::super::CanonicalRegion::Planar(source) = retained.original().unwrap()
            else {
                unreachable!()
            };
            transform
                .coordinates
                .with_request(|held| {
                    let selected = super::super::select_planar_source(
                        std::sync::Arc::clone(source),
                        CoordinateAxes::XYZ,
                        held,
                        super::super::super::FieldDemand::GridEligibility,
                    )?;
                    let super::super::super::SelectedRegionSource::Planar(seed) = selected else {
                        unreachable!()
                    };
                    assert!(
                        !seed.recipients.fields.is_empty(),
                        "the external original hole has independent eligibility demand"
                    );
                    let super::super::RequestedAdmission::Deferred(obligations) = seed.admission
                    else {
                        unreachable!()
                    };
                    let geometry = obligations
                        .try_regular(&seed.complex, &seed.layout, held)?
                        .expect("the occupied shell is wholly on the regular parent reader");
                    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(
                        held.source_domain(),
                        None,
                    );
                    let admission = super::super::admit_requested(
                        super::super::RequestedAdmission::Known(geometry),
                        super::super::RegionAdmissionInput {
                            source: &seed.complex,
                            layout: &seed.layout,
                            reference: &seed.reference,
                            fields: Some(&seed.recipients.fields),
                        },
                        held,
                        &RequestedImage::Whole,
                        super::super::super::RegionGeometry::operation(held, None),
                        &context,
                        transform.precision()?,
                        &mut ExpansionBudget::new("MVT", "known geometry independent fields"),
                    )?;
                    assert!(
                        matches!(admission, SourceAdmission::Replace { .. }),
                        "known geometry cannot bypass its extra source-field domain/cut admission"
                    );
                    Ok(())
                })
                .unwrap();
        });
    }
}
