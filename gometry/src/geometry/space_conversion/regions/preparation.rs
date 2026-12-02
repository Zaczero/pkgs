//! Consuming boundaries between mapped proposals and ordinary literal bases.
//!
//! Source-domain admission and immutable original bindings precede this module.
//! Joint consumers may refine a proposal without first admitting it alone.
//! Ordinary conversion admits a complete base before spending optional quality
//! work or resolving fields. Every phase uses its caller's same held request and
//! cumulative account; none constructs another original source or executor.

use super::coordinates::RegionPosition;
use super::native_stage::{NativeRegionAdmission, NativeRegionPlan};
use super::source_preparation::SourcePreparation as _;
use super::{
    ConversionPrecision, GeodesicMetric, NativeStage, PreparedNativeRegion, PreparedRegion,
    RefinementGoal, RefinementProgress, RegionBase, RegionContinuation, RegionMapping, RegionPlan,
    RegionProposal, RegionSource, RequiredAdmission,
};
use crate::error::Result;
use crate::geometry::topology::MappedSampleRequest;
use crate::geometry::{ExpansionBudget, SourceArcContext};

/// Complete ordinary native publication on its current image and held setup.
///
/// Required original stations are retried before admission. Optional refinement
/// may return a still-owned base with new duties; that base goes through required
/// admission again, using the same walks, preparation and cumulative account.
/// A stalled literal construction fails the operation without partial members.
pub(in crate::geometry::space_conversion) fn finish_native_members(
    mut proposal: PreparedNativeRegion<'_, '_>,
    original: &crate::geometry::OriginalSource,
    members: &[super::super::SourceMember<'_>],
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    work: &mut ExpansionBudget,
) -> Result<Vec<crate::geometry::Shape>> {
    loop {
        let base = match admit_base(proposal, context, precision, work)? {
            RequiredAdmission::Admitted(base) => base,
            RequiredAdmission::NeedsSource(pending) => {
                let (pending, progress) =
                    pending.retry_original_geometry(original, context, precision, work)?;
                if !progress.advanced() {
                    return Err(crate::geometry::GeometryErrorKind::UnrepresentableOutput {
                        operation: "to_space",
                        detail: ": required original stations could not be placed on the current source image"
                            .into(),
                    }
                    .into());
                }
                proposal = pending;
                continue;
            },
            RequiredAdmission::NeedsConstruction(_) => {
                return Err(crate::geometry::GeometryErrorKind::UnrepresentableOutput {
                    operation: "to_space",
                    detail:
                        ": source-directed refinement could not construct a valid literal image"
                            .into(),
                }
                .into());
            },
        };
        match super::map_members(base, members, context, precision, work)? {
            RequiredAdmission::Admitted(images) => return Ok(images),
            RequiredAdmission::NeedsSource(pending) => proposal = pending,
            RequiredAdmission::NeedsConstruction(_) => {
                return Err(crate::geometry::GeometryErrorKind::UnrepresentableOutput {
                    operation: "to_space",
                    detail: ": required literal construction remains unresolved after positional rollback"
                        .into(),
                }
                .into());
            },
        }
    }
}

/// Retry source-issued locations without rebuilding native preparation or walks.
pub(super) fn retry_native_source<'pass, 'request, C>(
    plan: NativeRegionPlan<'pass, 'request, C>,
    original: &crate::geometry::OriginalSource,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    work: &mut ExpansionBudget,
) -> Result<(NativeRegionPlan<'pass, 'request, C>, RefinementProgress)>
where
    C: RegionSource,
{
    let RegionPlan {
        assignment,
        phase: NativeStage { state, preparation },
    } = plan;
    let addresses = assignment
        .image
        .original_intents
        .pending_addresses()
        .to_vec();
    let (assignment, (walks, progress)) = assignment.with_mapping(
        preparation.geometry(),
        context,
        precision,
        work,
        |mapped, layout, reference, _| {
            let progress = mapped.insert_original_geometry(original, &addresses)?;
            let walks = if progress.geometry_changed() {
                mapped.output_walks(layout, reference.reverse_native())?
            } else {
                state.walks
            };
            Ok((walks, progress))
        },
    )?;
    Ok((
        assignment.with_phase(NativeStage {
            state: RegionProposal { walks },
            preparation,
        }),
        progress,
    ))
}

/// Admit a complete ordinary base from a source-domain-admitted mapped proposal.
///
/// No field rows resolve here. A rejected candidate refines the same original
/// samplers; exhaustion cannot manufacture an admitted Shape.
/// `work` is the cumulative account used for any earlier proposal refinement.
pub(in crate::geometry::space_conversion) fn admit_base<'pass, 'request>(
    proposal: PreparedNativeRegion<'pass, 'request>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    work: &mut ExpansionBudget,
) -> Result<
    RequiredAdmission<
        PreparedNativeRegion<'pass, 'request, RegionBase>,
        PreparedNativeRegion<'pass, 'request, RegionProposal>,
    >,
> {
    macro_rules! admit {
        ($plan:expr, $variant:ident) => {
            admit_native($plan, context, precision, work).map(|result| {
                result
                    .map_admitted(PreparedRegion::$variant)
                    .map_pending(PreparedRegion::$variant)
            })
        };
    }
    match proposal {
        PreparedRegion::Sites(plan) => plan.admit(work).map(|result| {
            result
                .map_admitted(PreparedRegion::Sites)
                .map_pending(PreparedRegion::Sites)
        }),
        PreparedRegion::Planar(plan) => admit!(plan, Planar),
        PreparedRegion::PlanarView(plan) => admit!(plan, PlanarView),
        PreparedRegion::PlanarWindow(plan) => admit!(plan, PlanarWindow),
        PreparedRegion::ChartWindow(plan) => admit!(plan, ChartWindow),
        PreparedRegion::SphericalWindow(plan) => admit!(plan, SphericalWindow),
        PreparedRegion::PlanarQuotient(plan) => admit!(plan, PlanarQuotient),
        PreparedRegion::Chart(plan) => admit!(plan, Chart),
        PreparedRegion::ChartCut(plan) => admit!(plan, ChartCut),
        PreparedRegion::Spherical(plan) => admit!(plan, Spherical),
        PreparedRegion::SphericalAtlas(plan) => admit!(plan, SphericalAtlas),
    }
}

fn admit_native<'pass, 'request, C: RegionSource>(
    plan: NativeRegionPlan<'pass, 'request, C>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    work: &mut ExpansionBudget,
) -> Result<
    NativeRegionAdmission<'pass, 'request, C, NativeRegionPlan<'pass, 'request, C, RegionBase>>,
> {
    let RegionPlan {
        assignment,
        phase: NativeStage { state, preparation },
    } = plan;
    let (assignment, result) = assignment.with_mapping(
        preparation.geometry(),
        context,
        precision,
        work,
        |mapped, layout, reference, admission| {
            mapped.qualify_prepared(
                layout,
                reference,
                admission,
                RefinementGoal::Topology,
                state.walks,
            )
        },
    )?;
    Ok(match result {
        RequiredAdmission::Admitted(walks) => {
            RequiredAdmission::Admitted(assignment.with_phase(NativeStage {
                state: RegionBase { walks },
                preparation,
            }))
        },
        RequiredAdmission::NeedsSource(walks) => {
            RequiredAdmission::NeedsSource(assignment.with_phase(NativeStage {
                state: RegionProposal { walks },
                preparation,
            }))
        },
        RequiredAdmission::NeedsConstruction(walks) => {
            RequiredAdmission::NeedsConstruction(assignment.with_phase(NativeStage {
                state: RegionProposal { walks },
                preparation,
            }))
        },
    })
}

/// Refine a proposal for joint native admission without a standalone-base gate.
///
/// Requests address this same proposal's chord order. Progress distinguishes
/// source primitive subdivision from coordinate insertion; it does not imply
/// validity, disjointness or unsupported input.
/// Unresolved intervals remain with the caller's domain/comparison controller,
/// including when no further binary64 sampling parameter was retained.
/// The caller supplies the enclosing held request and cumulative staged account.
pub(super) fn refine_proposal<G: RegionMapping<Error = crate::error::Error>>(
    proposal: PreparedRegion<RegionProposal, G::Position>,
    geometry: G,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    requests: Vec<MappedSampleRequest<<G::Position as RegionPosition>::Hint>>,
    work: &mut ExpansionBudget,
) -> Result<(
    PreparedRegion<RegionProposal, G::Position>,
    RefinementProgress,
)> {
    macro_rules! refine {
        ($plan:expr, $variant:ident) => {{
            let (plan, advanced) =
                refine_image($plan, geometry, context, precision, requests, work)?;
            Ok((PreparedRegion::$variant(plan), advanced))
        }};
    }
    match proposal {
        PreparedRegion::Sites(plan) => {
            Ok((PreparedRegion::Sites(plan), RefinementProgress::default()))
        },
        PreparedRegion::Planar(plan) => refine!(plan, Planar),
        PreparedRegion::PlanarView(plan) => refine!(plan, PlanarView),
        PreparedRegion::PlanarWindow(plan) => refine!(plan, PlanarWindow),
        PreparedRegion::ChartWindow(plan) => refine!(plan, ChartWindow),
        PreparedRegion::SphericalWindow(plan) => refine!(plan, SphericalWindow),
        PreparedRegion::PlanarQuotient(plan) => refine!(plan, PlanarQuotient),
        PreparedRegion::Chart(plan) => refine!(plan, Chart),
        PreparedRegion::ChartCut(plan) => refine!(plan, ChartCut),
        PreparedRegion::Spherical(plan) => refine!(plan, Spherical),
        PreparedRegion::SphericalAtlas(plan) => refine!(plan, SphericalAtlas),
    }
}

fn refine_image<C: RegionSource, G: RegionMapping<Error = crate::error::Error>>(
    plan: RegionPlan<C, RegionProposal, G::Position>,
    geometry: G,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    requests: Vec<MappedSampleRequest<<G::Position as RegionPosition>::Hint>>,
    work: &mut ExpansionBudget,
) -> Result<RegionContinuation<C, G::Position, RefinementProgress>> {
    let RegionPlan { assignment, phase } = plan;
    let (assignment, (walks, advanced)) = assignment.with_mapping(
        geometry,
        context,
        precision,
        work,
        |mapped, layout, reference, _| {
            let intervals = mapped.assignment(reference)?.intervals;
            let advanced = mapped.refine(requests, &intervals, RefinementGoal::Topology)?;
            let walks = if advanced.geometry_changed() {
                mapped.output_walks(layout, reference.reverse_native())?
            } else {
                phase.walks
            };
            Ok((walks, advanced))
        },
    )?;
    Ok((assignment.with_phase(RegionProposal { walks }), advanced))
}

#[cfg(test)]
mod tests {
    use super::super::FieldDemand;
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::Point;
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::SpaceShapeTransform;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
    fn proposal_survives_a_standalone_unrepresentable_target_embedding() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 \
             +x_0=1e20 +y_0=1e20 +datum=WGS84 +units=m +type=crs",
        )));
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(1.0),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("POLYGON((1 1,2 1,2 2,1 2,1 1))").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let original = retained.original().unwrap().clone();
        let mut work = ExpansionBudget::new("to_space", "generated records");
        let context = SourceArcContext::cartesian();
        transform
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    assert!(coordinates.fixed_plane_map()?.is_some());
                    let selected = super::super::select_region_source(
                        input.axes(),
                        original.clone(),
                        coordinates,
                        FieldDemand::NodeAttributes,
                        &context,
                        transform.precision()?,
                        &super::super::super::RequestedImage::Whole,
                        &mut work,
                    )?;
                    let (proposal, preparation) = selected.prepare_with::<
                        super::super::source_preparation::NativePreparation<'_, '_>,
                    >(
                        &context,
                        transform.precision()?,
                        &super::super::super::RequestedImage::Whole,
                        &mut work,
                    )?;
                    let PreparedRegion::Planar(plan) = &proposal else {
                        panic!("the actual regular composed plane map owns this proposal");
                    };
                    assert!(matches!(
                        plan.assignment.admission,
                        super::super::TargetAdmission::RegionalPlane { .. }
                    ));
                    assert!(plan.assignment.image.points().len() >= 4);
                    assert!(plan.assignment.image.points().iter().all(|point| {
                        [point.x, point.y]
                            .into_iter()
                            .all(|axis| crate::geometry::same_topological_coordinate(axis, 1e20))
                    }));
                    // Joint consumers must receive the source-linked image even
                    // when all distinct boundary sites have the same target double.
                    let (proposal, advanced) = refine_proposal(
                        proposal,
                        preparation.geometry(),
                        &context,
                        transform.precision()?,
                        vec![MappedSampleRequest::Curve {
                            edge: 0,
                            near: Point::new_raw_xy(1e20, 1e20),
                        }],
                        &mut work,
                    )?;
                    assert!(
                        !advanced.advanced(),
                        "constant rounded observations cannot refine the chord"
                    );
                    drop(proposal);
                    drop(preparation);
                    // Standalone admission independently prepares the same
                    // original owner and retains its unresolved literal image.
                    let proposal = super::super::prepare_region(
                        input.axes(),
                        original.clone(),
                        coordinates,
                        &context,
                        transform.precision()?,
                        &super::super::super::RequestedImage::Whole,
                        FieldDemand::NodeAttributes,
                        &mut work,
                    )?;
                    let pending =
                        match admit_base(proposal, &context, transform.precision()?, &mut work)? {
                            RequiredAdmission::NeedsConstruction(pending) => pending,
                            RequiredAdmission::Admitted(_) | RequiredAdmission::NeedsSource(_) => {
                                panic!("the collapsed literal image still requires construction")
                            },
                        };
                    let charged = work.used();
                    let pending =
                        match admit_base(pending, &context, transform.precision()?, &mut work)? {
                            RequiredAdmission::NeedsConstruction(pending) => pending,
                            RequiredAdmission::Admitted(_) | RequiredAdmission::NeedsSource(_) => {
                                panic!("an unchanged image cannot discharge its construction duty")
                            },
                        };
                    assert_eq!(
                        work.used(),
                        charged,
                        "required continuation never charges the same initial image twice",
                    );
                    let error = finish_native_members(
                        pending,
                        &original,
                        &super::super::super::source_members(&input)?,
                        &context,
                        transform.precision()?,
                        &mut work,
                    )
                    .expect_err("ordinary publication cannot publish the unresolved image");
                    assert!(matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. },
                        )
                    ));
                    assert_eq!(work.used(), charged);
                    Ok(())
                })
            })
            .unwrap();
    }
}
