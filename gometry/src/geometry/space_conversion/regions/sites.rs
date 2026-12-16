//! Zero-dimensional selected support without an artificial areal reference.
//!
//! The original Cartesian construction supplies selected sites and per-recipient
//! records. Only those sites execute the held coordinate operation. Collapsed
//! curves retain their endpoint contributions; cancelled areal carriers do not
//! project unselected coordinates or commission global computational guards.

use super::source_preparation::{NativePreparation, SourcePreparation as _};
use super::{
    GeodesicMetric, NativeStage, PlanarSource, RecipientKind, Recipients, RegionBase,
    RegionProposal, RegionSource as _, RegionWalks, SpaceCoordinateRequest, output, publication,
    resolve_records,
};
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::RequestRowInput;
use crate::geometry::{CoordinateAxes, ExpansionBudget, Point, Shape, SourceArcContext};

/// One staged point assignment retaining its representation and original record authority.
pub(in crate::geometry::space_conversion) struct SitePlan<Stage, Position = Point> {
    source: PlanarSource,
    live: Vec<u32>,
    points: Vec<Position>,
    requests: Vec<RequestRowInput>,
    /// Sparse immutable original node intent, with no field or coordinate credit.
    original_intents: super::source_location::OriginalGeometryIntents,
    /// One native-prefix charge, retained across source-binding retries.
    initial_publication_charged: bool,
    recipients: Recipients,
    phase: Stage,
}

impl<Stage, Position> SitePlan<Stage, Position> {
    /// Retry current required original-node bindings without executing coordinates.
    pub(super) fn retry_original_geometry(
        &mut self,
        original: &crate::geometry::OriginalSource,
    ) -> Result<super::RefinementProgress> {
        let addresses = self.original_intents.pending_addresses().to_vec();
        match self.insert_original_geometry(original, &addresses)? {
            super::source_location::SourceCutAdmission::Admitted(progress)
            | super::source_location::SourceCutAdmission::NeedsProjection(progress)
            | super::source_location::SourceCutAdmission::NeedsConstruction(progress) => {
                Ok(progress)
            },
        }
    }

    /// Point-coordinate checks cannot discharge incomplete original intent.
    pub(super) fn construction_status<C>(&self) -> super::construction::CandidateCheck<C> {
        if self.original_intents.has_pending() {
            super::construction::ConstructionCheck::NeedsSource
        } else {
            super::construction::ConstructionCheck::Admitted(
                super::construction::CheckedConstruction::unchanged_points(),
            )
        }
    }
}

/// Decline sources with selected positive-dimensional native cells.
///
/// This is a geometry-dimension dispatch, not domain admission from point
/// samples. All surviving support in the admitted branch is zero dimensional.
pub(super) fn prepare<'pass, 'request>(
    source: PlanarSource,
    axes: CoordinateAxes,
    coordinates: &'pass SpaceCoordinateRequest<'request>,
    field_demand: super::FieldDemand,
    precision: &'pass super::super::ConversionPrecision,
) -> Result<Option<SitePlan<NativeStage<'pass, 'request, RegionProposal>>>> {
    // A point-only fill can still have independent original polygon linework.
    // Grid eligibility keeps that demand on the common source mapper.
    if field_demand == super::FieldDemand::GridEligibility && !source.sources().polygons.is_empty()
    {
        return Ok(None);
    }
    let support = source.row_support();
    if (0..source.face_count()).any(|face| support.any_face(face as u32))
        || (0..source.span_count()).any(|span| support.any_span(span))
    {
        return Ok(None);
    }
    let live = (0..source.node_count())
        .filter(|&node| support.any_node(node))
        .map(|node| node as u32)
        .collect::<Vec<_>>();
    let requests = source.request_nodes(&live, axes)?;
    let recipients = Recipients::build(
        &source,
        &live,
        &requests,
        None,
        coordinates.source_coordinate_sheet(),
        field_demand,
    )?;
    let node_index = |node: u32| {
        live.binary_search(&node)
            .expect("a selected site belongs to the staged source support")
    };
    let mut records = Vec::new();
    for recipient in &recipients.rows {
        if recipient.kind != RecipientKind::Points {
            records.extend(recipient.layout.points.iter().copied().map(node_index));
        }
    }
    records.extend(recipients.points.iter().flatten().copied().map(node_index));
    let preparation = NativePreparation::for_source(&source, coordinates, precision)?;
    let positioning = std::cell::Cell::new(super::PositioningQuality::default());
    let points = super::map_sites_with_geometry(
        &source,
        &live,
        preparation.geometry(),
        precision,
        &positioning,
    )?;
    Ok(Some(SitePlan {
        source,
        live,
        points,
        requests,
        original_intents: super::source_location::OriginalGeometryIntents::default(),
        initial_publication_charged: false,
        recipients,
        phase: NativeStage {
            state: RegionProposal {
                walks: RegionWalks {
                    rings: Vec::new(),
                    lines: Vec::new(),
                    points: records,
                },
            },
            preparation,
        },
    }))
}

impl<Stage, Position> SitePlan<Stage, Position> {
    /// The same original construction that owns these native site IDs.
    pub(super) const fn original(&self) -> &PlanarSource {
        &self.source
    }

    /// Current genuine node/port observations, without resuming execution.
    pub(super) fn coordinate_positions(
        &self,
    ) -> impl ExactSizeIterator<Item = (usize, u32, &Position)> + '_ {
        self.live
            .iter()
            .copied()
            .zip(&self.points)
            .enumerate()
            .map(|(port, (node, point))| (port, node, point))
    }

    /// Verbatim evaluator intent attached to this genuine current node.
    pub(super) fn original_node_intents(
        &self,
        node: u32,
    ) -> impl Iterator<Item = &super::source_location::OriginalGeometryLocation> {
        self.original_intents.node_addresses(node)
    }

    /// Attach immutable intent to existing sites without another observation.
    pub(super) fn insert_original_geometry(
        &mut self,
        original: &crate::geometry::OriginalSource,
        addresses: &[super::source_location::OriginalGeometryLocation],
    ) -> Result<super::source_location::SourceCutAdmission> {
        super::source_location::insert_site_geometry(
            &self.source,
            &self.live,
            &mut self.original_intents,
            original,
            addresses,
        )
    }

    /// Recover only immutable intent; current site indices remain local.
    #[cfg(test)]
    pub(super) fn original_samples(
        &self,
        original: &crate::geometry::OriginalSource,
    ) -> Result<super::source_location::OriginalSampleSet> {
        self.original_intents.site_samples(&self.source, original)
    }
}

impl<'pass, 'request> SitePlan<NativeStage<'pass, 'request, RegionProposal>> {
    /// Account for the complete point base before ordinary publication.
    ///
    /// Each site is an actual finite point execution, so there is no areal
    /// embedding to reconstruct or a computational outside to project.
    pub(super) fn admit(
        mut self,
        budget: &mut ExpansionBudget,
    ) -> Result<super::RequiredAdmission<SitePlan<NativeStage<'pass, 'request, RegionBase>>, Self>>
    {
        if self.original_intents.has_pending() {
            return Ok(super::RequiredAdmission::NeedsSource(self));
        }
        if !self.initial_publication_charged {
            publication::InitialPublication::new(
                &self.source,
                &self.live,
                &self.requests,
                &(0..self.live.len()).collect::<Vec<_>>(),
            )
            .charge((&self.phase.state.walks).into(), None, budget)?;
            self.initial_publication_charged = true;
        }
        Ok(super::RequiredAdmission::Admitted(SitePlan {
            source: self.source,
            live: self.live,
            points: self.points,
            requests: self.requests,
            original_intents: self.original_intents,
            initial_publication_charged: self.initial_publication_charged,
            recipients: self.recipients,
            phase: NativeStage {
                state: RegionBase {
                    walks: self.phase.state.walks,
                },
                preparation: self.phase.preparation,
            },
        }))
    }
}

impl SitePlan<NativeStage<'_, '_, RegionBase>> {
    /// Scope and resolve records only after the complete point base was admitted.
    pub(super) fn map_members(
        self,
        members: &[super::super::SourceMember<'_>],
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<Vec<Shape>> {
        let catalog = self.source.source_catalog();
        let NativeStage { state, preparation } = self.phase;
        drop(state);
        let coordinates = preparation.coordinate_request();
        debug_assert_eq!(members.len(), self.recipients.rows.len());
        let point_rows = self.recipients.point_roots_by_row(catalog);
        let index = |node: u32| {
            self.live
                .binary_search(&node)
                .expect("a recipient's source site has a staged coordinate")
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "planned points and requests share the staged live-site order returned by index"
        )]
        let point_at = |index: usize| self.points[index];
        #[expect(
            clippy::indexing_slicing,
            reason = "planned points and requests share the staged live-site order returned by index"
        )]
        let requests_at = |index: usize| &self.requests[index].requests;
        let mut fields = output::FieldRows::new(self.live.len());
        let mut pending = Vec::with_capacity(members.len());
        for ((row, member), point_roots) in members.iter().enumerate().zip(point_rows) {
            match member {
                super::super::SourceMember::Point(_) | super::super::SourceMember::Points(_) => {
                    pending.push(output::point_member(
                        member,
                        &point_roots,
                        catalog,
                        coordinates,
                        |point| {
                            self.recipients
                                .point_image(point)
                                .map(|node| point_at(index(node)))
                        },
                        &mut fields,
                    )?);
                },
                super::super::SourceMember::Line(_) | super::super::SourceMember::Polygon(_) => {
                    let parts = self
                        .recipients
                        .row(row)
                        .layout
                        .points
                        .iter()
                        .map(|&node| -> Result<output::Part> {
                            let index = index(node);
                            let mut samples = Vec::new();
                            self.source.visit_node_field_sources(
                                node,
                                requests_at(index),
                                |request, location| {
                                    samples.push(output::FieldSample {
                                        request: request.clone(),
                                        location,
                                    });
                                    Ok(())
                                },
                            )?;
                            Ok(output::Part::Point(fields.member_port(
                                row,
                                member.axes(),
                                point_at(index),
                                index,
                                samples,
                                catalog,
                            )))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    pending.push(output::Member::Parts {
                        kind: member.kind(),
                        axes: member.axes(),
                        parts,
                    });
                },
            }
        }
        let (requests, inputs) = fields.into_rows();
        drop((self.live, self.points, self.requests, self.recipients));
        let values = resolve_records(catalog, &requests, &inputs, coordinates, context)?;
        pending
            .into_iter()
            .map(|member| {
                coordinates.admit_shape_output(member.finish(&values, coordinates.target_domain())?)
            })
            .collect()
    }
}

#[cfg(test)]
mod original_intent_tests {
    use super::super::source_location::{OriginalGeometryLocation, SourceCutAdmission};
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::ordinates::RootId;
    use crate::geometry::space::Space;
    use crate::geometry::{ExactRational, OriginalSource, TopologyDomain};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn an_existing_site_keeps_original_intent_through_admission_without_resampling() {
        let mut construction = ExpansionBudget::for_input("source intent", "original");
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("POINT(1 2)").unwrap()],
            &mut construction,
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            panic!("the point retains its original planar owner");
        };
        let address = OriginalGeometryLocation::Root {
            root: RootId::try_from(0_usize).unwrap(),
            parameter: ExactRational::zero(),
        };
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        operation.with_request(|coordinates| {
            let precision = super::super::super::ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            };
            let mut plan = prepare(
                std::sync::Arc::clone(source), CoordinateAxes::XY, coordinates,
                super::super::FieldDemand::NodeAttributes, &precision,
            )?.expect("the real isolated source point takes the existing Sites fast path");
            let observed = plan.points.clone();
            assert!(matches!(plan.insert_original_geometry(&original, std::slice::from_ref(&address))?,
                SourceCutAdmission::Admitted(progress) if progress.advanced() && !progress.geometry_changed()));
            assert_eq!(plan.points, observed);
            assert!(matches!(plan.insert_original_geometry(&original, std::slice::from_ref(&address))?,
                SourceCutAdmission::Admitted(progress) if !progress.advanced()));
            assert_eq!(plan.original_samples(&original)?.locations.as_slice(), std::slice::from_ref(&address));
            let mut budget = ExpansionBudget::new("source intent", "records");
            let admitted = plan.admit(&mut budget)?
                .expect_admitted("the source-owned isolated point must admit");
            assert_eq!(admitted.original_samples(&original)?.locations.as_slice(), std::slice::from_ref(&address));
            Ok(())
        }).unwrap();
    }
}
