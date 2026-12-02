//! Source-feedback staging for one direct original-group comparison.
//!
//! A pass owns the contact/shared-station event namespace and reconstructs every
//! observation after source sampling advances. Its consumer stays inside the same
//! held coordinate request. Native drawings and station agreement remain
//! proposals for complete source-interval and original-global admission.

use std::ops::ControlFlow;

use super::super::source_location::SourceCutAdmission;
use super::super::{RefinementProgress, RegionMapping as _, SpanSampling};
use super::admission::PairInspection;
use super::contacts::{self, ContactEvent, ContactObservations};
use super::input::CoverageGroup;
use super::interfaces::OriginalPairRelations;
use super::joint::{
    CarrierCuts, InputRefinement, IntervalOrigin, JointBuild, JointDrawing, JointProbeOutcome,
};
use super::neighborhoods::{CarrierNeighborhoods, IntervalNeighborhoods, NeighborhoodIndex};
use super::position::{ProjectionImage, ProjectionPosition};
use super::projection::{
    self, ComparisonChord, ComparisonProjection, ComparisonSite, NativeInputGeometry,
    OriginalPointLocations, ProjectionCorrection,
};
use super::relation::{PairFeedback, PairSeed, PairSide, PairSupport, PairSupportAttempt};
use super::shared::{self, SharedInterval, SharedObservations};
use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::graph::support::{BoundaryConflict, RowSupport};
use crate::geometry::graph::{ArealLayout, CellTopology, forward_dart};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::RequestedImage;
use crate::geometry::topology::{ExactChartPoint, MappedSampleRequest};
use crate::geometry::{
    ExactRational, GeometryErrorKind, OriginalSource, Point, SourceEnvelope, TopologyDomain,
};

/// A comparison pass tied to the source proposal used by all its chord indices.
///
/// This borrow prevents a native drawing or its temporary feedback from becoming
/// a persistent interface independently of its admitted source view. A consumer
/// may retain original references only after completing source admission.
pub(super) struct PairProposal<
    'image,
    'pass,
    'request,
    'coordinate,
    Position: ProjectionPosition = Point,
> {
    /// Immutable original carrier namespace, including connected face identity.
    pub(super) carrier: &'image CoverageGroup,
    /// Immutable foreign evaluator/ancestry authority, independent of the view.
    pub(super) foreign: &'image CoverageGroup,
    pub(super) source: &'image ProjectionImage<'pass, 'request, Position>,
    pub(super) chords: &'image [ComparisonChord],
    /// Genuine selected point inputs, independent of current span/chord count.
    pub(super) sites: &'image [ComparisonSite],
    /// Complete forward interaction work in the original carrier's own frame.
    /// This scope is not reverse-branch completeness or a rendering viewport.
    pub(super) requested_image: &'image RequestedImage,
    /// Complete actual held affine law for the original foreign support, when
    /// its Source-owned cover and both Chart sheets admit one.
    pub(super) chart_affine: Option<&'image crate::crs::CoordinateChartAffine<'image, 'coordinate>>,
    /// Result of the consumer's preceding source-correction request, if any.
    /// No retired chord indices or interval evidence survive that correction.
    /// A correction without changed mapped geometry leaves this drawing
    /// unchanged even if it retained cut nominations. A consumer may choose
    /// another source action, but must not replay the same stationary request.
    /// Further foreign-source changes retire this report.
    pub(super) consumer_progress: Option<&'image RefinementProgress>,
    pub(super) native: PairNative<'image, Position>,
}

/// Native construction progress, separate from complete-interval authority.
pub(super) enum PairNative<'image, Position: ProjectionPosition = Point> {
    /// Source placement remains unresolved after the owning action stalled.
    NeedsProjection,
    /// Source-signature construction remains unresolved after its action stalled.
    NeedsConstruction,
    /// Named native feedback was applied to its owner without changing it.
    Refine,
    /// All ports were reconstructed together against this same proposal.
    Observed {
        drawing: &'image JointDrawing,
        /// Uniform occupancy established by the unchanged ORIGINAL carrier.
        /// This does not project a foreign Full state onto the target domain.
        #[cfg(test)]
        carrier_seed: Option<PairSeed>,
        /// Current admitted comparison view has no open foreign support.
        /// Original Full state alone never supplies a target background here.
        #[cfg(test)]
        foreign_seed: Option<PairSeed>,
        /// Composition of represented cells, not original-global acceptance.
        /// Missing source seeds and unresolved native conflicts remain explicit.
        represented_support: &'image PairSupportAttempt,
        contacts: &'image [ContactEvent],
        outcomes: &'image [JointProbeOutcome],
        /// Pair-local exact identities and candidates still requiring complete
        /// interval admission; station agreement alone cannot qualify geometry.
        shared: &'image [SharedInterval],
        /// Original carrier order/support feedback still owed by the source owner.
        carrier_refinement: &'image [InputRefinement],
        /// Complete-image possible interactions and unresolved source covers.
        /// These nominate work; neither box intersection nor unavailable bounds
        /// supplies a common-interface or disjointness conclusion.
        neighborhoods: &'image IntervalNeighborhoods<'image, Position>,
        /// Same original-boundary preparation for independent source-query descent.
        /// None means the exact input path never demanded this preparation.
        neighborhood_index: Option<NeighborhoodIndex<'image>>,
        /// Unresolved source-order and native-contact work from this exact
        /// final drawing after sample insertion stalled. Native support-conflict
        /// requests are included too. Coarse neighborhood nominations remain
        /// separately owned by `neighborhoods`.
        foreign_refinement: &'image [MappedSampleRequest<Position::Hint>],
    },
}

/// Cover the complete selected Chart original using its own opened-sheet owner.
fn original_chart_cover(source: &OriginalSource) -> Result<Option<crate::geometry::Bounds>> {
    if !matches!(source, OriginalSource::Chart(_)) {
        return Ok(None);
    }
    let mut cover: Option<crate::geometry::Bounds> = None;
    for envelope in source.support_envelopes()? {
        let SourceEnvelope::Coordinates(bounds) = envelope else {
            return Ok(None);
        };
        cover = Some(cover.map_or(bounds, |previous| {
            crate::geometry::Bounds::new_raw(
                previous.minx().min(bounds.minx()),
                previous.miny().min(bounds.miny()),
                previous.maxx().max(bounds.maxx()),
                previous.maxy().max(bounds.maxy()),
            )
        }));
    }
    Ok(cover)
}

/// Complete Chart host ancestry must cover each original changing interface.
fn chart_hosts_complete(
    group: &CoverageGroup,
    hosts: &[super::interfaces::OriginalHostGerm],
) -> Result<bool> {
    use super::super::source_location::OriginalGeometryLocation;
    for interface in &group.geometry.interfaces {
        let mut ranges = Vec::new();
        for host in hosts {
            if let [
                OriginalGeometryLocation::NativeSpan {
                    span: a,
                    parameter: first,
                },
                OriginalGeometryLocation::NativeSpan {
                    span: b,
                    parameter: last,
                },
            ] = &host.foreign
                && *a == interface.span
                && *b == interface.span
            {
                ranges.push(if first.try_cmp(last)?.is_le() {
                    [first.clone(), last.clone()]
                } else {
                    [last.clone(), first.clone()]
                });
            }
        }
        try_sort_by(&mut ranges, |a, b| a[0].try_cmp(&b[0]))?;
        let mut covered = ExactRational::zero();
        for [start, end] in ranges {
            if start.try_cmp(&covered)?.is_gt() {
                return Ok(false);
            }
            if end.try_cmp(&covered)?.is_gt() {
                covered = end;
            }
        }
        if covered.try_cmp(&ExactRational::one())?.is_lt() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Read the actual directed native ports without selecting another node spelling.
fn directed_fragment_points(
    points: [super::joint::JointPosition; 2],
    chart: bool,
) -> Option<[[ExactRational; 2]; 2]> {
    let point = |point| match point {
        super::joint::JointPosition::Planar(point) if !chart => Some(point),
        super::joint::JointPosition::Chart(mut ports) if chart && ports.len() == 1 => {
            let port = ports.pop()?;
            Some([port.x, port.y])
        },
        super::joint::JointPosition::Planar(_)
        | super::joint::JointPosition::Chart(_)
        | super::joint::JointPosition::Spherical { .. } => None,
    };
    let [first, last] = points.map(point);
    Some([first?, last?])
}

impl<Position: ProjectionPosition> PairProposal<'_, '_, '_, '_, Position> {
    /// Chord issued by this comparison's admitted foreign-input bank.
    #[expect(
        clippy::indexing_slicing,
        reason = "native comparison reports name this exact proposal's chord census"
    )]
    const fn chord_at(&self, chord: usize) -> &ComparisonChord {
        &self.chords[chord]
    }

    /// Independent site issued by the same proposal's genuine point bank.
    #[expect(
        clippy::indexing_slicing,
        reason = "native comparison reports keep site IDs distinct from chord ordinals"
    )]
    const fn site_at(&self, site: usize) -> &ComparisonSite {
        &self.sites[site]
    }

    /// Exact current-plane support for complete affine inputs or an empty view.
    ///
    /// This qualifies the represented open-face relation in this proposal's
    /// explicit forward interaction scope. Original stored-vertex matching,
    /// reverse-branch completeness and persistent interface admission remain
    /// separate. Native/raw samples and uncertain source approaches cannot
    /// acquire this result merely by agreeing at the retained stations.
    pub(super) fn exact_support(&self) -> Option<&PairSupport> {
        if !matches!(
            self.source.geometry().target_domain(),
            TopologyDomain::Cartesian
        ) || !self.source.source_has_native_positioning()
            || (self.chords.is_empty() && !self.source.source_has_no_area())
            || self.chords.iter().any(|chord| {
                !matches!(
                    chord.geometry,
                    NativeInputGeometry::Exact(_) | NativeInputGeometry::Conditioned { .. }
                )
            })
            || self.sites.iter().any(|site| {
                !site.complete()
                    || !matches!(
                        site.geometry,
                        NativeInputGeometry::Exact(_) | NativeInputGeometry::Conditioned { .. }
                    )
            })
        {
            return None;
        }
        let PairNative::Observed {
            represented_support,
            outcomes,
            ..
        } = &self.native
        else {
            return None;
        };
        if outcomes
            .iter()
            .any(|outcome| !matches!(outcome, JointProbeOutcome::Common { .. }))
        {
            return None;
        }
        let PairSupportAttempt::Admitted(support) = represented_support else {
            return None;
        };
        Some(support)
    }

    /// Check original stored-node matching after exact Cartesian correspondence.
    ///
    /// Original coverage capture admits polygon-local validity and same-group
    /// matching before these retained carrier spans exist. Their vertices are
    /// original input-owned sites; temporary CarrierCuts retain fractions in the
    /// unchanged original span, so an inserted comparison cut cannot pass here.
    /// Foreign zero/one parameters identify original edge endpoints only under
    /// exact_support's whole Cartesian lineage. This geometry check creates no
    /// field request and grants no endpoint preference to a numerical inverse.
    pub(super) fn exact_vertex_matching(&self) -> Option<bool> {
        self.exact_support()?;
        let PairNative::Observed { contacts, .. } = &self.native else {
            return None;
        };
        Some(contacts.iter().all(|event| {
            let carrier_stored = event
                .carrier
                .iter()
                .any(|point| point.parameter.is_zero() || point.parameter.is_one());
            let foreign_stored = event
                .foreign
                .iter()
                .flat_map(OriginalPointLocations::original_locations)
                .any(|point| {
                    matches!(point,
                    super::super::source_location::OriginalGeometryLocation::Root { parameter, .. }
                    if parameter.is_zero() || parameter.is_one())
                });
            carrier_stored == foreign_stored
        }))
    }

    /// Retain admitted exact pair relationships while the actual request is held.
    ///
    /// Nonlinear or otherwise unqualified geometry returns None for the same
    /// controller's remaining source/native-working branch. Exact overlap and
    /// unmatched original stored nodes reject coverage, not merely the proposal.
    /// Successful data contains only immutable-original bindings.
    pub(super) fn retain_exact_relations(&self) -> Result<Option<OriginalPairRelations>> {
        let Some(support) = self.exact_support() else {
            return Ok(None);
        };
        if support.has_overlap() || self.exact_vertex_matching() != Some(true) {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "MVTSource",
            }
            .into());
        }
        self.retain_complete_relations(None)
    }

    /// Retain a whole identity Chart pair when every actual source input has a
    /// complete straight law and every fragment retains its complete source use.
    pub(super) fn retain_chart_relations(
        &self,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<OriginalPairRelations>> {
        if ((!coordinates.is_coordinate_identity()
            || coordinates.source_domain() != coordinates.target_domain())
            && self.chart_affine.is_none())
            || !matches!(coordinates.source_domain(), TopologyDomain::Chart(_))
            || !matches!(coordinates.target_domain(), TopologyDomain::Chart(_))
            || !matches!(self.carrier.source, OriginalSource::Chart(_))
            || !matches!(self.foreign.source, OriginalSource::Chart(_))
            || !matches!(self.requested_image, RequestedImage::Whole)
            || !self.source.source_has_native_positioning()
            || self.chords.is_empty()
            || !self.sites.is_empty()
            || self.carrier.geometry.has_full_row()
            || self.foreign.geometry.has_full_row()
        {
            return Ok(None);
        }
        let (OriginalSource::Chart(carrier), OriginalSource::Chart(foreign)) =
            (&self.carrier.source, &self.foreign.source)
        else {
            unreachable!("the pair's source models were checked above");
        };
        if !only_areal_support(carrier.as_ref(), self.carrier.source.row_support())
            || !only_areal_support(foreign.as_ref(), self.foreign.source.row_support())
        {
            return Ok(None);
        }
        for chord in self.chords {
            if chord.has_original_geometry()
                && projection::chart_straight_chord(
                    &self.source.region,
                    chord,
                    coordinates,
                    self.chart_affine,
                )?
                .is_none()
            {
                return Ok(None);
            }
        }
        let PairNative::Observed {
            drawing,
            represented_support,
            contacts,
            outcomes,
            shared,
            carrier_refinement,
            foreign_refinement,
            ..
        } = &self.native
        else {
            return Ok(None);
        };
        if !carrier_refinement.is_empty()
            || !foreign_refinement.is_empty()
            || outcomes.iter().any(|outcome| match outcome {
                JointProbeOutcome::Common { .. } => false,
                JointProbeOutcome::Distinct { event }
                | JointProbeOutcome::NeedsConstruction { event } => *event < contacts.len(),
            })
        {
            return Ok(None);
        }
        let PairSupportAttempt::Admitted(support) = represented_support else {
            return Ok(None);
        };
        if support.has_overlap() {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "MVTSource",
            }
            .into());
        }
        let (Some(carrier_records), Some(foreign_records)) = (
            self.carrier.chart_original_records()?,
            self.foreign.chart_original_records()?,
        ) else {
            return Ok(None);
        };
        let Some(hosts) = self.retain_hosts(drawing, Some(coordinates))? else {
            return Ok(None);
        };
        if !chart_hosts_complete(self.foreign, &hosts)? {
            return Ok(None);
        }
        for contact in *contacts {
            let mut carrier_stored = false;
            for point in &contact.carrier {
                let Some(stored) = self.carrier.chart_stored_point(
                    &carrier_records,
                    point.span,
                    &point.parameter,
                )?
                else {
                    return Ok(None);
                };
                carrier_stored |= stored;
            }
            let mut foreign_stored = false;
            let mut known = false;
            for location in contact
                .foreign
                .iter()
                .flat_map(OriginalPointLocations::original_locations)
            {
                if let super::super::source_location::OriginalGeometryLocation::NativeSpan {
                    span,
                    parameter,
                } = location
                {
                    known = true;
                    let Some(stored) =
                        self.foreign
                            .chart_stored_point(&foreign_records, span, &parameter)?
                    else {
                        return Ok(None);
                    };
                    foreign_stored |= stored;
                }
            }
            if !known {
                return Ok(None);
            }
            if carrier_stored != foreign_stored {
                return Err(GeometryErrorKind::InvalidCoverage {
                    operation: "MVTSource",
                }
                .into());
            }
        }
        let Some(shared) = shared
            .iter()
            .map(SharedInterval::retained)
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let Some(rotations) =
            self.exact_contact_rotations(drawing, contacts, outcomes, Some(coordinates))?
        else {
            return Ok(None);
        };
        Ok(Some(OriginalPairRelations {
            contacts: contacts.to_vec(),
            shared,
            hosts,
            rotations,
        }))
    }

    fn retain_complete_relations(
        &self,
        chart: Option<&SpaceCoordinateRequest<'_>>,
    ) -> Result<Option<OriginalPairRelations>> {
        let PairNative::Observed {
            drawing,
            contacts,
            outcomes,
            shared,
            ..
        } = &self.native
        else {
            unreachable!("exact support comes from a complete current native drawing");
        };
        let Some(shared) = shared
            .iter()
            .map(SharedInterval::retained)
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let Some(rotations) = self.exact_contact_rotations(drawing, contacts, outcomes, chart)?
        else {
            return Ok(None);
        };
        let Some(hosts) = self.retain_hosts(drawing, chart)? else {
            return Ok(None);
        };
        Ok(Some(OriginalPairRelations {
            contacts: contacts.to_vec(),
            shared,
            hosts,
            rotations,
        }))
    }

    /// Recover every directed original foreign use and its connected carrier faces.
    fn retain_hosts(
        &self,
        drawing: &JointDrawing,
        chart: Option<&SpaceCoordinateRequest<'_>>,
    ) -> Result<Option<Vec<super::interfaces::OriginalHostGerm>>> {
        let Some(germs) = drawing.foreign_hosts(self.carrier)? else {
            return Ok(None);
        };
        let mut hosts = Vec::new();
        for mut germ in germs {
            if let super::joint::ForeignInput::Curve(chord) = germ.foreign
                && !self.chord_at(chord).has_original_geometry()
            {
                continue;
            }
            let Some(points) = directed_fragment_points(germ.points, chart.is_some()) else {
                return Ok(None);
            };
            let (originals, sides) = match germ.foreign {
                super::joint::ForeignInput::Curve(chord) => {
                    let chord = self.chord_at(chord);
                    let Some(originals) = self.retained_fragment(
                        chord,
                        &points,
                        germ.endpoints,
                        germ.sampled.each_ref().map(Option::as_ref),
                        chart,
                    )?
                    else {
                        return Ok(None);
                    };
                    (originals, chord.sides)
                },
                super::joint::ForeignInput::Site(site) => {
                    let site = self.site_at(site);
                    if !site.complete() || site.originals.is_empty() {
                        return Ok(None);
                    }
                    (
                        site.originals
                            .iter()
                            .map(|recipe| [recipe.clone(), recipe.clone()])
                            .collect(),
                        super::projection::ComparisonSides::CurveOnly,
                    )
                },
            };
            let Some(faces) = sides.original_hosts(&germ.faces) else {
                return Ok(None);
            };
            germ.faces = faces;
            hosts.extend(originals.into_iter().map(|foreign| {
                super::interfaces::OriginalHostGerm {
                    foreign,
                    faces: germ.faces.clone(),
                }
            }));
        }
        Ok(Some(hosts))
    }

    /// Translate directed fragments through their actual source owner.
    fn retained_fragment(
        &self,
        chord: &ComparisonChord,
        points: &[[ExactRational; 2]; 2],
        endpoints: [[bool; 2]; 2],
        sampled: [Option<&super::super::source_location::SourceSampleParameter>; 2],
        chart: Option<&SpaceCoordinateRequest<'_>>,
    ) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>> {
        let Some(coordinates) = chart else {
            return projection::original_affine_fragment(
                &self.source.region,
                &self.foreign.source,
                chord,
                points,
            );
        };
        projection::chart_fragment(
            &self.source.region,
            &self.foreign.source,
            chord,
            points,
            endpoints,
            sampled,
            coordinates,
            self.chart_affine,
        )
    }

    /// Retain each actual contact fan in original native dart identity.
    fn exact_contact_rotations(
        &self,
        drawing: &JointDrawing,
        contacts: &[ContactEvent],
        outcomes: &[JointProbeOutcome],
        chart: Option<&SpaceCoordinateRequest<'_>>,
    ) -> Result<Option<Vec<super::interfaces::OriginalContactRotation>>> {
        use super::super::source_location::OriginalGeometryLocation;
        use super::interfaces::{OriginalContactRotation, OriginalDeparture};
        use super::joint::JointPosition;

        let mut rotations = Vec::with_capacity(contacts.len());
        for outcome in outcomes {
            let event = match outcome {
                JointProbeOutcome::Common { event, .. }
                | JointProbeOutcome::Distinct { event }
                | JointProbeOutcome::NeedsConstruction { event } => *event,
            };
            // Interior station nominations on shared intervals are not
            // original contact fans. Their complete curve proof is retained
            // separately, without identifying distinct actual sampler points.
            if event >= contacts.len() {
                continue;
            }
            let JointProbeOutcome::Common { event, site } = outcome else {
                return Ok(None);
            };
            let (event, site) = (*event, *site);
            if rotations
                .iter()
                .any(|rotation: &OriginalContactRotation| rotation.contact == event)
            {
                return Ok(None);
            }
            let Some(fan) = drawing.fan(site)? else {
                return Ok(None);
            };
            let mut slots = Vec::new();
            let mut foreign_reversed = None;
            for uses in fan {
                let mut slot = Vec::new();
                for use_ in uses {
                    let departures = match use_.origin {
                        IntervalOrigin::Carrier { span, parameters } => {
                            if self.carrier.geometry.interface(*span).is_none() {
                                continue;
                            }
                            let ends = use_.points.each_ref().map(|point| {
                                super::contacts::carrier_location(
                                    self.carrier,
                                    *span,
                                    parameters,
                                    &if chart.is_some() {
                                        JointPosition::Chart(vec![ExactChartPoint::from_rationals(
                                            point[0].clone(),
                                            point[1].clone(),
                                        )])
                                    } else {
                                        JointPosition::Planar(point.clone())
                                    },
                                )
                                .map(|(location, _)| location.parameter)
                            });
                            let [first, last] = ends;
                            vec![(PairSide::Carrier, *span, [first?, last?])]
                        },
                        IntervalOrigin::Foreign { chord } => {
                            let chord = self.chord_at(*chord);
                            if !chord.has_original_geometry() {
                                continue;
                            }
                            let super::projection::ComparisonSides::Oriented {
                                reverse_source_sides,
                                ..
                            } = chord.sides
                            else {
                                return Ok(None);
                            };
                            if foreign_reversed
                                .is_some_and(|previous| previous != reverse_source_sides)
                            {
                                return Ok(None);
                            }
                            foreign_reversed = Some(reverse_source_sides);
                            let [first, last] = use_.endpoints;
                            let authored_start = if use_.reversed { last } else { first };
                            let originals = if self.chart_affine.is_some() && authored_start {
                                // Native noding already identified this input's
                                // endpoint. Preserve its actual sampler recipe
                                // and traversal instead of inverting rounded XY
                                // into a nearby numerical fraction. The complete
                                // held affine law owns the chord's direction.
                                let parameters = if use_.reversed {
                                    [chord.parameters[1].clone(), chord.parameters[0].clone()]
                                } else {
                                    chord.parameters.clone()
                                };
                                projection::original_fragment_parameters(
                                    &self.source.region,
                                    &self.foreign.source,
                                    chord,
                                    &parameters,
                                )?
                            } else {
                                self.retained_fragment(
                                    chord,
                                    &use_.points,
                                    [use_.endpoints, [false; 2]],
                                    use_.sampled.each_ref().map(Option::as_ref),
                                    chart,
                                )?
                            };
                            let Some(originals) = originals else {
                                return Ok(None);
                            };
                            let mut native = Vec::new();
                            for original in originals {
                                if let [
                                    OriginalGeometryLocation::NativeSpan {
                                        span: first,
                                        parameter: a,
                                    },
                                    OriginalGeometryLocation::NativeSpan {
                                        span: last,
                                        parameter: b,
                                    },
                                ] = original
                                    && first == last
                                    && self.foreign.geometry.interface(first).is_some()
                                {
                                    native.push((PairSide::Foreign, first, [a, b]));
                                }
                            }
                            if native.is_empty() {
                                return Ok(None);
                            }
                            native
                        },
                        IntervalOrigin::ForeignSite { .. } | IntervalOrigin::Probe { .. } => {
                            continue;
                        },
                    };
                    for (side, span, [at, next]) in departures {
                        let end = if at.is_zero() && next.try_cmp(&at)?.is_gt() {
                            0
                        } else if at.is_one() && next.try_cmp(&at)?.is_lt() {
                            1
                        } else {
                            return Ok(None);
                        };
                        let departure = OriginalDeparture {
                            side,
                            dart: forward_dart(span) ^ end,
                        };
                        if slot.contains(&departure) {
                            return Ok(None);
                        }
                        slot.push(departure);
                    }
                }
                if !slot.is_empty() {
                    slots.push(slot);
                }
            }
            let Some(foreign_reversed) = foreign_reversed else {
                return Ok(None);
            };
            if slots.is_empty() {
                return Ok(None);
            }
            rotations.push(OriginalContactRotation {
                contact: event,
                native_reversed: [false, foreign_reversed],
                slots,
            });
        }
        if rotations.len() != contacts.len() {
            return Ok(None);
        }
        Ok(Some(rotations))
    }

    /// Complete hosts omitted by an original-carrier work restriction.
    ///
    /// Existing source-linked host germs cover actual represented intervals.
    /// A Planar interval whose identity or fixed-affine regular map lies outside
    /// every original carrier envelope has the original exterior face on both
    /// sides. An ordinary Chart span or spherical arc with a complete source
    /// cover admits the same conclusion under the actual coordinate identity.
    /// These source-box queries execute no
    /// target coordinates; other omitted intervals remain unresolved. Active
    /// field-only XY is admitted independently by source preparation and does
    /// not become a geometric host germ.
    #[expect(
        clippy::indexing_slicing,
        reason = "retained original spans and coordinates belong to the admitted source"
    )]
    pub(super) fn complete_original_hosts(
        &self,
        coordinates: &SpaceCoordinateRequest<'_>,
        relations: &mut OriginalPairRelations,
    ) -> Result<bool> {
        use super::super::RegionSource as _;
        use super::super::source_location::{OriginalGeometryLocation, SourceSampleParameter};
        use super::interfaces::{OriginalHostFaces, OriginalHostGerm};
        use crate::geometry::graph::CellTopology as _;

        let RequestedImage::Bounded(bounds) = self.requested_image else {
            return Ok(true);
        };
        if !matches!(self.carrier.source, OriginalSource::Planar(_)) {
            return Ok(false);
        }
        let (span_count, chart_frame, spherical_frame, foreign_ready) = match &self.foreign.source {
            OriginalSource::Planar(foreign) => (
                foreign.span_count(),
                None,
                None,
                only_areal_support(foreign.as_ref(), self.foreign.source.row_support()),
            ),
            OriginalSource::Chart(foreign) if coordinates.is_coordinate_identity() => (
                foreign.span_count(),
                Some(foreign.frame()),
                None,
                only_areal_support(foreign.as_ref(), self.foreign.source.row_support()),
            ),
            OriginalSource::Spherical(foreign) if coordinates.is_coordinate_identity() => {
                let TopologyDomain::Spherical(frame) = coordinates.source_domain() else {
                    unreachable!("the original source and comparison share one Space");
                };
                (
                    foreign.span_count(),
                    None,
                    Some(frame),
                    only_areal_support(foreign.as_ref(), self.foreign.source.row_support()),
                )
            },
            OriginalSource::Chart(_) | OriginalSource::Spherical(_) => return Ok(false),
        };
        if !foreign_ready || self.foreign.geometry.has_full_row() {
            return Ok(false);
        }
        let mut intervals = std::iter::repeat_with(Vec::<[crate::geometry::ExactRational; 2]>::new)
            .take(span_count)
            .collect::<Vec<_>>();
        for germ in &relations.hosts {
            let [
                OriginalGeometryLocation::NativeSpan {
                    span: first,
                    parameter: start,
                },
                OriginalGeometryLocation::NativeSpan {
                    span: last,
                    parameter: end,
                },
            ] = &germ.foreign
            else {
                continue;
            };
            if first == last {
                let range = if start.try_cmp(end)?.is_le() {
                    [start.clone(), end.clone()]
                } else {
                    [end.clone(), start.clone()]
                };
                intervals[*first].push(range);
            }
        }
        for interface in &self.foreign.geometry.interfaces {
            let ranges = &mut intervals[interface.span];
            try_sort_by(ranges, |a, b| a[0].try_cmp(&b[0]))?;
            let mut covered = crate::geometry::ExactRational::zero();
            let mut gaps = Vec::new();
            for [start, end] in ranges {
                if start.try_cmp(&covered)?.is_gt() {
                    gaps.push([covered.clone(), start.clone()]);
                }
                if end.try_cmp(&covered)?.is_gt() {
                    covered = end.clone();
                }
            }
            let one = crate::geometry::ExactRational::one();
            if covered.try_cmp(&one)?.is_lt() {
                gaps.push([covered, one]);
            }
            if gaps.is_empty() {
                continue;
            }
            if self.carrier.source.row_support().any_face(0) {
                return Ok(false);
            }
            let outside = self.carrier.geometry.face(0);
            for [start, end] in gaps {
                if chart_frame.is_some() && (!start.is_zero() || !end.is_one()) {
                    // The Chart source owner has not supplied a complete
                    // subinterval box for this omitted original fragment.
                    return Ok(false);
                }
                let (lower, upper) = if let Some(frame) = spherical_frame {
                    let OriginalSource::Spherical(source) = &self.foreign.source else {
                        unreachable!("the admitted geographic source is spherical");
                    };
                    let dart = u32::try_from(interface.span)
                        .expect("admitted original span")
                        .wrapping_mul(2);
                    let limits = [
                        SourceSampleParameter::numerical(start.clone()),
                        SourceSampleParameter::numerical(end.clone()),
                    ];
                    let Some(cover) =
                        source.source_interval_coordinate_cover(dart, SpanSampling::Native, [
                            &limits[0], &limits[1],
                        ])?
                    else {
                        return Ok(false);
                    };
                    if !frame.bounds_certify_ordinary_support(cover) {
                        return Ok(false);
                    }
                    (
                        [cover.minx(), cover.miny()].map(ExactRational::from_f64),
                        [cover.maxx(), cover.maxy()].map(ExactRational::from_f64),
                    )
                } else {
                    let first = self.foreign.sample_geometry(interface.span, &start)?;
                    let last = self.foreign.sample_geometry(interface.span, &end)?;
                    let mut source_lower = first;
                    let mut source_upper = last;
                    for axis in 0..2 {
                        if source_lower[axis].try_cmp(&source_upper[axis])?.is_gt() {
                            std::mem::swap(&mut source_lower[axis], &mut source_upper[axis]);
                        }
                    }
                    if let Some(frame) = chart_frame {
                        let lower = [
                            source_lower[0].outward_bounds()?.0.next_down().next_down(),
                            source_lower[1].outward_bounds()?.0.next_down().next_down(),
                        ];
                        let upper = [
                            source_upper[0].outward_bounds()?.1.next_up().next_up(),
                            source_upper[1].outward_bounds()?.1.next_up().next_up(),
                        ];
                        let bounds = crate::geometry::Bounds::new_raw(
                            lower[0], lower[1], upper[0], upper[1],
                        );
                        if !frame.bounds_certify_ordinary_support(bounds) {
                            return Ok(false);
                        }
                        (
                            lower.map(crate::geometry::ExactRational::from_f64),
                            upper.map(crate::geometry::ExactRational::from_f64),
                        )
                    } else if coordinates.is_coordinate_identity() {
                        (source_lower, source_upper)
                    } else {
                        let source_bounds = crate::geometry::Bounds::new_raw(
                            source_lower[0].outward_bounds()?.0,
                            source_lower[1].outward_bounds()?.0,
                            source_upper[0].outward_bounds()?.1,
                            source_upper[1].outward_bounds()?.1,
                        );
                        let Some(regularity) =
                            coordinates.coordinate_box_regularity(source_bounds)?
                        else {
                            return Ok(false);
                        };
                        let Some(affine) = coordinates.fixed_affine_coordinates(source_bounds)?
                        else {
                            return Ok(false);
                        };
                        let Some(image) =
                            affine.image_xy_box_exact(&source_lower, &source_upper)?
                        else {
                            return Ok(false);
                        };
                        // The fixed program and regularity both belong to this
                        // same held operation; no alternate selector is introduced.
                        regularity.reversed()?;
                        image
                    }
                };
                let mut outside_all = true;
                for bound in bounds {
                    // interaction_scope uses outward-expanded original support
                    // envelopes, so their outer edges themselves are exterior.
                    let axes = [(bound.minx(), bound.maxx()), (bound.miny(), bound.maxy())];
                    let mut separated = false;
                    for (axis, (minimum, maximum)) in axes.into_iter().enumerate() {
                        if upper[axis]
                            .try_cmp(&crate::geometry::ExactRational::from_f64(minimum))?
                            .is_le()
                            || lower[axis]
                                .try_cmp(&crate::geometry::ExactRational::from_f64(maximum))?
                                .is_ge()
                        {
                            separated = true;
                            break;
                        }
                    }
                    if !separated {
                        outside_all = false;
                        break;
                    }
                }
                if !outside_all {
                    return Ok(false);
                }
                relations.hosts.push(OriginalHostGerm {
                    foreign: [
                        OriginalGeometryLocation::NativeSpan {
                            span: interface.span,
                            parameter: start,
                        },
                        OriginalGeometryLocation::NativeSpan {
                            span: interface.span,
                            parameter: end,
                        },
                    ],
                    faces: OriginalHostFaces::Sides([outside, outside]),
                });
            }
        }
        Ok(true)
    }

    /// Retain a boundary-disjoint identity comparison into a geographic carrier.
    ///
    /// The complete source intervals and original native boundary index must
    /// establish that no boundary interaction is possible on the ordinary
    /// sheet. The separate source admission owns field-only demand; residual
    /// carrier support retains its own geometry work.
    /// The native drawing still decides open-face overlap and transports every
    /// represented foreign germ to its connected original carrier face.
    /// This route never treats a coarse box, a sample, or a missing cover as
    /// disjointness; shared boundaries and other frames stay with the controller.
    pub(super) fn retain_disjoint_identity_geographic(
        &self,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<OriginalPairRelations>> {
        use super::interfaces::OriginalHostGerm;
        use super::joint::{ForeignInput, JointPosition};

        if !coordinates.is_coordinate_identity()
            || !matches!(
                coordinates.target_domain(),
                TopologyDomain::Chart(_) | TopologyDomain::Spherical(_)
            )
            || !matches!(
                self.carrier.source,
                OriginalSource::Chart(_) | OriginalSource::Spherical(_)
            )
            || !matches!(self.requested_image, RequestedImage::Whole)
            || !self.source.source_has_native_positioning()
            || self.chords.is_empty()
        {
            return Ok(None);
        }
        if let Some(relations) =
            super::admission::bounded::retain(self.carrier, self.foreign, coordinates)?
        {
            // A complete original support box confined to one carrier face
            // settles this relationship before representation-only chord
            // refinement. The same source/native owner also rejects contained
            // positive-area overlap; no sampled host is promoted to authority.
            return Ok(Some(relations));
        }
        let carrier_areal = match &self.carrier.source {
            OriginalSource::Chart(carrier) => {
                only_areal_support(carrier.as_ref(), self.carrier.source.row_support())
            },
            OriginalSource::Spherical(carrier) => {
                only_areal_support(carrier.as_ref(), self.carrier.source.row_support())
            },
            OriginalSource::Planar(_) => unreachable!("the original carrier is geographic"),
        };
        if !carrier_areal {
            // Residual original lines/points have separate contact obligations.
            return Ok(None);
        }
        let PairNative::Observed {
            drawing,
            represented_support,
            contacts,
            outcomes,
            shared,
            carrier_refinement,
            neighborhoods,
            neighborhood_index,
            foreign_refinement,
            ..
        } = &self.native
        else {
            return Ok(None);
        };
        if !neighborhood_index.is_some_and(NeighborhoodIndex::is_complete)
            || !contacts.is_empty()
            || !shared.is_empty()
            || !carrier_refinement.is_empty()
            || !foreign_refinement.is_empty()
            || !neighborhoods.refinement.is_empty()
            || !neighborhoods.possible.is_empty()
            || !neighborhoods.unknown.is_empty()
            || !neighborhoods.unknown_sites.is_empty()
            || outcomes
                .iter()
                .any(|outcome| !matches!(outcome, JointProbeOutcome::Common { .. }))
        {
            return Ok(None);
        }
        let PairSupportAttempt::Admitted(support) = represented_support else {
            return Ok(None);
        };
        if support.has_overlap() {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "MVTSource",
            }
            .into());
        }
        let Some(germs) = drawing.foreign_hosts(self.carrier)? else {
            return Ok(None);
        };
        let mut hosts = Vec::new();
        for mut germ in germs {
            let index = match germ.foreign {
                ForeignInput::Curve(index) => index,
                ForeignInput::Site(index) => {
                    let site = self.site_at(index);
                    if !site.complete() || site.originals.is_empty() {
                        return Ok(None);
                    }
                    let Some(faces) =
                        super::projection::ComparisonSides::CurveOnly.original_hosts(&germ.faces)
                    else {
                        return Ok(None);
                    };
                    hosts.extend(site.originals.iter().map(|original| OriginalHostGerm {
                        foreign: [original.clone(), original.clone()],
                        faces: faces.clone(),
                    }));
                    continue;
                },
            };
            let points = germ.points.map(|point| match point {
                JointPosition::Chart(ports) => match ports.as_slice() {
                    [point] => Some([point.x.clone(), point.y.clone()]),
                    _ => None,
                },
                JointPosition::Spherical { point } => Some([
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]),
                JointPosition::Planar(_) => None,
            });
            let chord = self.chord_at(index);
            if !chord.has_original_geometry() {
                continue;
            }
            let [Some(first), Some(last)] = points else {
                return Ok(None);
            };
            let points = [first, last];
            let expected = chord.rational_points();
            let reversed = if points == expected {
                false
            } else if points == [expected[1].clone(), expected[0].clone()] {
                true
            } else {
                // An unrepresented split needs its source-owned station first.
                return Ok(None);
            };
            let Some(originals) = projection::original_complete_fragment(
                &self.source.region,
                &self.foreign.source,
                chord,
                reversed,
            )?
            else {
                return Ok(None);
            };
            let Some(faces) = chord.sides.original_hosts(&germ.faces) else {
                return Ok(None);
            };
            germ.faces = faces;
            hosts.extend(originals.into_iter().map(|foreign| OriginalHostGerm {
                foreign,
                faces: germ.faces.clone(),
            }));
        }
        if hosts.is_empty() {
            return Ok(None);
        }
        Ok(Some(OriginalPairRelations {
            contacts: Vec::new(),
            shared: Vec::new(),
            hosts,
            rotations: Vec::new(),
        }))
    }
}

/// Whether every selected lower-dimensional carrier cell is covered by area.
#[expect(
    clippy::indexing_slicing,
    reason = "source nodes and spans belong to the same admitted topology"
)]
fn only_areal_support(topology: &impl CellTopology, support: &RowSupport) -> bool {
    let mut covered_nodes = vec![false; topology.node_count()];
    for span in 0..topology.span_count() {
        let dart = forward_dart(span);
        let covered = support.any_face(topology.left_face(dart))
            || support.any_face(topology.left_face(dart ^ 1));
        if support.any_span(span) && !covered {
            return false;
        }
        if covered {
            for node in topology.span_nodes(span) {
                covered_nodes[node as usize] = true;
            }
        }
    }
    for (node, face) in topology.isolated_hosts() {
        covered_nodes[node as usize] |= support.any_face(face);
    }
    covered_nodes
        .into_iter()
        .enumerate()
        .all(|(node, covered)| covered || !support.any_node(node))
}

impl<Position: ProjectionPosition> ComparisonProjection<'_, Position> {
    /// Reconstruct source observations under one actual held operation.
    ///
    /// Every logical source advance restarts the complete contact/station pass and its
    /// event namespace. The consumer must resolve remaining source feedback,
    /// interval completeness and original face seeds before declaring coverage.
    /// `Continue` returns owned feedback from this proposal after its evidence
    /// loans end; the same source owner applies it and reconstructs the pair.
    /// The next visit reports progress, including a stall, without interpreting
    /// it as disjointness or unsupported conversion. `Break` completes the
    /// consumer; values commit only after the enclosing final reader guard.
    #[cfg(test)]
    pub(super) fn with_pair<T>(
        &self,
        carrier: &CoverageGroup,
        work: &mut ExpansionBudget,
        mut consume: impl FnMut(
            PairProposal<'_, '_, '_, '_, Position>,
            &SpaceCoordinateRequest<'_>,
            &mut ExpansionBudget,
        ) -> Result<PairInspection<T, Position::Hint>>,
    ) -> Result<T> {
        let mut neighborhoods = CarrierNeighborhoods::new(carrier);
        let requested = interaction_scope(carrier)?;
        self.with_image(&requested, work, |prepared, coordinates, work| {
            self.reconstruct_pair(
                carrier,
                prepared,
                coordinates,
                &requested,
                work,
                &mut neighborhoods,
                &mut consume,
            )
        })
    }

    /// Reconstruct this pair inside the controller's existing joint request loan.
    ///
    /// `coordinates` belongs to this exact direct comparison operation. The
    /// enclosing loan retains every dependent operation until all pair admission
    /// and field work completes, then owns whole-set readmission and guards.
    pub(super) fn with_held_pair<T>(
        &self,
        carrier: &CoverageGroup,
        coordinates: &SpaceCoordinateRequest<'_>,
        work: &mut ExpansionBudget,
        mut consume: impl FnMut(
            PairProposal<'_, '_, '_, '_, Position>,
            &SpaceCoordinateRequest<'_>,
            &mut ExpansionBudget,
        ) -> Result<PairInspection<T, Position::Hint>>,
    ) -> Result<T> {
        let mut neighborhoods = CarrierNeighborhoods::new(carrier);
        let requested = interaction_scope(carrier)?;
        self.with_held_image(
            coordinates,
            &requested,
            work,
            |prepared, coordinates, work| {
                self.reconstruct_pair(
                    carrier,
                    prepared,
                    coordinates,
                    &requested,
                    work,
                    &mut neighborhoods,
                    &mut consume,
                )
            },
        )
    }

    /// One contact/support correction loop for either owning request scope.
    pub(super) fn reconstruct_pair<T>(
        &self,
        carrier: &CoverageGroup,
        mut prepared: ProjectionImage<'_, '_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
        requested_image: &RequestedImage,
        work: &mut ExpansionBudget,
        carrier_neighborhoods: &mut CarrierNeighborhoods<'_>,
        consume: &mut impl FnMut(
            PairProposal<'_, '_, '_, '_, Position>,
            &SpaceCoordinateRequest<'_>,
            &mut ExpansionBudget,
        ) -> Result<PairInspection<T, Position::Hint>>,
    ) -> Result<T> {
        let chart_affine = if (!coordinates.is_coordinate_identity()
            || coordinates.source_domain() != coordinates.target_domain())
            && matches!(
                (coordinates.source_domain(), coordinates.target_domain()),
                (TopologyDomain::Chart(_), TopologyDomain::Chart(_))
            ) {
            match original_chart_cover(&self.original().source)? {
                Some(bounds) => coordinates.coordinate_chart_affine(bounds)?,
                None => None,
            }
        } else {
            None
        };
        let mut consumer_progress: Option<RefinementProgress> = None;
        let mut carrier_cuts = CarrierCuts::new(carrier);
        let mut parallel_anchors = shared::RawParallelAnchors::new(coordinates, self.original());
        loop {
            let mut chords = projection::chords(&prepared.region, coordinates)?;
            if let Some(law) = &chart_affine {
                let reversed = law.reversed()?;
                for chord in &mut chords {
                    if let super::projection::ComparisonSides::Oriented {
                        inside,
                        reverse_source_sides,
                    } = &mut chord.sides
                        && *reverse_source_sides != reversed
                    {
                        inside.reverse();
                        *reverse_source_sides = reversed;
                    }
                }
            }
            let sites = projection::sites(&prepared.region, &self.original().source, coordinates)?;
            let drawing =
                match JointDrawing::from_projection(&carrier_cuts, &chords, &sites, Vec::new())? {
                    JointBuild::Drawing(drawing) => drawing,
                    JointBuild::Refine(requests) => {
                        let (
                            ProjectionCorrection {
                                prepared: next,
                                progress,
                            },
                            carrier_advanced,
                        ) = self.correct_native_feedback(
                            &mut carrier_cuts,
                            prepared,
                            &chords,
                            &requests,
                            &[],
                            work,
                        )?;
                        prepared = next;
                        if progress.geometry_changed() || carrier_advanced {
                            if progress.geometry_changed() {
                                consumer_progress = None;
                            }
                            continue;
                        }
                        let decision = consume(
                            PairProposal {
                                carrier,
                                foreign: self.original(),
                                source: &prepared,
                                chords: &chords,
                                sites: &sites,
                                requested_image,
                                chart_affine: chart_affine.as_ref(),
                                consumer_progress: consumer_progress.as_ref(),
                                native: PairNative::Refine,
                            },
                            coordinates,
                            work,
                        )?;
                        drop((chords, requests));
                        match self.continue_pair(
                            prepared,
                            work,
                            decision,
                            &mut consumer_progress,
                        )? {
                            ControlFlow::Break(value) => return Ok(value),
                            ControlFlow::Continue(next) => {
                                prepared = next;
                                continue;
                            },
                        }
                    },
                };
            let ContactObservations {
                events,
                mut probes,
                mut refinement,
                original_intents,
            } = contacts::observe(
                carrier,
                self.original(),
                &prepared,
                coordinates,
                &chords,
                &sites,
                &drawing,
            )?;
            let chosen = events
                .iter()
                .flat_map(|event| &event.foreign)
                .chain(&original_intents)
                .flat_map(OriginalPointLocations::original_locations)
                .collect::<Vec<_>>();
            if !chosen.is_empty() {
                let (next, admission) = self.materialize_originals(prepared, &chosen, work)?;
                prepared = next;
                match admission {
                    SourceCutAdmission::Admitted(progress) => {
                        if progress.geometry_changed() {
                            consumer_progress = None;
                            continue;
                        }
                    },
                    admission @ (SourceCutAdmission::NeedsProjection(_)
                    | SourceCutAdmission::NeedsConstruction(_)) => {
                        let (progress, native) = match admission {
                            SourceCutAdmission::NeedsProjection(progress) => {
                                (progress, PairNative::NeedsProjection)
                            },
                            SourceCutAdmission::NeedsConstruction(progress) => {
                                (progress, PairNative::NeedsConstruction)
                            },
                            SourceCutAdmission::Admitted(_) => {
                                unreachable!("matched pending admission")
                            },
                        };
                        if progress.geometry_changed() {
                            consumer_progress = None;
                            continue;
                        }
                        let current = projection::chords(&prepared.region, coordinates)?;
                        let current_sites = projection::sites(
                            &prepared.region,
                            &self.original().source,
                            coordinates,
                        )?;
                        let decision = consume(
                            PairProposal {
                                carrier,
                                foreign: self.original(),
                                source: &prepared,
                                chords: &current,
                                sites: &current_sites,
                                requested_image,
                                chart_affine: chart_affine.as_ref(),
                                consumer_progress: consumer_progress.as_ref(),
                                native,
                            },
                            coordinates,
                            work,
                        )?;
                        drop((current, chords, drawing, events, probes, refinement));
                        match self.continue_pair(
                            prepared,
                            work,
                            decision,
                            &mut consumer_progress,
                        )? {
                            ControlFlow::Break(value) => return Ok(value),
                            ControlFlow::Continue(next) => {
                                prepared = next;
                                continue;
                            },
                        }
                    },
                }
            }
            let SharedObservations {
                candidates,
                probes: shared_probes,
                refinement: shared_refinement,
                mut carrier_refinement,
            } = shared::observe(
                carrier,
                self.original(),
                &prepared,
                coordinates,
                &chords,
                &drawing,
                events.len(),
            )?;
            refinement.extend(shared_refinement);
            let carrier_advanced = carrier_cuts.refine(&carrier_refinement)?;
            if carrier_advanced {
                continue;
            }
            probes.extend(shared_probes);
            let drawing = if probes.is_empty() {
                // No new port can change incidence: keep the complete drawing
                // already built from these unchanged source inputs.
                drawing
            } else {
                // If the added probes cannot form a native drawing, retain the
                // original drawing's still-unresolved foreign work alongside
                // the probe's own refinement requests.
                let mut fallback = drawing.foreign_feedback::<Position>(
                    carrier,
                    self.original(),
                    &prepared,
                    &chords,
                )?;
                fallback.extend(refinement.iter().cloned());
                drop(drawing);
                match JointDrawing::from_projection(&carrier_cuts, &chords, &sites, probes)? {
                    JointBuild::Drawing(drawing) => drawing,
                    JointBuild::Refine(requests) => {
                        let (
                            ProjectionCorrection {
                                prepared: next,
                                progress,
                            },
                            carrier_advanced,
                        ) = self.correct_native_feedback(
                            &mut carrier_cuts,
                            prepared,
                            &chords,
                            &requests,
                            &fallback,
                            work,
                        )?;
                        prepared = next;
                        if progress.geometry_changed() || carrier_advanced {
                            if progress.geometry_changed() {
                                consumer_progress = None;
                            }
                            continue;
                        }
                        drop((events, refinement, candidates, carrier_refinement));
                        let decision = consume(
                            PairProposal {
                                carrier,
                                foreign: self.original(),
                                source: &prepared,
                                chords: &chords,
                                sites: &sites,
                                requested_image,
                                chart_affine: chart_affine.as_ref(),
                                consumer_progress: consumer_progress.as_ref(),
                                native: PairNative::Refine,
                            },
                            coordinates,
                            work,
                        )?;
                        drop((chords, requests));
                        match self.continue_pair(
                            prepared,
                            work,
                            decision,
                            &mut consumer_progress,
                        )? {
                            ControlFlow::Break(value) => return Ok(value),
                            ControlFlow::Continue(next) => {
                                prepared = next;
                                continue;
                            },
                        }
                    },
                }
            };
            // Resolve every currently named foreign source request once in this
            // unchanged drawing, including contacts exposed by the probe ports.
            let mut requests = drawing.foreign_feedback::<Position>(
                carrier,
                self.original(),
                &prepared,
                &chords,
            )?;
            requests.extend(refinement.iter().cloned());
            let ProjectionCorrection {
                prepared: next,
                progress,
            } = self.correct(prepared, requests.clone(), work)?;
            prepared = next;
            if progress.geometry_changed() {
                consumer_progress = None;
                continue;
            }
            refinement = requests;
            if !drawing.foreign_assignment().is_empty() {
                let (next, check) =
                    self.check_construction(prepared, drawing.foreign_assignment().clone(), work)?;
                prepared = next;
                let native = match &check {
                    super::super::construction::ConstructionCheck::Admitted(_) => None,
                    super::super::construction::ConstructionCheck::NeedsSource => {
                        Some(PairNative::NeedsProjection)
                    },
                    super::super::construction::ConstructionCheck::SourceFeedback(progress) => {
                        if progress.geometry_changed() {
                            consumer_progress = None;
                            continue;
                        }
                        Some(PairNative::NeedsConstruction)
                    },
                };
                if let Some(native) = native {
                    let decision = consume(
                        PairProposal {
                            carrier,
                            foreign: self.original(),
                            source: &prepared,
                            chords: &chords,
                            sites: &sites,
                            requested_image,
                            chart_affine: chart_affine.as_ref(),
                            consumer_progress: consumer_progress.as_ref(),
                            native,
                        },
                        coordinates,
                        work,
                    )?;
                    drop((
                        drawing,
                        events,
                        refinement,
                        candidates,
                        carrier_refinement,
                        chords,
                    ));
                    match self.continue_pair(prepared, work, decision, &mut consumer_progress)? {
                        ControlFlow::Break(value) => return Ok(value),
                        ControlFlow::Continue(next) => {
                            prepared = next;
                            continue;
                        },
                    }
                }
            }
            let carrier_seed = carrier_background(carrier, &drawing);
            let foreign_seed = foreign_empty_background(&prepared, &drawing);
            let mut seeds = [carrier_seed, foreign_seed]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            let support = loop {
                let support = drawing.support(&seeds)?;
                let next = match &support {
                    PairSupportAttempt::Refine(PairFeedback::SourceSeed(side)) => match side {
                        PairSide::Carrier => None,
                        PairSide::Foreign => foreign_full_background(
                            &prepared,
                            self.original(),
                            coordinates,
                            requested_image,
                            &drawing,
                        ),
                    },
                    PairSupportAttempt::Refine(PairFeedback::Native {
                        side,
                        conflict: BoundaryConflict::Unseeded { face },
                    }) => {
                        // Each existing seed came from a whole-source uniform
                        // fact. It can seed another disconnected native dual
                        // component without guessing that component's state.
                        seeds
                            .iter()
                            .find(|seed| seed.side == *side)
                            .copied()
                            .or_else(|| {
                                (*side == PairSide::Foreign)
                                    .then(|| {
                                        foreign_full_background(
                                            &prepared,
                                            self.original(),
                                            coordinates,
                                            requested_image,
                                            &drawing,
                                        )
                                    })
                                    .flatten()
                            })
                            .map(|seed| PairSeed {
                                face: *face,
                                ..seed
                            })
                    },
                    PairSupportAttempt::Admitted(_) | PairSupportAttempt::Refine(_) => None,
                };
                let Some(next) = next else {
                    break support;
                };
                if seeds
                    .iter()
                    .any(|seed| seed.side == next.side && seed.face == next.face)
                {
                    break support;
                }
                seeds.push(next);
            };
            if let PairSupportAttempt::Refine(feedback) = &support {
                let requests = drawing.support_refinement(feedback)?;
                let (
                    ProjectionCorrection {
                        prepared: next,
                        progress,
                    },
                    carrier_advanced,
                ) = self.correct_native_feedback(
                    &mut carrier_cuts,
                    prepared,
                    &chords,
                    &requests,
                    &[],
                    work,
                )?;
                prepared = next;
                if progress.geometry_changed() || carrier_advanced {
                    if progress.geometry_changed() {
                        consumer_progress = None;
                    }
                    continue;
                }
                for request in &requests {
                    if let Some(request) = request.foreign_request::<Position>(&chords)? {
                        refinement.push(request);
                    }
                }
                carrier_refinement.extend(
                    requests
                        .into_iter()
                        .filter(|request| matches!(request.origin, IntervalOrigin::Carrier { .. })),
                );
            }
            let outcomes = drawing.probe_outcomes();
            let mut shared = Vec::with_capacity(candidates.len());
            for candidate in candidates {
                if let Some(interval) = candidate.qualify(
                    carrier,
                    self.original(),
                    coordinates,
                    chart_affine.as_ref(),
                    &outcomes,
                    &mut parallel_anchors,
                )? {
                    shared.push(interval);
                }
            }
            // Coarse image boxes nominate admission work, not mandatory geometry
            // splits. The consumer can tighten source bounds first, then return
            // chosen feedback through this same proposal's continuation.
            let neighborhoods =
                carrier_neighborhoods.nominate(&prepared, coordinates, &chords, &sites)?;
            let decision = consume(
                PairProposal {
                    carrier,
                    foreign: self.original(),
                    source: &prepared,
                    chords: &chords,
                    sites: &sites,
                    requested_image,
                    chart_affine: chart_affine.as_ref(),
                    consumer_progress: consumer_progress.as_ref(),
                    native: PairNative::Observed {
                        drawing: &drawing,
                        #[cfg(test)]
                        carrier_seed,
                        #[cfg(test)]
                        foreign_seed,
                        represented_support: &support,
                        contacts: &events,
                        outcomes: &outcomes,
                        shared: &shared,
                        carrier_refinement: &carrier_refinement,
                        neighborhoods: &neighborhoods,
                        neighborhood_index: carrier_neighborhoods.prepared(),
                        foreign_refinement: &refinement,
                    },
                },
                coordinates,
                work,
            )?;
            drop((
                drawing,
                support,
                outcomes,
                shared,
                events,
                carrier_refinement,
                neighborhoods,
                refinement,
                chords,
            ));
            match self.continue_pair(prepared, work, decision, &mut consumer_progress)? {
                ControlFlow::Break(value) => return Ok(value),
                ControlFlow::Continue(next) => prepared = next,
            }
        }
    }

    /// Apply consumer feedback only after its drawing/evidence borrows end.
    ///
    /// Cumulative work and the actual held request stay with this attempt. Only
    /// progress survives into the next visit; feedback's chord namespace does not.
    fn continue_pair<'pass, 'request, T>(
        &self,
        prepared: ProjectionImage<'pass, 'request, Position>,
        work: &mut ExpansionBudget,
        decision: PairInspection<T, Position::Hint>,
        consumer_progress: &mut Option<RefinementProgress>,
    ) -> Result<ControlFlow<T, ProjectionImage<'pass, 'request, Position>>> {
        match decision {
            ControlFlow::Break(value) => Ok(ControlFlow::Break(value)),
            ControlFlow::Continue(requests) => {
                let ProjectionCorrection { prepared, progress } =
                    self.correct(prepared, requests, work)?;
                *consumer_progress = Some(progress);
                Ok(ControlFlow::Continue(prepared))
            },
        }
    }

    /// Return feedback to foreign samplers and named original carrier intervals.
    ///
    /// A nonconstant probe can itself require source refinement. Carrier changes
    /// rebuild derived inputs, not the original graph. Remaining native-only
    /// ports and stalled requests stay explicit uncertainty for the consumer.
    fn correct_native_feedback<'pass, 'request>(
        &self,
        carrier_cuts: &mut CarrierCuts<'_>,
        prepared: ProjectionImage<'pass, 'request, Position>,
        chords: &[ComparisonChord],
        requests: &[InputRefinement],
        extra: &[MappedSampleRequest<Position::Hint>],
        work: &mut ExpansionBudget,
    ) -> Result<(ProjectionCorrection<'pass, 'request, Position>, bool)> {
        let carrier_advanced = carrier_cuts.refine(requests)?;
        let mut foreign = requests
            .iter()
            .filter_map(|request| request.foreign_request::<Position>(chords).transpose())
            .collect::<Result<Vec<_>>>()?;
        foreign.extend(extra.iter().cloned());
        if foreign.is_empty() {
            return Ok((
                ProjectionCorrection {
                    prepared,
                    progress: RefinementProgress::default(),
                },
                carrier_advanced,
            ));
        }
        self.correct(prepared, foreign, work)
            .map(|correction| (correction, carrier_advanced))
    }
}

/// Complete forward work scope in the unchanged original carrier's native plane.
///
/// The source preparation owner discharges its requested-image restrictions.
/// A bounded directory does not assert reverse-branch completeness or admit a
/// relation; native spherical/chart support retains its own whole-domain path.
fn interaction_scope(carrier: &CoverageGroup) -> Result<RequestedImage> {
    if !matches!(carrier.source, OriginalSource::Planar(_)) {
        return Ok(RequestedImage::Whole);
    }
    let mut bounds = Vec::new();
    for enclosure in carrier.source.support_envelopes()? {
        match enclosure {
            SourceEnvelope::Coordinates(enclosure) => bounds.push(enclosure),
            SourceEnvelope::NormalSphere(_) | SourceEnvelope::Unbounded => {
                return Ok(RequestedImage::Whole);
            },
        }
    }
    Ok(RequestedImage::Bounded(bounds.into_boxed_slice()))
}

/// An admitted empty current source cannot acquire open area in this comparison.
///
/// This is deliberately asymmetric with native Full: a source background does
/// not by itself establish complete coverage of the target's open face.
fn foreign_empty_background<Position: ProjectionPosition>(
    prepared: &ProjectionImage<'_, '_, Position>,
    drawing: &JointDrawing,
) -> Option<PairSeed> {
    if !prepared.source_has_no_area() {
        return None;
    }
    Some(PairSeed {
        side: PairSide::Foreign,
        face: drawing.any_face()?,
        inside: false,
    })
}

/// A native Full source remains Full under the same angular point identity.
///
/// This does not transport a bounded selection, a cut view, or a Full source
/// through a nonidentity operation. Those cases still require source admission.
fn foreign_full_background<Position: ProjectionPosition>(
    prepared: &ProjectionImage<'_, '_, Position>,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
    requested: &RequestedImage,
    drawing: &JointDrawing,
) -> Option<PairSeed> {
    if !matches!(requested, RequestedImage::Whole) || !coordinates.is_coordinate_identity() {
        return None;
    }
    let same_points = match (coordinates.source_domain(), coordinates.target_domain()) {
        (
            TopologyDomain::Chart(source) | TopologyDomain::Spherical(source),
            TopologyDomain::Chart(target) | TopologyDomain::Spherical(target),
        ) => source == target,
        _ => false,
    };
    if !same_points {
        return None;
    }
    let full = match (&prepared.region, &foreign.source) {
        (super::super::PreparedRegion::Chart(plan), OriginalSource::Chart(original)) => {
            matches!(plan.assignment.layout.areal, ArealLayout::Full)
                && matches!(&plan.assignment.complex,
                    super::super::SourceView::Native(current) if std::sync::Arc::ptr_eq(current, original))
        },
        (super::super::PreparedRegion::Spherical(plan), OriginalSource::Spherical(original)) => {
            matches!(plan.assignment.layout.areal, ArealLayout::Full)
                && matches!(&plan.assignment.complex,
                    super::super::SourceView::Native(current) if std::sync::Arc::ptr_eq(current, original))
        },
        (
            super::super::PreparedRegion::SphericalAtlas(plan),
            OriginalSource::Spherical(original),
        ) => {
            matches!(plan.assignment.layout.areal, ArealLayout::Full)
                && matches!(&plan.assignment.complex,
                    super::super::SourceView::Native(current) if current.is_whole_atlas_of(original))
        },
        _ => false,
    };
    if !full {
        return None;
    }
    Some(PairSeed {
        side: PairSide::Foreign,
        face: drawing.any_face()?,
        inside: true,
    })
}

/// Seed an original uniform carrier without fabricating a boundary or image fact.
fn carrier_background(carrier: &CoverageGroup, drawing: &JointDrawing) -> Option<PairSeed> {
    let support = carrier.source.row_support();
    let &first = support.faces.first()?;
    let inside = support.sets.count(first) != 0;
    if !support
        .faces
        .iter()
        .all(|&face| (support.sets.count(face) != 0) == inside)
    {
        return None;
    }
    Some(PairSeed {
        side: PairSide::Carrier,
        face: drawing.any_face()?,
        inside,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::input::{CapturedCoverage, CoverageBatch};
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
    use crate::geometry::segments::interpolation::interpolate_rational_segment;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::regions::SourceSampleParameter;
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{
        CoordinateAxes, GeometryKind, Polygon, Shape, same_topological_coordinate,
    };

    /// Actual written endpoints are not inferred from proximity to a corner.
    fn endpoint_index(point: [f64; 2], end: [f64; 2]) -> Option<usize> {
        let same = |position: [f64; 2]| {
            point
                .into_iter()
                .zip(position)
                .all(|(actual, expected)| same_topological_coordinate(actual, expected))
        };
        if same(end) {
            Some(1)
        } else {
            same([0.0, 0.0]).then_some(0)
        }
    }

    fn rows(wkt: &str) -> ArrayRows {
        row(crate::io::parse_wkt(wkt).unwrap())
    }

    fn row(shape: Shape) -> ArrayRows {
        ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
    }

    /// Identify the actual missing original-pair proof without changing its admission.
    fn chart_pair_diagnostic<Position: ProjectionPosition>(
        proposal: &PairProposal<'_, '_, '_, '_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<String> {
        let pending = proposal.source.pending_originals();
        let PairNative::Observed {
            drawing,
            represented_support,
            contacts,
            outcomes,
            shared,
            carrier_refinement,
            foreign_refinement,
            ..
        } = &proposal.native
        else {
            let phase = match &proposal.native {
                PairNative::NeedsProjection => "source projection",
                PairNative::NeedsConstruction => "source construction",
                PairNative::Refine => "source refinement",
                PairNative::Observed { .. } => unreachable!(),
            };
            return Ok(format!("{phase}; original intents={pending:?}"));
        };
        let mut unqualified = Vec::new();
        for (index, chord) in proposal.chords.iter().enumerate() {
            if chord.has_original_geometry()
                && projection::chart_straight_chord(
                    &proposal.source.region,
                    chord,
                    coordinates,
                    proposal.chart_affine,
                )?
                .is_none()
            {
                unqualified.push(index);
            }
        }
        let hosts = drawing.foreign_hosts(proposal.carrier)?;
        let rotations =
            proposal.exact_contact_rotations(drawing, contacts, outcomes, Some(coordinates))?;
        let retained = proposal.retain_complete_relations(Some(coordinates))?;
        let host_complete = retained
            .as_ref()
            .map(|relation| chart_hosts_complete(proposal.foreign, &relation.hosts))
            .transpose()?;
        let support = match represented_support {
            PairSupportAttempt::Admitted(_) => "admitted".to_owned(),
            PairSupportAttempt::Refine(PairFeedback::SourceSeed(side)) => {
                format!("missing {side:?} seed")
            },
            PairSupportAttempt::Refine(PairFeedback::Native { side, conflict }) => match conflict {
                BoundaryConflict::Transition { span } => {
                    format!("{side:?} transition span {span}")
                },
                BoundaryConflict::Seed { face } => {
                    format!("{side:?} conflicting seed face {face}")
                },
                BoundaryConflict::Unseeded { face } => format!("{side:?} unseeded face {face}"),
            },
        };
        let carrier_requests = carrier_refinement
            .iter()
            .map(|request| match &request.origin {
                IntervalOrigin::Carrier { span, parameters } => {
                    format!("span {span} limits {parameters:?} near {:?}", request.near)
                },
                IntervalOrigin::Foreign { .. }
                | IntervalOrigin::ForeignSite { .. }
                | IntervalOrigin::Probe { .. } => "non-carrier request".to_owned(),
            })
            .collect::<Vec<_>>();
        let noncommon = outcomes
            .iter()
            .filter_map(|outcome| match outcome {
                JointProbeOutcome::Common { .. } => None,
                JointProbeOutcome::Distinct { event } => Some((*event, "distinct")),
                JointProbeOutcome::NeedsConstruction { event } => Some((*event, "construction")),
            })
            .map(|(event, status)| {
                let locations = contacts.get(event).map(|contact| {
                    contact
                        .foreign
                        .iter()
                        .flat_map(OriginalPointLocations::original_locations)
                        .collect::<Vec<_>>()
                });
                format!("event={event} status={status} originals={locations:?}")
            })
            .collect::<Vec<_>>();
        let probe_images = drawing.probe_image_report()?;
        Ok(format!(
            "observed identity={} affine={} native_position={} sites={} \
             chords={} unqualified={unqualified:?} contacts={} shared={} \
             shared_candidates={} outcomes={} noncommon={} carrier_feedback={} \
             foreign_feedback={} support_admitted={} hosts={:?} rotations={:?} \
             retained={} host_complete={host_complete:?}; support={support}; \
             carrier requests={carrier_requests:?}; original intents={pending:?}; \
             noncommon events={noncommon:?}; probe images={probe_images:?}",
            coordinates.is_coordinate_identity(),
            proposal.chart_affine.is_some(),
            proposal.source.source_has_native_positioning(),
            proposal.sites.len(),
            proposal.chords.len(),
            contacts.len(),
            shared.len(),
            shared
                .iter()
                .filter(|item| item.retained().is_none())
                .count(),
            outcomes.len(),
            outcomes
                .iter()
                .filter(|item| !matches!(item, JointProbeOutcome::Common { .. }))
                .count(),
            carrier_refinement.len(),
            foreign_refinement.len(),
            matches!(represented_support, PairSupportAttempt::Admitted(_)),
            hosts.as_ref().map(Vec::len),
            rotations.as_ref().map(Vec::len),
            retained.is_some(),
        ))
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn chart_point_contact_retains_native_fan_and_complete_hosts() {
        use crate::geometry::space_conversion::regions::RegionSource as _;

        let crs = crs_arc_static("OGC:CRS84");
        let carrier_space = Space::new(Frame::Crs(crs.clone()), GeometryModel::Chart).unwrap();
        let foreign_space = Space::new(
            Frame::new(Some(crs), Some(2020.0)).unwrap(),
            GeometryModel::Chart,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 0,1 1,0 0))").with_directed_regions(),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 1,2 2,0 2,1 1))").with_directed_regions(),
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let relation = projection
            .with_pair(
                carrier,
                &mut ExpansionBudget::for_input("coverage", "Chart point fan"),
                |proposal, coordinates, _| {
                    let Some(relation) = proposal.retain_chart_relations(coordinates)? else {
                        panic!(
                            "point contact remains pending: {}",
                            chart_pair_diagnostic(&proposal, coordinates)?
                        );
                    };
                    Ok(ControlFlow::Break(relation))
                },
            )
            .unwrap();
        assert_eq!(relation.contacts.len(), 1);
        assert_eq!(relation.rotations.len(), 1);
        assert_eq!(relation.rotations[0].slots.len(), 4);
        assert!(relation.shared.is_empty());
        assert!(chart_hosts_complete(foreign, &relation.hosts).unwrap());
        let OriginalSource::Chart(original) = &foreign.source else {
            unreachable!("the fixture's original is Chart");
        };
        assert!(
            relation.contacts[0]
                .foreign
                .iter()
                .any(|point| !point.originals.is_empty()),
            "the actual current node must retain original native geometry"
        );
        for point in &relation.contacts[0].foreign {
            for address in &point.originals {
                if let super::super::super::source_location::OriginalGeometryLocation::NativeSpan {
                    span,
                    ..
                } = address
                {
                    let dart = u32::try_from(*span).unwrap().wrapping_mul(2);
                    assert!(
                        !original.source_ranges(dart).unwrap().is_empty(),
                        "source-free Chart scaffold cannot become original contact intent"
                    );
                }
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn chart_diagonal_interface_retains_original_intervals_and_fans() {
        let crs = crs_arc_static("OGC:CRS84");
        let carrier_space = Space::new(Frame::Crs(crs.clone()), GeometryModel::Chart).unwrap();
        let foreign_space = Space::new(
            Frame::new(Some(crs), Some(2020.0)).unwrap(),
            GeometryModel::Chart,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 0,2 2,0 0))").with_directed_regions(),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 2,0 2,0 0))").with_directed_regions(),
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let relation = projection
            .with_pair(
                carrier,
                &mut ExpansionBudget::for_input("coverage", "Chart diagonal interface"),
                |proposal, coordinates, _| {
                    let PairNative::Observed { drawing, .. } = &proposal.native else {
                        panic!("the actual Chart pair must reach its native drawing");
                    };
                    let midpoint = drawing
                        .sites()?
                        .into_iter()
                        .find(|site| {
                            matches!(&site.position, super::super::joint::JointPosition::Chart(ports)
                                if ports.iter().any(|port|
                                    port.x == ExactRational::one()
                                        && port.y == ExactRational::one()))
                        })
                        .expect("the source constructions split the diagonal at its midpoint");
                    let records = foreign.chart_original_records()?.expect("complete Chart records");
                    let mut witnessed_endpoint = false;
                    for use_ in &midpoint.uses {
                        let IntervalOrigin::Foreign { chord } = use_.binding.origin else {
                            continue;
                        };
                        let side = match use_.endpoints {
                            [true, false] => 0,
                            [false, true] => 1,
                            _ => continue,
                        };
                        let source = proposal
                            .chords
                            .get(chord)
                            .expect("the native use names this proposal's chord");
                        let Some(node) = projection::original_chart_endpoint_node(
                            &proposal.source.region,
                            &foreign.source,
                            source,
                            side,
                        )? else {
                            continue;
                        };
                        if records.contains(&node) {
                            continue;
                        }
                        let mut numerical = ComparisonChord {
                            span: source.span,
                            sampling: source.sampling,
                            original_carrier: source.original_carrier,
                            parameters: source.parameters.clone(),
                            ports: source.ports,
                            geometry: source.geometry.clone(),
                            sides: source.sides,
                        };
                        let parameter = numerical
                            .parameters
                            .get_mut(side)
                            .expect("a native chord has two endpoints");
                        *parameter = SourceSampleParameter::numerical(parameter.parameter().clone());
                        assert!(
                            projection::original_chart_endpoint_node(
                                &proposal.source.region,
                                &foreign.source,
                                &numerical,
                                side,
                            )?
                            .is_none(),
                            "a numerical parameter cannot acquire a source endpoint identity"
                        );
                        witnessed_endpoint = true;
                    }
                    assert!(witnessed_endpoint, "the generated node has a real Source endpoint");
                    assert!(
                        drawing.shared_through_site(
                            midpoint.node,
                            carrier,
                            foreign,
                            proposal.source,
                            proposal.chords,
                        )?,
                        "transparent scaffold slots cannot create original departures"
                    );
                    let Some(relation) = proposal.retain_chart_relations(coordinates)? else {
                        panic!(
                            "diagonal contact remains pending: {}",
                            chart_pair_diagnostic(&proposal, coordinates)?
                        );
                    };
                    Ok(ControlFlow::Break(relation))
                },
            )
            .unwrap();
        assert_eq!(relation.contacts.len(), 2);
        assert_eq!(relation.rotations.len(), 2);
        assert!(
            relation
                .rotations
                .iter()
                .all(|rotation| rotation.slots.len() == 3)
        );
        assert!(!relation.shared.is_empty());
        assert!(chart_hosts_complete(foreign, &relation.hosts).unwrap());
        let station = relation.shared[0]
            .sample(&ExactRational::from_f64(0.5))
            .unwrap();
        assert!(
            station.foreign.iter().any(|point| {
                !point.roots.is_empty() && point.originals.iter().any(|address| {
                    matches!(
                        address,
                        super::super::super::source_location::OriginalGeometryLocation::NativeSpan {
                            parameter, ..
                        } if !parameter.is_zero() && !parameter.is_one()
                    )
                })
            }),
            "the shared midpoint retains paired Root and native source geometry"
        );
        let quarter = ExactRational::from_f64(0.25);
        let nominated = relation.shared[0].sample(&quarter).unwrap();
        let address = nominated.foreign[0]
            .originals
            .first()
            .expect("the actual original interval lends its native source station")
            .clone();
        let directory = super::super::interface_cuts::OriginalInterfaceDirectory::new(
            &captured,
            vec![([0, 1], relation)],
        )
        .unwrap();
        let mut samples = directory.samples();
        let progress = samples
            .union_samples(&captured, [(
                1,
                super::super::super::source_location::OriginalSampleSet {
                    locations: vec![address.clone()],
                    ..Default::default()
                },
            )])
            .unwrap();
        assert!(progress.advanced);
        assert!(!progress.needs_projection);
        assert!(samples.shared_fractions(0).contains(&quarter));
        assert!(samples.addresses(1).unwrap().contains(&address));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn chart_shared_departure_does_not_hide_an_independent_original_branch() {
        let crs = crs_arc_static("OGC:CRS84");
        let carrier_space = Space::new(Frame::Crs(crs.clone()), GeometryModel::Chart).unwrap();
        let foreign_space = Space::new(
            Frame::new(Some(crs), Some(2020.0)).unwrap(),
            GeometryModel::Chart,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 0,2 2,0 0))").with_directed_regions(),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 1,0 2,0 0))").with_directed_regions(),
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut ExpansionBudget::for_input("coverage", "independent Chart departure"),
                |prepared, coordinates, _| {
                    let chords = projection::chords(&prepared.region, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &CarrierCuts::new(carrier),
                        &chords,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("the admitted Chart inputs must form a native drawing");
                    };
                    let midpoint = drawing
                        .sites()?
                        .into_iter()
                        .find(|site| {
                            matches!(&site.position, super::super::joint::JointPosition::Chart(ports)
                                if ports.iter().any(|port|
                                    port.x == ExactRational::one()
                                        && port.y == ExactRational::one()))
                        })
                        .expect("the original branch meets the shared diagonal at its endpoint");
                    assert!(
                        !drawing.shared_through_site(
                            midpoint.node,
                            carrier,
                            foreign,
                            &prepared,
                            &chords,
                        )?,
                        "a genuine original departure cannot be discarded as structural"
                    );
                    let observations =
                        contacts::observe(carrier, foreign, &prepared, coordinates, &chords, &[], &drawing)?;
                    let mut retained = false;
                    for event in &observations.events {
                        for point in &event.carrier {
                            retained |= carrier.sample_geometry(point.span, &point.parameter)?
                                == [ExactRational::one(), ExactRational::one()];
                        }
                    }
                    assert!(
                        retained,
                        "the independent original branch remains a contact obligation"
                    );
                    Ok(())
                },
            )
            .unwrap();
    }

    #[rstest::rstest]
    #[case::east_carrier(false)]
    #[case::west_carrier(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn reflected_chart_diagonal_retains_original_fans_and_hosts(#[case] reverse: bool) {
        let axes = |direction: &str| {
            Space::new(
                Frame::Crs(format!(
                    r#"GEOGCRS["{direction}",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["degree",0.017453292519943295]],CS[ellipsoidal,2],AXIS["longitude",{direction},ORDER[1],ANGLEUNIT["degree",0.017453292519943295]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["degree",0.017453292519943295]]]"#
                ).into()),
                GeometryModel::Chart,
            )
            .unwrap()
        };
        let east = axes("east");
        let west = axes("west");
        let Shape::Polygon(west_polygon) =
            crate::io::parse_wkt("POLYGON((0 0,-2 2,0 2,0 0))").unwrap()
        else {
            unreachable!("the fixture is a polygon");
        };
        let west_polygon = west_polygon
            // The reflected coordinates already retain physical CCW order.
            // Selecting Right would choose the large complementary region.
            .with_surface_sides(vec![SurfaceSide::Left])
            .unwrap();
        let mut batches = vec![
            CoverageBatch {
                rows: rows("POLYGON((0 0,2 0,2 2,0 0))").with_directed_regions(),
                space: east.clone(),
            },
            CoverageBatch {
                rows: row(Shape::Polygon(west_polygon)),
                space: west,
            },
        ];
        if reverse {
            batches.reverse();
        }
        let captured = CapturedCoverage::capture(batches, east).unwrap();
        for group in &captured.groups {
            let OriginalSource::Chart(source) = &group.source else {
                unreachable!("the reflected fixture is Chart")
            };
            assert!(
                source
                    .area_query()
                    .unwrap()
                    .unoccupied_face_at(Point::new_raw_xy(10.0, 10.0))
                    .unwrap()
                    .is_some(),
                "the reflected triangle must not select its complement"
            );
        }
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let relation = projection
            .with_pair(
                carrier,
                &mut ExpansionBudget::for_input("coverage", "reflected Chart diagonal"),
                |proposal, coordinates, _| {
                    let law = proposal
                        .chart_affine
                        .expect("the actual complete reflected Chart map");
                    assert!(law.reversed()?);
                    assert!(std::ptr::addr_eq(law.coordinate_request(), coordinates));
                    let Some(relation) = proposal.retain_chart_relations(coordinates)? else {
                        panic!(
                            "reflected pair remains pending: {}",
                            chart_pair_diagnostic(&proposal, coordinates)?
                        );
                    };
                    Ok(ControlFlow::Break(relation))
                },
            )
            .unwrap();
        assert!(!relation.shared.is_empty());
        let records = carrier.chart_original_records().unwrap().unwrap();
        let end = [if reverse { -2.0 } else { 2.0 }, 2.0];
        let mut endpoint_rotations = [0_usize; 2];
        for rotation in &relation.rotations {
            let contact = &relation.contacts[rotation.contact];
            let first = &contact.carrier[0];
            let point = carrier
                .sample_geometry(first.span, &first.parameter)
                .unwrap()
                .map(|coordinate| coordinate.round().unwrap());
            if let Some(endpoint) = endpoint_index(point, end) {
                let count = &mut endpoint_rotations[endpoint];
                *count = count.wrapping_add(1);
                assert!(contact.carrier.iter().any(|sample| {
                    carrier
                        .chart_stored_point(&records, sample.span, &sample.parameter)
                        .unwrap()
                        == Some(true)
                }));
                assert_eq!(rotation.slots.len(), 3);
            } else {
                super::super::interfaces::assert_chart_through_fan(
                    [carrier, foreign],
                    contact,
                    rotation,
                    [end, [-end[0], end[1]]],
                );
            }
        }
        assert_eq!(
            endpoint_rotations,
            [1, 1],
            "reflection preserves both authored corner fans"
        );
        assert!(
            relation
                .rotations
                .iter()
                .all(|fan| fan.native_reversed == [false, true])
        );
        assert!(chart_hosts_complete(foreign, &relation.hosts).unwrap());
    }

    #[rstest::rstest]
    #[case::degrees_carrier(false)]
    #[case::radians_carrier(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn scaled_chart_diagonal_uses_the_held_affine_original_pair(#[case] reverse: bool) {
        use crate::crs::{SpaceCoordinateTransform, TransformOptions};
        let degrees = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let radians = Space::new(
            Frame::Crs(
                r#"GEOGCRS["Radians",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0,ANGLEUNIT["radian",1]],CS[ellipsoidal,2],AXIS["longitude",east,ORDER[1],ANGLEUNIT["radian",1]],AXIS["latitude",north,ORDER[2],ANGLEUNIT["radian",1]]]"#
                    .into(),
            ),
            GeometryModel::Chart,
        )
        .unwrap();
        let operation =
            SpaceCoordinateTransform::new(&radians, degrees.clone(), TransformOptions::default())
                .unwrap();
        let corner = operation
            .with_request(|held| held.map_sample_xy(Point::new_raw_xy(0.01, 0.01)))
            .unwrap();
        let mut batches = vec![
            CoverageBatch {
                rows: rows(&format!(
                    "POLYGON((0 0,{} 0,{} {},0 0))",
                    corner.x, corner.x, corner.y,
                ))
                .with_directed_regions(),
                space: degrees.clone(),
            },
            CoverageBatch {
                rows: rows("POLYGON((0 0,0.01 0.01,0 0.01,0 0))").with_directed_regions(),
                space: radians,
            },
        ];
        if reverse {
            batches.reverse();
        }
        let captured = CapturedCoverage::capture(batches, degrees).unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let relation = projection
            .with_pair(
                carrier,
                &mut ExpansionBudget::for_input("coverage", "scaled Chart diagonal"),
                |proposal, coordinates, _| {
                    let law = proposal
                        .chart_affine
                        .expect("the actual angular-unit map is affine");
                    assert!(!law.reversed()?);
                    assert!(std::ptr::addr_eq(law.coordinate_request(), coordinates));
                    let Some(relation) = proposal.retain_chart_relations(coordinates)? else {
                        panic!(
                            "scaled pair remains pending: {}",
                            chart_pair_diagnostic(&proposal, coordinates)?
                        );
                    };
                    Ok(ControlFlow::Break(relation))
                },
            )
            .unwrap();
        assert!(!relation.shared.is_empty());
        let records = carrier.chart_original_records().unwrap().unwrap();
        let end = if reverse {
            [0.01, 0.01]
        } else {
            [corner.x, corner.y]
        };
        let mut authored = [0_usize; 2];
        for rotation in &relation.rotations {
            let contact = &relation.contacts[rotation.contact];
            let first = &contact.carrier[0];
            let point = carrier
                .sample_geometry(first.span, &first.parameter)
                .unwrap()
                .map(|coordinate| coordinate.round().unwrap());
            let stored = contact.carrier.iter().any(|point| {
                carrier
                    .chart_stored_point(&records, point.span, &point.parameter)
                    .unwrap()
                    == Some(true)
            });
            if stored {
                let endpoint = endpoint_index(point, end).expect("stored original endpoint");
                let count = &mut authored[endpoint];
                *count = count.wrapping_add(1);
                assert_eq!(rotation.slots.len(), 3);
            } else {
                let foreign_end = if reverse {
                    [corner.x, corner.y]
                } else {
                    [0.01, 0.01]
                };
                super::super::interfaces::assert_chart_through_fan(
                    [carrier, foreign],
                    contact,
                    rotation,
                    [end, foreign_end],
                );
            }
        }
        assert_eq!(
            authored,
            [1, 1],
            "both actual original corner records retain their fans"
        );
        assert!(
            relation
                .rotations
                .iter()
                .all(|fan| fan.native_reversed == [false, false])
        );
        assert!(chart_hosts_complete(foreign, &relation.hosts).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn comparison_restriction_keeps_original_field_eligibility() {
        use crate::geometry::graph::ArealLayout;
        use crate::geometry::ordinates::{RootId, RootSourceData};
        use crate::geometry::space_conversion::regions::RegionSource as _;
        use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;

        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let originals = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows(
                    "POLYGON Z ((-10 0 11,0 0 12,0 1 13,-1 1 14,\
                     -1 2 15,-10 2 16,-10 0 11))",
                ),
                space: space.clone(),
            }],
            space.clone(),
        )
        .unwrap();
        let projection =
            ComparisonProjection::new_cartesian(&originals.groups[0], &space, &originals.runtime)
                .unwrap();
        let requested = RequestedImage::Bounded(
            vec![
                crate::geometry::Bounds::new_raw(-10.5, -0.5, -2.0, 2.5),
                crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0),
            ]
            .into_boxed_slice(),
        );
        let mut work = ExpansionBudget::for_input("coverage", "field demand");
        projection
            .with_image(&requested, &mut work, |image, _, _| {
                let root = RootId::from_index(1);
                let Some(RootSourceData::PlanarEdge(points)) =
                    originals.groups[0].source.catalog().source_root(root)
                else {
                    panic!("the retained field names the original polygon edge");
                };
                assert_eq!(points.map(|point| (point.x, point.y, point.z())), [
                    (0.0, 0.0, Some(12.0)),
                    (0.0, 1.0, Some(13.0))
                ],);
                macro_rules! inspect {
                    ($plan:ident) => {{
                        let source = &$plan.assignment.complex;
                        let recipients = &$plan.assignment.recipients;
                        let mut spans = Vec::new();
                        if let ArealLayout::Boundaries(walks) = &recipients.polygons[0].areal {
                            spans.extend(walks.iter().flat_map(|(_, walk)| {
                                walk.darts().iter().map(|dart| (dart / 2) as usize)
                            }));
                        }
                        spans.extend(
                            recipients
                                .fields
                                .spans
                                .iter()
                                .filter(|field| field.polygon == 0)
                                .map(|field| field.span),
                        );
                        let mut visits = 0;
                        for span in spans {
                            let dart = u32::try_from(span).unwrap().wrapping_mul(2);
                            if !source
                                .source_intervals(dart)?
                                .iter()
                                .any(|(candidate, _)| *candidate == root)
                            {
                                continue;
                            }
                            let Some(mapped) = $plan.assignment.image.span(span) else {
                                continue;
                            };
                            for sample in &mapped.samples {
                                let point = source
                                    .parameter_sampler(span, mapped.sampling, &sample.parameter)
                                    .sample_exact_xy()?;
                                let requests =
                                    source.request_span_point(dart, &point, CoordinateAxes::XYZ)?;
                                let requests = requests
                                    .requests
                                    .into_iter()
                                    .filter(|request| request.root() == root)
                                    .collect::<Vec<_>>();
                                source.visit_span_field_sources(
                                    span,
                                    mapped.sampling,
                                    &sample.parameter,
                                    &requests,
                                    |request, point| {
                                        assert_eq!(request.root(), root);
                                        assert_eq!(point.x, 0.0);
                                        assert!((0.0..=1.0).contains(&point.y));
                                        visits += 1;
                                        Ok(())
                                    },
                                )?;
                            }
                        }
                        assert!(
                            visits > 0,
                            "the retained polygon member must visit the original Z edge"
                        );
                    }};
                }
                match &image.region {
                    super::super::super::PreparedRegion::Planar(plan) => inspect!(plan),
                    super::super::super::PreparedRegion::PlanarView(plan) => inspect!(plan),
                    super::super::super::PreparedRegion::PlanarWindow(plan) => inspect!(plan),
                    super::super::super::PreparedRegion::PlanarQuotient(plan) => inspect!(plan),
                    super::super::super::PreparedRegion::Sites(_)
                    | super::super::super::PreparedRegion::ChartWindow(_)
                    | super::super::super::PreparedRegion::SphericalWindow(_)
                    | super::super::super::PreparedRegion::Chart(_)
                    | super::super::super::PreparedRegion::ChartCut(_)
                    | super::super::super::PreparedRegion::Spherical(_)
                    | super::super::super::PreparedRegion::SphericalAtlas(_) => {
                        panic!("the original and requested comparison are planar")
                    },
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn retained_foreign_germs_distinguish_equal_occupancy_carrier_holes() {
        use super::super::super::source_location::OriginalGeometryLocation;
        use super::super::interfaces::OriginalHostFaces;
        use crate::geometry::ordinates::RootSourceData;

        let crs = crs_arc_static("EPSG:3857");
        let target = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(
                        "POLYGON((0 0,20 0,20 10,0 10,0 0),\
                         (1 1,8 1,8 8,1 8,1 1),\
                         (11 1,18 1,18 8,11 8,11 1))",
                    ),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows(
                        "MULTIPOLYGON(((2 2,3 2,3 3,2 3,2 2)),\
                         ((12 2,13 2,13 3,12 3,12 2)))",
                    ),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new_cartesian(foreign, &carrier.space, &captured.runtime)
                .unwrap();
        let relations = projection
            .with_pair(
                carrier,
                &mut ExpansionBudget::for_input("coverage", "original hosts"),
                |proposal, _, _| {
                    Ok(ControlFlow::Break(
                        proposal.retain_exact_relations()?.unwrap(),
                    ))
                },
            )
            .unwrap();
        let mut holes = [Vec::new(), Vec::new()];
        for germ in &relations.hosts {
            let OriginalHostFaces::Sides([left, right]) = &germ.faces else {
                panic!("these foreign intervals have positive length");
            };
            assert_eq!(
                left, right,
                "foreign walls do not split carrier host identity"
            );
            let x = match &germ.foreign[0] {
                OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                    panic!("a Cartesian germ has no spherical station")
                },
                OriginalGeometryLocation::NativeSpan { span, parameter } => {
                    foreign.sample_geometry(*span, parameter).unwrap()[0]
                        .round()
                        .unwrap()
                },
                OriginalGeometryLocation::Root { root, .. } => {
                    let Some(RootSourceData::PlanarEdge(points)) =
                        foreign.source.catalog().source_root(*root)
                    else {
                        panic!("retained germs name actual original Cartesian roots");
                    };
                    points[0].x
                },
            };
            let component = usize::from(x > 10.0);
            if !holes[component].contains(left) {
                holes[component].push(*left);
            }
        }
        assert_eq!(holes[0].len(), 1);
        assert_eq!(holes[1].len(), 1);
        assert_ne!(
            holes[0], holes[1],
            "equal empty labels cannot merge distinct holes"
        );
        let directory = super::super::interface_cuts::OriginalInterfaceDirectory::new(
            &captured,
            vec![([0, 1], relations)],
        )
        .unwrap();
        let addresses = directory.samples().addresses(1).unwrap();
        let mut germs = 0;
        for (groups, germ) in directory.host_germs() {
            assert_eq!(groups, [0, 1]);
            assert!(germ.foreign.iter().all(|recipe| addresses.contains(recipe)));
            germs += 1;
        }
        assert!(
            germs > 0,
            "original host intent survives the held pair request"
        );
    }

    #[rstest::rstest]
    #[case::overlap(
        "POLYGON((0.001 0.0005,0.003 0.0005,0.003 0.0015,0.001 0.0015,0.001 0.0005))",
        true
    )]
    #[case::separated(
        "POLYGON((0.003 0.0005,0.004 0.0005,0.004 0.0015,0.003 0.0015,0.003 0.0005))",
        false
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn complete_affine_pair_support_is_an_exact_current_scope_relation(
        #[case] foreign_wkt: &str,
        #[case] overlap: bool,
    ) {
        let metres = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let kilometres = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=km +type=crs",
        )));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,2 0,2 2,0 2,0 0))"),
                    space: metres.clone(),
                },
                CoverageBatch {
                    rows: rows(foreign_wkt),
                    space: kilometres,
                },
            ],
            metres,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection = ComparisonProjection::new_cartesian(
            &captured.groups[1],
            &carrier.space,
            &captured.runtime,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original pair");
        projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                assert_eq!(
                    proposal
                        .exact_support()
                        .expect("the complete unit conversion retains exact planar geometry")
                        .has_overlap(),
                    overlap,
                );
                let retained = proposal.retain_exact_relations();
                if overlap {
                    let error = retained
                        .err()
                        .expect("exact open overlap rejects original coverage");
                    assert!(matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            GeometryErrorKind::InvalidCoverage { .. }
                        )
                    ));
                } else {
                    let retained =
                        retained?.expect("a separated exact pair owns its original relations");
                    assert!(retained.contacts.is_empty());
                    assert!(retained.shared.is_empty());
                }
                Ok(ControlFlow::Break(()))
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::unmatched("POLYGON((0 0,2000 0,2000 2000,0 2000,0 0))", false)]
    #[case::stored_on_both("POLYGON((0 0,2000 0,2000 1000,2000 2000,0 2000,0 0))", true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn exact_cross_group_matching_keeps_original_stored_nodes(
        #[case] carrier_wkt: &str,
        #[case] matched: bool,
    ) {
        let crs = crs_arc_static("EPSG:3857");
        let target = Space::planar(Frame::Crs(crs.clone()));
        let foreign_space = Space::new_planar(Some(crs), Some(2020.0)).unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(carrier_wkt),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((2000 1000,3000 500,3000 1500,2000 1000))"),
                    space: foreign_space,
                },
            ],
            target,
        )
        .unwrap();
        assert_eq!(
            captured.groups.len(),
            2,
            "complete Space identity retains the source epoch"
        );
        let carrier = &captured.groups[0];
        let projection = ComparisonProjection::new_cartesian(
            &captured.groups[1],
            &carrier.space,
            &captured.runtime,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original matching");
        projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                assert!(!proposal.exact_support().unwrap().has_overlap());
                assert_eq!(proposal.exact_vertex_matching(), Some(matched));
                if matched {
                    let retained = proposal.retain_exact_relations()?.unwrap();
                    assert!(!retained.contacts.is_empty());
                    assert_eq!(retained.rotations.len(), retained.contacts.len());
                    assert!(retained.rotations.iter().all(|rotation| {
                        rotation
                            .slots
                            .iter()
                            .flatten()
                            .any(|departure| departure.side == PairSide::Carrier)
                            && rotation
                                .slots
                                .iter()
                                .flatten()
                                .any(|departure| departure.side == PairSide::Foreign)
                    }));
                } else {
                    let error = proposal
                        .retain_exact_relations()
                        .err()
                        .expect("a generated T cut cannot become an original stored node");
                    assert!(matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            GeometryErrorKind::InvalidCoverage { .. }
                        )
                    ));
                }
                Ok(ControlFlow::Break(()))
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn exact_relations_keep_only_original_bindings_after_the_request_ends() {
        let crs = crs_arc_static("EPSG:3857");
        let target = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 0,2 0,2 1,1 1,1 0))"),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new_cartesian(foreign, &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "retained original pair");
        let retained = projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                Ok(ControlFlow::Break(
                    proposal.retain_exact_relations()?.unwrap(),
                ))
            })
            .unwrap();
        drop(projection);
        assert!(!retained.contacts.is_empty());
        assert!(!retained.shared.is_empty());
        assert_eq!(retained.rotations.len(), retained.contacts.len());
        assert!(
            retained
                .rotations
                .iter()
                .all(|rotation| rotation.slots.iter().any(|slot| slot.len() > 1))
        );
        let mut covered = ExactRational::zero();
        for interface in &retained.shared {
            let interval = interface.originals().carriers.first().unwrap();
            let delta = interval.parameters[1]
                .try_subtract(&interval.parameters[0])
                .unwrap();
            covered = covered
                .try_add(&if delta.try_cmp(&ExactRational::zero()).unwrap().is_lt() {
                    ExactRational::zero().try_subtract(&delta).unwrap()
                } else {
                    delta
                })
                .unwrap();
            let samples = interface.sample(&ExactRational::from_f64(0.5)).unwrap();
            let canonical = samples.carrier.first().unwrap();
            let point = carrier
                .sample_geometry(canonical.span, &canonical.parameter)
                .unwrap();
            assert_eq!(point[0], ExactRational::one());
            assert!(point[1].try_cmp(&ExactRational::zero()).unwrap().is_ge());
            assert!(point[1].try_cmp(&ExactRational::one()).unwrap().is_le());
            for root in samples.foreign.iter().flat_map(|sample| &sample.roots) {
                let RootSourceData::PlanarEdge(ends) =
                    foreign.source.catalog().source_root(root.root).unwrap()
                else {
                    panic!("the retained identity interval names original Cartesian edges");
                };
                assert_eq!(
                    interpolate_rational_segment(
                        &ends.map(|point| [
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ]),
                        &root.parameter,
                    )
                    .unwrap(),
                    point,
                );
            }
        }
        assert_eq!(covered, ExactRational::one());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn direct_pair_restricts_to_original_carrier_before_foreign_projection() {
        let geographic = Frame::Crs(crs_arc_static("+proj=longlat +R=1 +type=crs"));
        let source = Space::new(geographic, GeometryModel::Chart).unwrap();
        let carrier_space = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +lat_0=0 +lon_0=0 +R=1 +units=m +type=crs",
        )));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((-0.1 -0.1,0.1 -0.1,0.1 0.1,-0.1 0.1,-0.1 -0.1))"),
                    space: carrier_space,
                },
                CoverageBatch {
                    rows: rows("POLYGON((170 0,175 0,175 1,170 1,170 0))").with_directed_regions(),
                    space: source.clone(),
                },
            ],
            source,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        assert!(!foreign.geometry.interfaces.is_empty());
        let projection =
            ComparisonProjection::new_cartesian(foreign, &carrier.space, &captured.runtime)
                .unwrap();
        projection
            .operation
            .coordinates
            .with_request(|coordinates| {
                let error = coordinates
                    .map_sample_xy(Point::new_raw_xy(172.0, 0.5))
                    .expect_err("the unrelated original lies behind this carrier's native horizon");
                assert!(
                    matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
                    ),
                    "the native horizon is a typed coordinate-domain failure: {error:?}",
                );
                Ok(())
            })
            .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "original pair");
        projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                assert!(matches!(
                    proposal.requested_image,
                    RequestedImage::Bounded(bounds) if !bounds.is_empty()
                ));
                assert!(proposal.source.source_has_no_area());
                let PairNative::Observed {
                    represented_support,
                    foreign_seed,
                    ..
                } = proposal.native
                else {
                    panic!("a complete forward interaction scope has a native drawing");
                };
                assert!(matches!(foreign_seed, Some(PairSeed { inside: false, .. })));
                let PairSupportAttempt::Admitted(support) = represented_support else {
                    panic!("an empty current foreign view supplies its own unoccupied background");
                };
                assert!(!support.has_overlap());
                Ok(ControlFlow::Break(()))
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn raw_kernel_displacement_keeps_a_positive_original_comparison_face() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("+proj=longlat +R=1 +type=crs")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +lat_0=0 +lon_0=0 +R=1 +x_0=1e20 +type=crs",
        )));
        let left = 1e20_f64;
        let right = left.next_up();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({left} -1,{right} -1,{right} 1,{left} 1,{left} -1))",
                    )),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((0.001 0,0.002 0,0.001 0.001,0.001 0))")
                        .with_directed_regions(),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection = ComparisonProjection::new_cartesian(
            &captured.groups[1],
            &carrier.space,
            &captured.runtime,
        )
        .unwrap();
        projection
            .operation
            .coordinates
            .with_request(|coordinates| {
                let point = Point::new_raw_xy(0.001, 0.0);
                let observed = coordinates.map_sample_xy(point)?;
                assert_eq!(
                    observed.x, left,
                    "absolute native publication loses the interior displacement",
                );
                let Some(crate::crs::RawCoordinateSample::Conditioned(position)) = coordinates
                    .raw_conditioned_sample(
                        &[
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ],
                        crate::geometry::ZOrdinate(None),
                    )?
                else {
                    panic!("the actual Gnomonic kernel retains its complete false-origin suffix");
                };
                let offset = position.xy[0].try_subtract(&ExactRational::from_f64(left))?;
                assert!(offset.try_cmp(&ExactRational::zero())?.is_gt());
                assert!(
                    position.xy[0]
                        .try_cmp(&ExactRational::from_f64(right))?
                        .is_lt(),
                );
                assert!(
                    offset
                        .try_cmp(
                            &position.working_resolution[0]
                                .try_product(&ExactRational::from_f64(100.0))?,
                        )?
                        .is_gt(),
                    "the retained displacement exceeds the actual raw working quantum",
                );
                Ok(())
            })
            .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "raw comparison face");
        projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                assert!(
                    proposal.exact_support().is_none(),
                    "raw native samples cannot claim a complete affine source relation",
                );
                assert!(proposal.retain_exact_relations()?.is_none());
                let PairNative::Observed {
                    represented_support,
                    ..
                } = proposal.native
                else {
                    panic!("available raw finalization must preserve this positive face");
                };
                let PairSupportAttempt::Admitted(support) = represented_support else {
                    panic!("the original rectangle contains the complete finite triangle image");
                };
                assert!(support.has_overlap());
                Ok(ControlFlow::Break(()))
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::empty_carrier(false)]
    #[case::full_carrier(true)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and geographic construction"
    )]
    fn original_uniform_carrier_seeds_do_not_require_a_fabricated_outline(#[case] full: bool) {
        let (carrier_space, foreign_space, shape) = if full {
            let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
            (
                Space::new(frame.clone(), GeometryModel::Chart).unwrap(),
                Space::new(frame, GeometryModel::Spherical).unwrap(),
                Shape::Polygon(Polygon::full()),
            )
        } else {
            let crs = crs_arc_static("EPSG:3857");
            (
                Space::planar(Frame::Crs(crs.clone())),
                Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                Shape::typed_empty(GeometryKind::Polygon, CoordinateAxes::XY),
            )
        };
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: row(shape),
                    space: carrier_space.clone(),
                },
                CoverageBatch {
                    rows: if full {
                        rows("POLYGON((10 10,20 10,20 20,10 20,10 10))").with_directed_regions()
                    } else {
                        rows("POLYGON((10 10,20 10,20 20,10 20,10 10))")
                    },
                    space: foreign_space,
                },
            ],
            carrier_space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        assert!(carrier.geometry.interfaces.is_empty());
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                let PairNative::Observed {
                    carrier_seed,
                    represented_support,
                    ..
                } = proposal.native
                else {
                    panic!("a finite foreign rectangle has no long native proxy");
                };
                let seed = carrier_seed.expect("the original carrier has a uniform known state");
                assert_eq!(seed.side, PairSide::Carrier);
                assert_eq!(seed.inside, full);
                let PairSupportAttempt::Admitted(support) = represented_support else {
                    panic!("unchanged original Full/Empty states seed the native face dual");
                };
                assert_eq!(support.has_overlap(), full);
                Ok(ControlFlow::Break(()))
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and geographic construction"
    )]
    fn identity_full_foreign_keeps_its_source_owned_background() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let spherical = Space::new(frame, GeometryModel::Spherical).unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: row(Shape::typed_empty(
                        GeometryKind::Polygon,
                        CoordinateAxes::XY,
                    )),
                    space: chart.clone(),
                },
                CoverageBatch {
                    rows: row(Shape::Polygon(Polygon::full())),
                    space: spherical,
                },
            ],
            chart,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        projection
            .with_pair(
                carrier,
                &mut ExpansionBudget::for_input("coverage", "foreign Full background"),
                |proposal, coordinates, _| {
                    let PairNative::Observed {
                        drawing,
                        represented_support,
                        ..
                    } = &proposal.native
                    else {
                        panic!("the same-frame Full source must reach its native drawing");
                    };
                    let seed = foreign_full_background(
                        proposal.source,
                        foreign,
                        coordinates,
                        proposal.requested_image,
                        drawing,
                    )
                    .expect("the actual unchanged Full source supplies its own background");
                    assert_eq!(seed.side, PairSide::Foreign);
                    assert!(seed.inside);
                    let PairSupportAttempt::Admitted(support) = represented_support else {
                        panic!("the actual Empty/Full pair must retain both source states");
                    };
                    assert!(!support.has_overlap());
                    assert!(support.operands[1].face(0, seed.face));
                    assert!(
                        foreign_full_background(
                            proposal.source,
                            foreign,
                            coordinates,
                            &RequestedImage::Bounded(Box::new([])),
                            drawing,
                        )
                        .is_none(),
                        "a bounded selection cannot issue a whole-domain Full fact"
                    );
                    Ok(ControlFlow::Break(()))
                },
            )
            .unwrap();
    }

    #[rstest::rstest]
    #[case::single_scope(false)]
    #[case::joint_scope(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn direct_pair_pass_reconstructs_contact_and_shared_station_ports_together(
        #[case] joint_scope: bool,
    ) {
        let crs = crs_arc_static("EPSG:3857");
        let target = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 0,2 0,2 1,1 1,1 0))"),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new(foreign, &carrier.space, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        let mut inspect = |proposal: PairProposal<'_, '_, '_, '_>,
                           _: &SpaceCoordinateRequest<'_>,
                           _: &mut ExpansionBudget|
         -> Result<ControlFlow<(), Vec<MappedSampleRequest>>> {
            let PairNative::Observed {
                drawing,
                carrier_seed,
                represented_support,
                contacts,
                outcomes,
                shared,
                carrier_refinement,
                neighborhoods,
                neighborhood_index,
                foreign_refinement,
                ..
            } = proposal.native
            else {
                panic!("finite adjacent rectangles need no native proxy refinement");
            };
            assert!(!contacts.is_empty());
            assert!(outcomes.len() > contacts.len());
            assert!(
                outcomes
                    .iter()
                    .all(|outcome| matches!(outcome, JointProbeOutcome::Common { .. }))
            );
            assert_eq!(shared.len(), 1);
            assert!(carrier_seed.is_none());
            assert!(neighborhood_index.is_none());
            let [SharedInterval::ExactIdentity(interval)] = shared else {
                panic!("matching whole Cartesian identity intervals have analytic authority");
            };
            assert!(!interval.originals().foreign.is_empty());
            assert!(carrier_refinement.is_empty());
            assert!(neighborhoods.refinement.is_empty());
            assert!(neighborhoods.unknown.is_empty());
            let native_feedback = drawing.foreign_feedback::<Point>(
                carrier,
                proposal.foreign,
                proposal.source,
                proposal.chords,
            )?;
            assert!(
                native_feedback.is_empty(),
                "existing endpoints and shared-interval probes are not fresh crossings"
            );
            assert!(foreign_refinement.is_empty());
            let PairSupportAttempt::Admitted(support) = represented_support else {
                panic!("the adjacent source boundaries establish both finite face states");
            };
            assert!(!support.has_overlap());
            Ok(ControlFlow::Break(()))
        };
        if joint_scope {
            crate::crs::SpaceCoordinateTransform::with_requests(
                &[
                    &projection.operation.coordinates,
                    &carrier.render.coordinates,
                ],
                |requests| {
                    projection.with_held_pair(carrier, &requests[0], &mut work, &mut inspect)
                },
            )
            .unwrap();
        } else {
            projection.with_pair(carrier, &mut work, inspect).unwrap();
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn scoped_image_consumer_can_refine_and_observe_a_stall_on_the_same_held_attempt() {
        let crs = crs_arc_static("EPSG:3857");
        let space = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                    space: space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 0,2 0,2 1,1 1,1 0))"),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
            ],
            space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        let mut charged = None;
        let mut request_owner = None;
        let overlap = projection
            .with_pair(carrier, &mut work, |proposal, coordinates, work| {
                let owner = std::ptr::from_ref(coordinates).addr();
                if let Some(progress) = proposal.consumer_progress {
                    assert_eq!(request_owner, Some(owner));
                    assert!(
                        !progress.geometry_changed(),
                        "an already retained endpoint does not change the mapped drawing"
                    );
                    assert!(work.used() >= charged.unwrap());
                    let PairNative::Observed {
                        represented_support: PairSupportAttempt::Admitted(support),
                        ..
                    } = proposal.native
                    else {
                        panic!("a stalled optional request does not discard the valid native pair");
                    };
                    return Ok(ControlFlow::Break(support.has_overlap()));
                }
                request_owner = Some(owner);
                work.add(3)?;
                charged = Some(work.used());
                let request = {
                    let query = proposal
                        .source
                        .source_interval_queries()
                        .next()
                        .expect("the source polygon lends actual interval queries")?;
                    let edge = query.mapped_chord();
                    let near = proposal.chords[edge]
                        .native_points()
                        .expect("this native feedback control has finite chord endpoints")[0];
                    let _scoped_image = query.coordinate_image(coordinates)?;
                    MappedSampleRequest::Curve { edge, near }
                };
                // The image loan has ended. Owned current-proposal feedback can
                // now return to the SAME correction owner without escaping it.
                Ok(ControlFlow::Continue(vec![request]))
            })
            .unwrap();
        assert!(
            !overlap,
            "the original rectangles touch without overlapping"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn carrier_feedback_subdivides_derived_inputs_with_original_span_parameters() {
        let crs = crs_arc_static("EPSG:3857");
        let space = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows("POLYGON((0 0,1 0,1 1,0 1,0 0))"),
                    space: space.clone(),
                },
                CoverageBatch {
                    rows: rows("POLYGON((1 0,2 0,2 1,1 1,1 0))"),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
            ],
            space,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let span = carrier
            .geometry
            .interfaces
            .iter()
            .find(|interface| {
                [ExactRational::zero(), ExactRational::one()]
                    .iter()
                    .all(|parameter| {
                        carrier.sample_geometry(interface.span, parameter).unwrap()[0]
                            == ExactRational::one()
                    })
            })
            .unwrap()
            .span;
        let request = InputRefinement {
            origin: IntervalOrigin::Carrier {
                span,
                parameters: [ExactRational::from_f64(0.25), ExactRational::from_f64(0.75)],
            },
            near: [1.0, 0.5].map(ExactRational::from_f64),
        };
        let mut cuts = CarrierCuts::new(carrier);
        assert!(cuts.refine(std::slice::from_ref(&request)).unwrap());
        assert!(!cuts.refine(std::slice::from_ref(&request)).unwrap());
        let endpoint = InputRefinement {
            origin: IntervalOrigin::Carrier {
                span,
                parameters: [ExactRational::zero(), ExactRational::one()],
            },
            near: [1.0, 0.0].map(ExactRational::from_f64),
        };
        assert!(!cuts.refine(&[endpoint]).unwrap());
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    let intervals = projection::chords(&prepared, coordinates)?;
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &cuts,
                        &intervals,
                        &projection::sites(&prepared, &captured.groups[1].source, coordinates)?,
                        Vec::new(),
                    )?
                    else {
                        panic!("a Cartesian source subdivision needs no angular refinement");
                    };
                    let mut ranges = Vec::new();
                    for shared in drawing.shared_spans()? {
                        for input in shared.uses {
                            if let IntervalOrigin::Carrier {
                                span: original,
                                parameters,
                            } = &input.binding.origin
                            {
                                assert_eq!(*original, span);
                                ranges.push(parameters.clone());
                            }
                        }
                    }
                    try_sort_by(&mut ranges, |first, last| first[0].try_cmp(&last[0]))?;
                    assert_eq!(ranges, [
                        [ExactRational::zero(), ExactRational::from_f64(0.5)],
                        [ExactRational::from_f64(0.5), ExactRational::one()],
                    ]);
                    let PairSupportAttempt::Admitted(support) = drawing.support(&[])? else {
                        panic!("source subdivision must retain the original side correspondence");
                    };
                    assert!(!support.has_overlap());
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn whole_identity_interface_retains_a_nondyadic_original_subrange() {
        let crs = crs_arc_static("EPSG:3857");
        let target = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(
                        "POLYGON((1000000000000000 0,1000000000000003 3,\
                         1000000000000000 3,1000000000000000 0))",
                    ),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows(
                        "POLYGON((1000000000000002 2,1000000000000003 2,\
                         1000000000000003 3,1000000000000002 2))",
                    ),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let projection =
            ComparisonProjection::new(&captured.groups[1], &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        let retained = projection
            .with_pair(carrier, &mut work, |proposal, _, _| {
                let PairNative::Observed {
                    shared,
                    represented_support,
                    ..
                } = proposal.native
                else {
                    panic!("finite Cartesian source intervals need no angular subdivision");
                };
                let [SharedInterval::ExactIdentity(interval)] = shared else {
                    panic!("the common straight subpath needs whole-interval identity authority");
                };
                let [original] = interval.originals().carriers.as_slice() else {
                    panic!("the shared diagonal belongs to one original carrier span");
                };
                let [start, end] = &original.parameters;
                let difference = end.try_subtract(start)?;
                let width = if difference.try_cmp(&ExactRational::zero())?.is_lt() {
                    ExactRational::zero().try_subtract(&difference)?
                } else {
                    difference
                };
                let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                assert_eq!(width, third);
                let PairSupportAttempt::Admitted(support) = represented_support else {
                    panic!("opposite original sides compose without positive overlap");
                };
                assert!(!support.has_overlap());
                Ok(ControlFlow::Break(interval.clone()))
            })
            .unwrap();
        assert!(!retained.originals().carriers.is_empty());
        assert!(
            retained.originals().foreign.iter().all(|interval| {
                captured.groups[1]
                    .source
                    .catalog()
                    .source_root(interval.root)
                    .is_some()
            }),
            "only immutable original references survive the held request"
        );
        let sample = retained.sample(&ExactRational::from_f64(0.5)).unwrap();
        let [original] = sample.carrier.as_slice() else {
            panic!("shared stationing retains the one original carrier");
        };
        let point = carrier
            .sample_geometry(original.span, &original.parameter)
            .unwrap();
        assert_eq!(point, [
            ExactRational::from_f64(1e15 + 2.5),
            ExactRational::from_f64(2.5),
        ]);
        assert!(!sample.foreign[0].roots.is_empty());
    }
}
