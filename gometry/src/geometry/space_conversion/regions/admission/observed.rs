//! Common-bank and selected-source domain admission on one held request.
//!
//! Native first-success laws consume the original observation and complete
//! current-source covers. Geometry and independent field pieces qualify
//! separately; neither a successful point nor a common orientation suffices.
//! Conditional domains also require current closed-support membership and
//! complete boundary/input clearance, not admission of a forbidden hull.

use std::collections::BTreeMap;

use super::{
    DemandPiece, DemandRole, MappedGeographicReference, PiecePreimage, RegionReference,
    RegionSource, RegionalSite, Result, SourceObligations, SourceView, SpaceCoordinateRequest,
    TargetAdmission, TopologyDomain, empty_current_admission,
};
use crate::crs::{
    CoordinateDomainRelation, CoordinateMapDomain, CoordinateMapUse, CoordinateObservation,
};
use crate::geometry::graph::{ArealLayout, CellTopology as _, forward_dart, selected_layout};
use crate::geometry::space_conversion::regions::field_interest::PolygonFieldInterest;
use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
use crate::geometry::{Bounds, BulkRTree, Point};

mod input_products;

/// Source-admission probes on one held request, shared by real family actions.
///
/// Only inputs actually needed for admission enter this directory. Both success
/// and failure keep their full original trace; a failed terminal output never
/// acquires XY from its successful prefix.
pub(super) struct AdmissionProbes<'map, 'request> {
    coordinates: &'map SpaceCoordinateRequest<'request>,
    inputs: BTreeMap<[u64; 2], usize>,
    observations: Vec<SourceProbe<'map, 'request>>,
    /// Genuine current geometry inputs, prepared only for observed box queries.
    geometry_inputs: Option<BulkRTree<[f64; 2]>>,
    /// Active per-use field inputs, independent of selected geometry inputs.
    field_inputs: Option<BulkRTree<[f64; 2]>>,
}

/// Whether failure belongs to required input or still awaits bounded exclusion.
#[derive(Clone, Copy)]
enum ProbeRequirement {
    Required,
    MayBeExcluded,
}

enum SourceProbe<'map, 'request> {
    Successful(CoordinateObservation<'map, 'request>),
    Failed(CoordinateObservation<'map, 'request, Result<Point>>),
}

impl<'map, 'request> AdmissionProbes<'map, 'request> {
    pub(super) const fn new(coordinates: &'map SpaceCoordinateRequest<'request>) -> Self {
        Self {
            coordinates,
            inputs: BTreeMap::new(),
            observations: Vec::new(),
            geometry_inputs: None,
            field_inputs: None,
        }
    }

    /// Observe this actual geometry-policy XY input once, preserving its spelling.
    pub(super) fn observe(&mut self, point: Point) -> Result<usize> {
        Self::observe_into(
            self.coordinates,
            &mut self.inputs,
            &mut self.observations,
            point,
        )
    }

    /// Retained failures need an actual exclusion/required-use action before admission.
    pub(super) fn has_failed_observations(&self) -> bool {
        self.observations
            .iter()
            .any(|probe| matches!(probe, SourceProbe::Failed(_)))
    }

    fn observe_into(
        coordinates: &'map SpaceCoordinateRequest<'request>,
        inputs: &mut BTreeMap<[u64; 2], usize>,
        observations: &mut Vec<SourceProbe<'map, 'request>>,
        point: Point,
    ) -> Result<usize> {
        let point = Point::new_raw_xy(point.x, point.y);
        let key = [point.x.to_bits(), point.y.to_bits()];
        if let Some(&index) = inputs.get(&key) {
            return Ok(index);
        }
        let observation = match coordinates
            .observe_source_execution(point)?
            .into_successful()
        {
            Ok(observation) => SourceProbe::Successful(observation),
            Err(observation) => SourceProbe::Failed(observation),
        };
        let index = observations.len();
        observations.push(observation);
        inputs.insert(key, index);
        Ok(index)
    }

    /// Inspect an index issued by this attempt's probe directory.
    #[expect(
        clippy::indexing_slicing,
        reason = "probe indices remain in the issuing directory until a terminal error is taken"
    )]
    const fn probe_at<'a>(
        observations: &'a [SourceProbe<'map, 'request>],
        index: usize,
    ) -> &'a SourceProbe<'map, 'request> {
        &observations[index]
    }

    /// Prepare actual inputs once for the current source role and active scopes.
    fn prepare_inputs(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: Option<&super::super::SelectedLayout>,
        fields: Option<&PolygonFieldInterest>,
        role: DemandRole,
    ) -> Result<bool> {
        match role {
            DemandRole::Geometry if self.geometry_inputs.is_none() => {
                let Some(layout) = layout else {
                    return Ok(false);
                };
                let mut nodes = layout.points.clone();
                for walk in &layout.lines {
                    nodes.extend(walk.nodes(source));
                }
                if let ArealLayout::Boundaries(walks) = &layout.areal {
                    for (_, walk) in walks {
                        nodes.extend(walk.nodes(source));
                    }
                }
                nodes.sort_unstable();
                nodes.dedup();
                let mut inputs = Vec::with_capacity(nodes.len());
                for node in nodes {
                    super::super::sampling::visit_geometry_inputs(
                        &source.site_sampler(node),
                        |point| inputs.push([point.x, point.y]),
                    )?;
                }
                self.geometry_inputs = Some(native_input_tree(inputs));
            },
            DemandRole::Field if self.field_inputs.is_none() => {
                let Some(fields) = fields else {
                    return Ok(false);
                };
                let mut nodes = super::FieldNodeCovers::new(source, fields);
                let members = nodes.members.iter().copied().collect::<Vec<_>>();
                let mut inputs = Vec::new();
                for (node, polygon) in members {
                    if let Some(points) = nodes.node_inputs(node, polygon)? {
                        inputs.extend(points.iter().map(|point| [point.x, point.y]));
                    }
                }
                self.field_inputs = Some(native_input_tree(inputs));
            },
            DemandRole::Geometry | DemandRole::Field => {},
        }
        Ok(true)
    }

    /// Query a piece using genuine input nominations inside that SAME source box.
    ///
    /// The index contains current source samples, never invented box centers.
    /// Native qualification still owns eligibility and common-bank facts. Failed
    /// bounded nominations keep their original trace until exclusion or failure.
    fn with_piece_probe<T>(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        fields: Option<&PolygonFieldInterest>,
        role: DemandRole,
        bounds: Bounds,
        requirement: ProbeRequirement,
        mut query: impl FnMut(&CoordinateObservation<'map, 'request>) -> Result<Option<T>>,
    ) -> Result<Option<(usize, T)>> {
        if !self.prepare_inputs(source, Some(layout), fields, role)? {
            return Ok(None);
        }
        let tree = match role {
            DemandRole::Geometry => self.geometry_inputs.as_ref(),
            DemandRole::Field => self.field_inputs.as_ref(),
        }
        .expect("this source role prepared its input nominations");
        let envelope = rstar::AABB::from_corners([bounds.minx(), bounds.miny()], [
            bounds.maxx(),
            bounds.maxy(),
        ]);
        for &[x, y] in tree.locate_in_envelope_intersecting(envelope) {
            let index = Self::observe_into(
                self.coordinates,
                &mut self.inputs,
                &mut self.observations,
                Point::new_raw_xy(x, y),
            )?;
            match Self::probe_at(&self.observations, index) {
                SourceProbe::Successful(observation) => {
                    return Ok(query(observation)?.map(|result| (index, result)));
                },
                SourceProbe::Failed(_) => match requirement {
                    ProbeRequirement::Required => {
                        return Err(Self::take_error_from(
                            &mut self.inputs,
                            &mut self.observations,
                            index,
                        ));
                    },
                    ProbeRequirement::MayBeExcluded => {},
                },
            }
        }
        Ok(None)
    }

    /// Observe required endpoint inputs once, retaining each exact source probe.
    pub(super) fn observe_required_role(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: Option<&super::super::SelectedLayout>,
        fields: Option<&PolygonFieldInterest>,
        role: DemandRole,
    ) -> Result<()> {
        if !self.prepare_inputs(source, layout, fields, role)? {
            return Ok(());
        }
        let tree = match role {
            DemandRole::Geometry => self.geometry_inputs.as_ref(),
            DemandRole::Field => self.field_inputs.as_ref(),
        }
        .expect("this required role has prepared its actual inputs");
        for &[x, y] in tree {
            let index = Self::observe_into(
                self.coordinates,
                &mut self.inputs,
                &mut self.observations,
                Point::new_raw_xy(x, y),
            )?;
            if matches!(
                Self::probe_at(&self.observations, index),
                SourceProbe::Failed(_)
            ) {
                return Err(Self::take_error_from(
                    &mut self.inputs,
                    &mut self.observations,
                    index,
                ));
            }
        }
        Ok(())
    }

    /// Retain a source-issued required interior and reuse any existing probe.
    pub(super) fn observe_required_interior(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        point: Point,
    ) -> Result<()> {
        self.prepare_inputs(source, Some(layout), None, DemandRole::Geometry)?;
        self.geometry_inputs
            .as_mut()
            .expect("the current geometry input index exists")
            .insert([point.x, point.y]);
        let index = self.observe(point)?;
        if matches!(
            Self::probe_at(&self.observations, index),
            SourceProbe::Failed(_)
        ) {
            return Err(Self::take_error_from(
                &mut self.inputs,
                &mut self.observations,
                index,
            ));
        }
        Ok(())
    }

    /// Retain the successful probe which qualifies this complete required piece.
    pub(super) fn qualified_piece(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        fields: Option<&PolygonFieldInterest>,
        role: DemandRole,
        bounds: Bounds,
    ) -> Result<Option<usize>> {
        let coordinates = self.coordinates;
        self.with_piece_probe(
            source,
            layout,
            fields,
            role,
            bounds,
            ProbeRequirement::Required,
            |observation| {
                if matches!(role, DemandRole::Field) {
                    return Ok(complete_field_box(coordinates, bounds, observation)?.then_some(()));
                }
                let piece = [(bounds, observation)];
                match coordinates.target_domain() {
                    TopologyDomain::Cartesian => {
                        Ok(complete_geometry_boxes(coordinates, piece)?.map(|_| ()))
                    },
                    TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => coordinates
                        .coordinate_geographic_boxes_regularity(piece.iter().copied())?
                        .map(|proof| proof.reversed().map(|_| ()))
                        .transpose(),
                }
            },
        )
        .map(|probe| probe.map(|(index, ())| index))
    }

    /// Query a finite-success image without treating an excluded failure as final.
    pub(super) fn piece_image(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        fields: Option<&PolygonFieldInterest>,
        role: DemandRole,
        bounds: Bounds,
    ) -> Result<Option<crate::crs::CoordinateBoxImage<'map>>> {
        let coordinates = self.coordinates;
        self.with_piece_probe(
            source,
            layout,
            fields,
            role,
            bounds,
            ProbeRequirement::MayBeExcluded,
            |observation| coordinates.coordinate_box_image_observed(bounds, observation),
        )
        .map(|probe| probe.map(|(_, image)| image))
    }

    /// Inspect a complete finite-success preimage using this piece's own probe.
    ///
    /// Outer absence is unavailable; a present empty answer proves exclusion.
    /// This does not admit the retained domain or invent target XY on failure.
    pub(super) fn piece_preimage(
        &mut self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        fields: Option<&PolygonFieldInterest>,
        piece: DemandPiece,
        target: Bounds,
    ) -> Result<Option<PiecePreimage>> {
        let coordinates = self.coordinates;
        self.with_piece_probe(
            source,
            layout,
            fields,
            piece.role,
            piece.bounds,
            ProbeRequirement::MayBeExcluded,
            |observation| {
                let Some(cover) = coordinates.coordinate_source_cover_observed(
                    piece.bounds,
                    target,
                    observation,
                )?
                else {
                    return Ok(None);
                };
                Ok(Some(PiecePreimage::restricted(
                    cover.source_bounds()?,
                    piece.bounds,
                )))
            },
        )
        .map(|probe| probe.map(|(_, bounds)| bounds))
    }

    /// Consume a terminal failure and keep the coordinate-to-probe map aligned.
    fn take_error_from(
        inputs: &mut BTreeMap<[u64; 2], usize>,
        observations: &mut Vec<SourceProbe<'map, 'request>>,
        index: usize,
    ) -> crate::error::Error {
        let last = observations.len().wrapping_sub(1);
        let observation = observations.swap_remove(index);
        inputs.retain(|_, current| {
            if *current == index {
                return false;
            }
            if *current == last {
                *current = index;
            }
            true
        });
        match observation {
            SourceProbe::Failed(observation) => observation
                .into_outcome()
                .expect_err("only an actual failed source probe selects an error"),
            SourceProbe::Successful(_) => unreachable!("a successful probe is not a native error"),
        }
    }

    /// Borrow the successful trace for a probe from this attempt, if it succeeded.
    pub(super) fn successful(
        &self,
        index: usize,
    ) -> Option<&CoordinateObservation<'map, 'request>> {
        match Self::probe_at(&self.observations, index) {
            SourceProbe::Successful(observation) => Some(observation),
            SourceProbe::Failed(_) => None,
        }
    }

    /// Borrow the full trace without erasing an original execution failure.
    pub(super) fn view(&self, index: usize) -> SourceProbeView<'_, 'map, 'request> {
        match Self::probe_at(&self.observations, index) {
            SourceProbe::Successful(observation) => SourceProbeView::Successful(observation),
            SourceProbe::Failed(observation) => SourceProbeView::SourceExecution(observation),
        }
    }

    /// End the attempt with the selected authentic terminal failure.
    pub(super) fn into_error(self, index: usize) -> crate::error::Error {
        match self
            .observations
            .into_iter()
            .nth(index)
            .expect("the current source probe exists")
        {
            SourceProbe::Failed(observation) => observation
                .into_outcome()
                .expect_err("only an actual failed probe selects a terminal error"),
            SourceProbe::Successful(_) => unreachable!("a successful probe is not a native error"),
        }
    }
}

/// Compact repeated XY nominations, preserving literal signed-zero inputs.
///
/// These are execution inputs only; original rows and their field weights stay
/// with their own source bindings, independently of this admission index.
fn native_input_tree(mut inputs: Vec<[f64; 2]>) -> BulkRTree<[f64; 2]> {
    inputs.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]).then_with(|| a[1].total_cmp(&b[1])));
    inputs.dedup_by(|a, b| a.map(f64::to_bits) == b.map(f64::to_bits));
    BulkRTree::bulk_load_with_params(inputs)
}

/// A short loan of one authentic source probe, before or after success conversion.
#[derive(Clone, Copy)]
pub(super) enum SourceProbeView<'probe, 'map, 'request> {
    SourceExecution(&'probe CoordinateObservation<'map, 'request, Result<crate::geometry::Point>>),
    Successful(&'probe CoordinateObservation<'map, 'request>),
}

impl SourceProbeView<'_, '_, '_> {
    pub(super) const fn failed(self) -> bool {
        match self {
            Self::SourceExecution(observation) => observation.outcome().is_err(),
            Self::Successful(_) => false,
        }
    }
}

impl SourceObligations {
    /// Qualify complete unchanged nonareal geometry on one original curve bank.
    ///
    /// Called only for a Whole request: every observed input is genuinely required.
    /// Native normal-cone domain and original-carrier injection are separate
    /// facts on the SAME held loan. No areal orientation or field credit follows.
    pub(super) fn try_original_curve_geometry(
        &self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        probes: &mut AdmissionProbes<'_, '_>,
    ) -> Result<bool> {
        let Self::Inspect { selection, .. } = self else {
            return Ok(false);
        };
        if !matches!(
            probes.coordinates.target_domain(),
            TopologyDomain::Cartesian
        ) {
            return Ok(false);
        }
        let current = source.geometry_selection()?;
        if current.faces != selection.faces
            || current.spans != selection.spans
            || current.nodes != selection.nodes
        {
            return Ok(false);
        }
        let Some(curve) = super::super::source_location::CurrentSphericalCurve::collect(source)?
        else {
            return Ok(false);
        };
        // Curve admission needs complete actual input enclosures, not an
        // aggregate normal-sphere box's rectangular transport capability.
        // This owner covers every selected span's declared sampler, genuine
        // endpoint positioning and selected singleton on the current sheet.
        let Some(input_uses) = self.angular_selected_uses(source, probes.coordinates)? else {
            return Ok(false);
        };
        let selected = source.closed_geometry_selection()?;
        // Whole requests own every selected literal/singleton input. Preserve
        // their actual native errors independently of the continuous cone law.
        for (node, &selected) in selected.nodes.iter().enumerate() {
            if selected {
                let node = u32::try_from(node).expect("admitted original spherical node");
                probes.observe_required_interior(
                    source,
                    layout,
                    source.site_sampler(node).sample_xy()?,
                )?;
            }
        }
        let coordinates = probes.coordinates;
        let mut observed_uses = Vec::with_capacity(input_uses.len());
        for use_ in input_uses {
            let Some((index, ())) = probes.with_piece_probe(
                source,
                layout,
                None,
                DemandRole::Geometry,
                use_.bounds,
                ProbeRequirement::Required,
                |_| Ok(Some(())),
            )?
            else {
                return Ok(false);
            };
            observed_uses.push((use_, index));
        }
        let uses = observed_uses.iter().map(|(use_, index)| {
            (
                use_.bounds,
                Some(
                    probes
                        .successful(*index)
                        .expect("the actual use has its successful probe"),
                ),
            )
        });
        let Some(loan) = coordinates.selected_map_domain(uses, CoordinateMapUse::Geometry)? else {
            return Ok(false);
        };
        for (use_, _) in &observed_uses {
            let Some(interval) = &use_.interval else {
                continue;
            };
            if loan.relation(use_.bounds)? == CoordinateDomainRelation::Allowed {
                continue;
            }
            if !matches!(interval.sampling, super::super::SpanSampling::Native) {
                return Ok(false);
            }
            let Some(components) = curve
                .source()
                .carrier_component_bounds((interval.dart / 2) as usize)?
            else {
                return Ok(false);
            };
            let arc =
                crate::crs::CoordinateNormalArc::from_component_bounds(use_.bounds, components);
            if loan.relation_normal_arc(&arc)?.native_domain != CoordinateDomainRelation::Allowed {
                return Ok(false);
            }
        }
        let pair = curve
            .pair_for(source)
            .expect("the complete curve proof borrows this current source");
        loan.has_original_spherical_curve_bank(pair)
    }

    /// Supply actual selected Cartesian contacts when a child contains no old input.
    ///
    /// The existing source restriction owns contact and face membership. Its
    /// new geometry guards are execution nominations, not original field records;
    /// field nominations require genuine ancestry in the separately demanded cells.
    pub(super) fn nominate_piece_inputs<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::super::SelectedLayout,
        fields: Option<&PolygonFieldInterest>,
        piece: DemandPiece,
        probes: &mut AdmissionProbes<'_, '_>,
    ) -> Result<()> {
        if !probes.prepare_inputs(source, Some(layout), fields, piece.role)? {
            return Ok(());
        }
        let tree = match piece.role {
            DemandRole::Geometry => &probes.geometry_inputs,
            DemandRole::Field => &probes.field_inputs,
        }
        .as_ref()
        .expect("the source role prepared its authentic nominations");
        let bounds = piece.bounds;
        let envelope = rstar::AABB::from_corners([bounds.minx(), bounds.miny()], [
            bounds.maxx(),
            bounds.maxy(),
        ]);
        if tree
            .locate_in_envelope_intersecting(envelope)
            .next()
            .is_some()
        {
            return Ok(());
        }
        let SourceView::Native(native) = source else {
            return Ok(());
        };
        if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian) {
            return Ok(());
        }
        let selection = match piece.role {
            DemandRole::Geometry => {
                let Self::Inspect { selection, .. } = self else {
                    return Ok(());
                };
                super::CellSelection {
                    faces: selection.faces.clone(),
                    spans: selection.spans.clone(),
                    nodes: selection.nodes.clone(),
                }
            },
            DemandRole::Field => {
                let Some(fields) = fields else { return Ok(()) };
                let mut selection = super::CellSelection {
                    faces: vec![false; native.face_count()],
                    spans: vec![false; native.span_count()],
                    nodes: vec![false; native.node_count()],
                };
                for field in &fields.spans {
                    selection.set_span(field.span, true);
                }
                for field in &fields.points {
                    selection.set_node(field.node as usize, true);
                }
                selection
            },
        };
        let restricted =
            super::super::window::WindowSource::build_windows(native, &[bounds], &selection)?;
        let restricted_layout = selected_layout(&restricted, restricted.selection());
        let mut nodes = restricted_layout.points;
        for walk in &restricted_layout.lines {
            nodes.extend(walk.nodes(&restricted));
        }
        if let ArealLayout::Boundaries(walks) = &restricted_layout.areal {
            for (_, walk) in walks {
                nodes.extend(walk.nodes(&restricted));
            }
        }
        nodes.sort_unstable();
        nodes.dedup();
        let field_cells = fields.map(|fields| super::windows::FieldCells::new(native, fields));
        for node in nodes {
            if matches!(piece.role, DemandRole::Field)
                && field_cells.as_ref().is_none_or(|cells| {
                    cells
                        .members(restricted.source_node_cell(node))
                        .next()
                        .is_none()
                })
            {
                continue;
            }
            super::super::sampling::visit_geometry_inputs(
                &restricted.site_sampler(node),
                |point| {
                    if bounds.minx() <= point.x
                        && point.x <= bounds.maxx()
                        && bounds.miny() <= point.y
                        && point.y <= bounds.maxy()
                    {
                        match piece.role {
                            DemandRole::Geometry => &mut probes.geometry_inputs,
                            DemandRole::Field => &mut probes.field_inputs,
                        }
                        .as_mut()
                        .expect("this role prepared its nomination index")
                        .insert([point.x, point.y]);
                    }
                },
            )?;
        }
        Ok(())
    }

    /// Refine complete current pieces using the authentic first-success trace.
    ///
    /// Pure family queries need not know the native datum choice. Every child
    /// still needs a complete source cover, and all geometry children qualify
    /// together on one common bank after source refinement. Field-only children
    /// retain independent domain duties without joining geometry's injection.
    pub(super) fn try_refined_observed<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::super::SelectedLayout,
        reference: &RegionReference,
        fields: Option<&PolygonFieldInterest>,
        pieces: &[DemandPiece],
        probes: &mut AdmissionProbes<'_, '_>,
    ) -> Result<Option<TargetAdmission>> {
        let coordinates = probes.coordinates;
        let Some((qualified, _)) =
            self.refine_regular_pieces_with(source, fields, pieces.to_vec(), |piece| {
                self.nominate_piece_inputs(source, layout, fields, piece, probes)?;
                Ok(probes
                    .qualified_piece(source, layout, fields, piece.role, piece.bounds)?
                    .is_some())
            })?
        else {
            return Ok(None);
        };
        if let Self::Fields { geometry } = self {
            return Ok(Some(*geometry));
        }
        let boxes = qualified
            .into_iter()
            .filter(|piece| matches!(piece.role, DemandRole::Geometry))
            .map(|piece| piece.bounds)
            .collect::<Vec<_>>();
        if boxes.is_empty() {
            return Ok(Some(empty_current_admission(
                coordinates.target_domain(),
                reference,
            )));
        }
        qualify_geometry_pieces(self, source, layout, reference, fields, &boxes, probes)
    }

    /// Discharge a conditional native domain on its actual current selected source.
    ///
    /// Complete boundary/input covers avoid the connected forbidden component;
    /// actual closed-support membership establishes which side contains it.
    /// The enclosing controller calls this only for Whole, where required source
    /// observations cannot belong to subsequently excluded off-window support.
    /// Field input geometry remains a separate admission after this returns.
    pub(super) fn try_selected_source_geometry(
        &self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        reference: &RegionReference,
        probes: &mut AdmissionProbes<'_, '_>,
    ) -> Result<Option<TargetAdmission>> {
        let Self::Inspect { selection, .. } = self else {
            return Ok(None);
        };
        if !matches!(
            probes.coordinates.target_domain(),
            TopologyDomain::Cartesian
        ) {
            return Ok(None);
        }
        let current = source.geometry_selection()?;
        if current.faces != selection.faces
            || current.spans != selection.spans
            || current.nodes != selection.nodes
        {
            // The native query owns its own selection, not an arbitrary mask.
            return Ok(None);
        }
        if self.try_original_curve_geometry(source, layout, probes)? {
            return Ok(Some(TargetAdmission::CurvePlane));
        }
        let coordinates = probes.coordinates;
        let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
            return Ok(None);
        };
        if boxes.is_empty() {
            return Ok(None);
        }
        let mut observed_uses = Vec::with_capacity(boxes.len());
        for (ordinal, bounds) in boxes.into_iter().enumerate() {
            self.nominate_piece_inputs(
                source,
                layout,
                None,
                DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal,
                    bounds,
                },
                probes,
            )?;
            let observed = probes.with_piece_probe(
                source,
                layout,
                None,
                DemandRole::Geometry,
                bounds,
                ProbeRequirement::Required,
                |_| Ok(Some(())),
            )?;
            // A genuine point-free selected face may use a native fixed law.
            // Absence never substitutes another piece's observed first success.
            observed_uses.push((bounds, observed.map(|(index, ())| index)));
        }
        let uses = observed_uses
            .iter()
            .map(|&(bounds, index)| (bounds, index.and_then(|index| probes.successful(index))));
        let Some(loan) = coordinates.selected_map_domain(uses, CoordinateMapUse::Geometry)? else {
            return Ok(None);
        };
        for requirement in loan.requirements()? {
            let point = match requirement {
                crate::crs::CoordinateDomainRequirement::ExcludedPoint(point)
                | crate::crs::CoordinateDomainRequirement::AngularExclusion { reference: point } => {
                    *point
                },
            };
            match source.native_point_is_unselected(point)? {
                Some(true) => {},
                Some(false) => {
                    // This is now an actual selected source input, not a
                    // numerical box witness or an invented original Z record.
                    coordinates
                        .observe_source_execution(point)?
                        .into_outcome()?;
                    return Ok(None);
                },
                None => return Ok(None),
            }
        }
        if !loan.requirements()?.is_empty()
            && !selected_boundary_inputs_allowed(source, layout, reference, &loan)?
        {
            return Ok(None);
        }
        let Some(reversed) = loan.reversed()? else {
            return Ok(None);
        };
        let source_reversed = match coordinates.source_domain() {
            TopologyDomain::Spherical(frame) => {
                let orientation = frame.orientation();
                orientation.longitude_east() != orientation.latitude_north()
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
        };
        Ok(Some(TargetAdmission::RegionalPlane {
            reverse_native: reversed ^ source_reversed,
        }))
    }

    /// Qualify each current piece with its own authentic successful source probe.
    ///
    /// A field-only invocation preserves its existing geometry admission. Its
    /// pieces need their own domain, not a common injection with that geometry.
    pub(super) fn try_observed_regular(
        &self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::SelectedLayout,
        reference: &RegionReference,
        fields: Option<&PolygonFieldInterest>,
        probes: &mut AdmissionProbes<'_, '_>,
    ) -> Result<Option<TargetAdmission>> {
        let coordinates = probes.coordinates;
        let geometry = match self {
            Self::Fields { geometry } => *geometry,
            Self::Inspect { .. }
                if layout.points.is_empty()
                    && layout.lines.is_empty()
                    && matches!(&layout.areal, ArealLayout::Empty) =>
            {
                empty_current_admission(coordinates.target_domain(), reference)
            },
            Self::Inspect { .. } => {
                let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
                    return Ok(None);
                };
                if boxes.is_empty() {
                    return Ok(None);
                }
                let Some(admission) = qualify_geometry_pieces(
                    self, source, layout, reference, fields, &boxes, probes,
                )?
                else {
                    return Ok(None);
                };
                admission
            },
        };
        if fields.is_none_or(PolygonFieldInterest::is_empty) {
            return Ok(Some(geometry));
        }
        if coordinates.is_coordinate_identity()
            && source.source_catalog().domain == coordinates.target_domain()
        {
            return Ok(Some(geometry));
        }
        let Some(boxes) = Self::demand_boxes(&[], source, coordinates, fields)? else {
            return Ok(None);
        };
        let mut uses = Vec::with_capacity(boxes.len());
        for (ordinal, bounds) in boxes.into_iter().enumerate() {
            self.nominate_piece_inputs(
                source,
                layout,
                fields,
                DemandPiece {
                    role: DemandRole::Field,
                    ordinal,
                    bounds,
                },
                probes,
            )?;
            let Some((index, ())) = probes.with_piece_probe(
                source,
                layout,
                fields,
                DemandRole::Field,
                bounds,
                ProbeRequirement::Required,
                |_| Ok(Some(())),
            )?
            else {
                return Ok(None);
            };
            uses.push((bounds, index));
        }
        if !field_boxes_defined(
            coordinates,
            uses.iter().map(|&(bounds, index)| {
                (
                    bounds,
                    Some(
                        probes
                            .successful(index)
                            .expect("this current field use retained its probe"),
                    ),
                )
            }),
        )? {
            return Ok(None);
        }
        Ok(Some(geometry))
    }
}

/// Mark a selected node in its issuing source view's requirement bank.
#[expect(
    clippy::indexing_slicing,
    reason = "selected points and span endpoints are issued by this same source view"
)]
const fn mark_required_node(nodes: &mut [bool], node: u32) {
    nodes[node as usize] = true;
}

/// Check every executed semantic curve/guard and isolated geometry input.
///
/// Each whole native interval qualifies directly or through source-issued strict
/// child covers. Covers retain actual endpoint/per-use positioning; successful
/// endpoint samples alone cannot establish primitive clearance.
fn selected_boundary_inputs_allowed(
    source: &SourceView<impl RegionSource>,
    layout: &super::super::SelectedLayout,
    reference: &RegionReference,
    loan: &CoordinateMapDomain<'_, '_>,
) -> Result<bool> {
    use super::super::source_location::SourceSampleParameter;

    let mut nodes = vec![false; source.node_count()];
    for &node in &layout.points {
        mark_required_node(&mut nodes, node);
    }
    let limits = [
        SourceSampleParameter::endpoint(false, crate::geometry::ExactRational::zero()),
        SourceSampleParameter::endpoint(true, crate::geometry::ExactRational::one()),
    ];
    for (span, role) in reference.roles().iter().enumerate() {
        if matches!(role, super::super::ProofSpan::Omitted) {
            continue;
        }
        for node in source.span_nodes(span) {
            mark_required_node(&mut nodes, node);
        }
        let dart = forward_dart(span);
        if super::refine_source_interval_covers(
            source,
            dart,
            super::super::SpanSampling::Native,
            limits.clone(),
            |bounds| Ok(loan.relation(bounds)? == CoordinateDomainRelation::Allowed),
        )?
        .is_none()
        {
            return Ok(false);
        }
    }
    for (node, required) in nodes.into_iter().enumerate() {
        if !required {
            continue;
        }
        let node = u32::try_from(node).expect("admitted current source node domain");
        let Some(bounds) =
            super::super::source_view::geometry_positioning_cover(&source.site_sampler(node))?
        else {
            return Ok(false);
        };
        if loan.relation(bounds)? != CoordinateDomainRelation::Allowed {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Pair every complete geometry box with its corresponding retained observation.
fn qualify_geometry_pieces(
    obligations: &SourceObligations,
    source: &SourceView<impl RegionSource>,
    layout: &super::super::SelectedLayout,
    reference: &RegionReference,
    fields: Option<&PolygonFieldInterest>,
    boxes: &[Bounds],
    probes: &mut AdmissionProbes<'_, '_>,
) -> Result<Option<TargetAdmission>> {
    let mut uses = Vec::with_capacity(boxes.len());
    for (ordinal, &bounds) in boxes.iter().enumerate() {
        obligations.nominate_piece_inputs(
            source,
            layout,
            fields,
            DemandPiece {
                role: DemandRole::Geometry,
                ordinal,
                bounds,
            },
            probes,
        )?;
        let Some((index, ())) = probes.with_piece_probe(
            source,
            layout,
            fields,
            DemandRole::Geometry,
            bounds,
            ProbeRequirement::Required,
            |_| Ok(Some(())),
        )?
        else {
            return Ok(None);
        };
        uses.push((bounds, index));
    }
    // Finish mutable directory growth before lending its stable observation set.
    let pieces = uses.iter().map(|&(bounds, index)| {
        (
            bounds,
            probes
                .successful(index)
                .expect("this exact piece retained a successful probe"),
        )
    });
    observed_geometry_admission(source, reference, probes.coordinates, pieces)
}

/// Qualify the complete union rather than comparing independent local signs.
fn observed_geometry_admission<'map, 'request, 'probe>(
    source: &SourceView<impl RegionSource>,
    reference: &RegionReference,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    pieces: impl IntoIterator<
        Item = (Bounds, &'probe CoordinateObservation<'map, 'request>),
        IntoIter: Clone,
    >,
) -> Result<Option<TargetAdmission>>
where
    'request: 'map,
    'map: 'probe,
{
    let pieces = pieces.into_iter();
    let source_reversed = match coordinates.source_domain() {
        TopologyDomain::Spherical(frame) => {
            let orientation = frame.orientation();
            orientation.longitude_east() != orientation.latitude_north()
        },
        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
    };
    Ok(Some(match coordinates.target_domain() {
        TopologyDomain::Cartesian => {
            let reversed =
                if let Some(reversed) = complete_geometry_boxes(coordinates, pieces.clone())? {
                    reversed
                } else {
                    let Some(reversed) = disconnected_component_map(source, coordinates, pieces)?
                    else {
                        return Ok(None);
                    };
                    reversed
                };
            TargetAdmission::RegionalPlane {
                reverse_native: reversed ^ source_reversed,
            }
        },
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
            let Some(proof) = coordinates.coordinate_geographic_boxes_regularity(pieces)? else {
                return Ok(None);
            };
            let orientation = frame.orientation();
            let anchor = MappedGeographicReference::Regional {
                site: RegionalSite::Excluded(proof.excluded_target_site()?),
                map_reversed: proof.reversed()?
                    ^ reference.reverse_native()
                    ^ source_reversed
                    ^ (orientation.longitude_east() != orientation.latitude_north()),
            };
            match coordinates.target_domain() {
                TopologyDomain::Chart(_) => TargetAdmission::Chart { frame, anchor },
                TopologyDomain::Spherical(_) => TargetAdmission::Spherical { frame, anchor },
                TopologyDomain::Cartesian => unreachable!("the geographic target was matched"),
            }
        },
    }))
}

/// Compose planar target maps on complete components with disjoint closed images.
///
/// Matching local signs alone cannot establish a common map. Here source-owned
/// component envelopes cover the whole opened drawing (including guards), each
/// map qualifies independently, and complete images exclude cross-component
/// contacts. Arbitrary refinement boxes cannot substitute for those components.
fn disconnected_component_map<'map, 'request, 'probe>(
    source: &SourceView<impl RegionSource>,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    pieces: impl IntoIterator<
        Item = (Bounds, &'probe CoordinateObservation<'map, 'request>),
        IntoIter: Clone,
    >,
) -> Result<Option<bool>>
where
    'request: 'map,
    'map: 'probe,
{
    let Some(envelopes) = source.current_bank_envelopes()? else {
        return Ok(None);
    };
    let pieces = pieces.into_iter();
    let count = pieces.clone().count();
    if envelopes.len() < 2 || envelopes.len() != count {
        return Ok(None);
    }
    let mut reversed = None;
    let mut images = Vec::with_capacity(count);
    for (envelope, (bounds, observation)) in envelopes.into_iter().zip(pieces) {
        if !matches!(envelope, crate::geometry::SourceEnvelope::Coordinates(current) if current == bounds)
        {
            return Ok(None);
        }
        let Some(orientation) = complete_geometry_boxes(coordinates, [(bounds, observation)])?
        else {
            return Ok(None);
        };
        if reversed.is_some_and(|previous| previous != orientation) {
            return Ok(None);
        }
        reversed = Some(orientation);
        let Some(image) = coordinates.coordinate_box_image_observed(bounds, observation)? else {
            return Ok(None);
        };
        if image.domain != crate::crs::CoordinateBoxDomain::AdmittedXY {
            return Ok(None);
        }
        let lower = [image.image[0].lower(), image.image[1].lower()];
        let upper = [image.image[0].upper(), image.image[1].upper()];
        if lower
            .into_iter()
            .chain(upper)
            .any(|value| !value.is_finite())
        {
            return Ok(None);
        }
        images.push(ComponentImage {
            ordinal: images.len(),
            envelope: rstar::AABB::from_corners(lower, upper),
        });
    }
    let images = BulkRTree::bulk_load_with_params(images);
    for image in &images {
        if images
            .locate_in_envelope_intersecting(image.envelope)
            .any(|other| other.ordinal != image.ordinal)
        {
            return Ok(None);
        }
    }
    Ok(reversed)
}

/// Closed complete target image of one current drawing component.
struct ComponentImage {
    /// Invocation-local slot, used only to ignore this image's own tree entry.
    ordinal: usize,
    /// Complete closed image, including source positioning and guard inputs.
    envelope: rstar::AABB<[f64; 2]>,
}

impl rstar::RTreeObject for ComponentImage {
    type Envelope = rstar::AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// Discharge primitive requirements only when COMPLETE input boxes avoid them.
///
/// A selected source with a hole in an otherwise forbidden hull needs its
/// boundary/interior actor; this complete-box route cannot infer that hole from
/// successful probes or from the mere existence of a conditional loan.
fn complete_box_requirements(
    loan: &CoordinateMapDomain<'_, '_>,
    boxes: impl Iterator<Item = Bounds>,
) -> Result<bool> {
    if loan.requirements()?.is_empty() {
        return Ok(true);
    }
    for bounds in boxes {
        if loan.relation(bounds)? != CoordinateDomainRelation::Allowed {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Qualify the complete current union with its actual geometry-purpose loan.
///
/// The selected-domain owner already tries its complete regular-box law before
/// primitive requirements. Repeating the observed regularity query cannot add a
/// capability and would capture another native walk for this same directory.
/// The iterator replays borrowed observations without copying their directory.
fn complete_geometry_boxes<'map, 'request, 'probe>(
    coordinates: &'map SpaceCoordinateRequest<'request>,
    pieces: impl IntoIterator<
        Item = (Bounds, &'probe CoordinateObservation<'map, 'request>),
        IntoIter: Clone,
    >,
) -> Result<Option<bool>>
where
    'request: 'map,
    'map: 'probe,
{
    let pieces = pieces.into_iter();
    let uses = pieces
        .clone()
        .map(|(bounds, observation)| (bounds, Some(observation)));
    if let Some(loan) = coordinates.selected_map_domain(uses, CoordinateMapUse::Geometry)? {
        return if complete_box_requirements(&loan, pieces.map(|(bounds, _)| bounds))? {
            loan.reversed()
        } else {
            Ok(None)
        };
    }
    Ok(None)
}

/// Independent field XY needs its domain, not geometry's global orientation.
fn complete_field_box<'map, 'request>(
    coordinates: &'map SpaceCoordinateRequest<'request>,
    bounds: Bounds,
    observation: &CoordinateObservation<'map, 'request>,
) -> Result<bool> {
    field_boxes_defined(coordinates, [(bounds, Some(observation))])
}

/// Complete independent input domains, without a geometry-bank requirement.
pub(super) fn field_boxes_defined<'request, 'observed, 'probe>(
    coordinates: &SpaceCoordinateRequest<'request>,
    uses: impl Clone
    + IntoIterator<
        Item = (
            Bounds,
            Option<&'probe CoordinateObservation<'observed, 'request>>,
        ),
    >,
) -> Result<bool>
where
    'request: 'observed,
    'observed: 'probe,
{
    if uses.clone().into_iter().next().is_none() {
        return Ok(true);
    }
    let Some(loan) = coordinates.selected_map_domain(uses.clone(), CoordinateMapUse::Field)? else {
        return Ok(false);
    };
    complete_box_requirements(&loan, uses.into_iter().map(|(bounds, _)| bounds))
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::crs::{
        ConfigUpdate, RuntimeConfig, SpaceCoordinateTransform, TransformOptions, configure_runtime,
    };
    use crate::geometry::graph::SelectedLayout;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::regions::field_interest::FieldDemand;
    use crate::geometry::space_conversion::regions::source_view::WindowClosure;
    use crate::geometry::{CoordinateAxes, ExpansionBudget, OriginalSource, SourceEnvelope};

    #[rstest::rstest]
    #[case::excluded_cap_is_unselected(
        true,
        "POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))",
        false
    )]
    #[case::excluded_cap_is_selected(
        false,
        "POLYGON((170 -10,-170 -10,-170 10,170 10,170 -10))",
        false
    )]
    #[case::strict_boundary_children(true, "POLYGON((180 -10,-170 0,180 10,170 0,180 -10))", true)]
    #[cfg_attr(miri, ignore = "Miri cannot inspect the actual native angular domain")]
    fn conditional_domain_follows_selected_support_not_its_rectangular_hull(
        #[case] complement: bool,
        #[case] boundary: &str,
        #[case] requires_split: bool,
    ) {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{Polygon, Shape};

        let source_space = Space::new(
            Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let operation = SpaceCoordinateTransform::new(
            &source_space,
            Space::planar(Frame::Crs("+proj=laea +R=6371000 +type=crs".into())),
            TransformOptions::default(),
        )
        .unwrap();
        let Shape::Polygon(cap) = crate::io::parse_wkt(boundary).unwrap() else {
            unreachable!()
        };
        let shape = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                cap.shell().unwrap().clone(),
                if complement {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                },
            ),
            Vec::new(),
        ));
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[shape],
            &mut ExpansionBudget::new("to_space", "conditional selected source"),
        )
        .unwrap();
        let OriginalSource::Spherical(owner) = &original else {
            unreachable!()
        };
        let source = SourceView::Native(std::sync::Arc::clone(owner));
        let selection = source.geometry_selection().unwrap();
        let faces = selection.faces.clone();
        let layout = selected_layout(&source, &selection);
        let reference =
            RegionReference::regional(&source, &layout, faces.into_iter(), false).unwrap();
        let obligations = SourceObligations::Inspect {
            support: original.support_envelopes().unwrap(),
            selection: source.geometry_selection().unwrap(),
        };
        operation
            .with_request(|coordinates| {
                let boxes = obligations
                    .coordinate_boxes(&source, coordinates, None)?
                    .expect("the native angular owner supplies the complete source sheet");
                let uses = boxes
                    .iter()
                    .map(|&bounds| (bounds, None))
                    .collect::<Vec<_>>();
                let loan = coordinates
                    .selected_map_domain(uses.iter().copied(), CoordinateMapUse::Geometry)?
                    .expect("the actual held map lends its primitive requirements");
                assert!(!loan.requirements()?.is_empty());
                assert!(
                    !complete_box_requirements(&loan, boxes.into_iter())?,
                    "the rectangular hull alone cannot qualify the selected source"
                );
                for requirement in loan.requirements()? {
                    let point = match requirement {
                        crate::crs::CoordinateDomainRequirement::ExcludedPoint(point)
                        | crate::crs::CoordinateDomainRequirement::AngularExclusion {
                            reference: point,
                        } => *point,
                    };
                    assert_eq!(source.native_point_is_unselected(point)?, Some(complement));
                    assert_eq!(
                        source.native_point_is_unselected(Point::new_raw_xy(
                            point.x + 360.0,
                            point.y,
                        ))?,
                        Some(complement),
                        "physical source membership is not literal longitude-box separation"
                    );
                }
                if requires_split {
                    use super::super::super::source_location::SourceSampleParameter;

                    let limits = [
                        SourceSampleParameter::endpoint(
                            false,
                            crate::geometry::ExactRational::zero(),
                        ),
                        SourceSampleParameter::endpoint(
                            true,
                            crate::geometry::ExactRational::one(),
                        ),
                    ];
                    let mut refined = 0_usize;
                    for (span, role) in reference.roles().iter().enumerate() {
                        if matches!(role, super::super::super::ProofSpan::Omitted) {
                            continue;
                        }
                        let dart = (span as u32).wrapping_mul(2);
                        let bounds = source
                            .source_interval_coordinate_cover(
                                dart,
                                super::super::super::SpanSampling::Native,
                                limits.each_ref(),
                            )?
                            .expect("the actual native interval owns its complete source cover");
                        if loan.relation(bounds)? == CoordinateDomainRelation::Allowed {
                            continue;
                        }
                        let children =
                            super::super::refine_source_interval_covers(
                                &source,
                                dart,
                                super::super::super::SpanSampling::Native,
                                limits.clone(),
                                |bounds| {
                                    Ok(loan.relation(bounds)? == CoordinateDomainRelation::Allowed)
                                },
                            )?
                            .expect("real source-issued children qualify the conservative parent");
                        assert!(children.len() > 1 && !children.contains(&bounds));
                        refined = refined.wrapping_add(1);
                    }
                    assert!(
                        refined > 0,
                        "the diamond must exercise actual strict boundary refinement"
                    );
                }
                let mut probes = AdmissionProbes::new(coordinates);
                probes.observe_required_role(&source, Some(&layout), None, DemandRole::Geometry)?;
                let result = obligations.try_selected_source_geometry(
                    &source,
                    &layout,
                    &reference,
                    &mut probes,
                );
                if complement {
                    assert!(
                        result?.is_some(),
                        "complete boundary clearance and actual absence discharge the primitive"
                    );
                } else {
                    let error = result.err().expect(
                        "a selected forbidden interior must execute its genuine native failure",
                    );
                    assert!(matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                        )
                    ));
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect the actual native angular domain")]
    fn native_horizon_arc_requires_whole_source_correlation() {
        let source_space = Space::new(
            Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let operation = SpaceCoordinateTransform::new(
            &source_space,
            Space::planar(Frame::Crs(
                "+proj=ortho +lon_0=30 +lat_0=20 +R=6371000 +type=crs".into(),
            )),
            TransformOptions::default(),
        )
        .unwrap();
        // Both directions are orthogonal to the projection centre; every
        // positive ray blend remains on the same finite native horizon arc.
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[crate::io::parse_wkt("LINESTRING(120 0,30 -70)").unwrap()],
            &mut ExpansionBudget::new("to_space", "native horizon source correlation"),
        )
        .unwrap();
        let OriginalSource::Spherical(owner) = &original else {
            unreachable!()
        };
        let source: SourceView<_> = SourceView::Native(std::sync::Arc::clone(owner));
        let selection = source.geometry_selection().unwrap();
        let faces = selection.faces.clone();
        let layout = selected_layout(&source, &selection);
        let reference =
            RegionReference::regional(&source, &layout, faces.into_iter(), false).unwrap();
        let obligations = SourceObligations::Inspect {
            support: original.support_envelopes().unwrap(),
            selection: source.geometry_selection().unwrap(),
        };
        operation
            .with_request(|coordinates| {
                let mut probes = AdmissionProbes::new(coordinates);
                probes.observe_required_role(&source, Some(&layout), None, DemandRole::Geometry)?;
                let inputs = obligations
                    .angular_selected_uses(&source, coordinates)?
                    .expect("the actual native samplers have complete source-input covers");
                let uses = inputs
                    .iter()
                    .map(|input| (input.bounds, None))
                    .collect::<Vec<_>>();
                let loan = coordinates
                    .selected_map_domain(uses.iter().copied(), CoordinateMapUse::Geometry)?
                    .expect("the captured native angular family supplies its actual exclusion");
                assert!(!loan.requirements()?.is_empty());
                let mut interiors = 0_usize;
                let mut unresolved_boxes = 0_usize;
                for walk in &layout.lines {
                    for &dart in walk.darts() {
                        let point = source.sample_native(dart, 0.5)?;
                        coordinates
                            .observe_source_execution(point)?
                            .into_outcome()?;
                        interiors = interiors.wrapping_add(1);
                        let limits = [
                            super::super::super::source_location::SourceSampleParameter::endpoint(
                                false,
                                crate::geometry::ExactRational::zero(),
                            ),
                            super::super::super::source_location::SourceSampleParameter::endpoint(
                                true,
                                crate::geometry::ExactRational::one(),
                            ),
                        ];
                        let bounds = source
                            .source_interval_coordinate_cover(
                                dart,
                                super::super::super::SpanSampling::Native,
                                limits.each_ref(),
                            )?
                            .expect(
                                "the native normal-arc interval supplies its complete source cover",
                            );
                        if loan.relation(bounds)? != CoordinateDomainRelation::Allowed {
                            unresolved_boxes = unresolved_boxes.wrapping_add(1);
                        }
                    }
                }
                assert!(interiors > 0);
                assert!(
                    unresolved_boxes > 0,
                    "the actual source arc must need correlation beyond its rectangular covers"
                );
                assert!(
                    obligations.try_original_curve_geometry(&source, &layout, &mut probes)?,
                    "the same native loan must supply each cone domain and the original curve bank"
                );
                assert!(
                    matches!(
                        obligations.try_selected_source_geometry(
                            &source,
                            &layout,
                            &reference,
                            &mut probes,
                        )?,
                        Some(TargetAdmission::CurvePlane),
                    ),
                    "finite native horizon input needs a curve-only bank, never a 2D orientation"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the held native coordinate map")]
    fn seam_windows_keep_complete_components_through_native_and_banked_inspection() {
        use super::super::super::source_view::SourceRestrictionDrawing;
        use super::super::super::window::WindowSource;

        let source_space = Space::planar(Frame::Crs("OGC:CRS84".into()));
        let operation = SpaceCoordinateTransform::new(
            &source_space,
            Space::planar(Frame::Crs("EPSG:3857".into())),
            TransformOptions::default(),
        )
        .unwrap();
        let whole = Bounds::new_raw(-180.0, -10.0, 180.0, 60.0);
        let windows = [
            Bounds::new_raw(-180.0, -0.25, -134.75, 41.25),
            Bounds::new_raw(179.75, -0.25, 180.0, 41.25),
        ];
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[
                crate::io::parse_wkt("POLYGON((-180 -10,180 -10,180 60,-180 60,-180 -10))")
                    .unwrap(),
                crate::io::parse_wkt("POINT(-160 10)").unwrap(),
                crate::io::parse_wkt("POINT(179.875 20)").unwrap(),
            ],
            &mut ExpansionBudget::new("to_space", "seam components"),
        )
        .unwrap();
        let OriginalSource::Planar(owner) = &original else {
            unreachable!()
        };
        let current = WindowSource::build_windows(
            std::sync::Arc::clone(owner),
            &windows,
            &owner.conversion_selection(),
        )
        .unwrap();
        assert_eq!(
            current.isolated_hosts().count(),
            2,
            "real source nodes hosted inside the selected windows remain present"
        );
        let native: SourceView<_> = SourceView::Native(current);
        operation
            .with_request(|coordinates| {
                fn inspect(
                    source: &SourceView<impl RegionSource>,
                    coordinates: &SpaceCoordinateRequest<'_>,
                    whole: Bounds,
                    windows: &[Bounds; 2],
                ) -> Result<()> {
                    let envelopes = source.current_bank_envelopes()?.unwrap();
                    assert_eq!(envelopes.len(), 2, "retain both current seam components");
                    let boxes = envelopes
                        .into_iter()
                        .map(|envelope| {
                            let SourceEnvelope::Coordinates(bounds) = envelope else {
                                panic!("complete straight current guards have finite covers");
                            };
                            bounds
                        })
                        .collect::<Vec<_>>();
                    let mut ordered = boxes.clone();
                    ordered.sort_unstable_by(|a, b| a.minx().total_cmp(&b.minx()));
                    assert_eq!(ordered, *windows, "do not restore the whole-longitude gap");
                    let selection = source.geometry_selection()?;
                    let faces = selection.faces.clone();
                    let layout = selected_layout(source, &selection);
                    let reference =
                        RegionReference::regional(source, &layout, faces.into_iter(), false)?;
                    let obligations = SourceObligations::Inspect {
                        support: vec![SourceEnvelope::Coordinates(whole)],
                        selection: source.native_source().geometry_selection()?,
                    };
                    let mut probes = AdmissionProbes::new(coordinates);
                    assert!(
                        obligations
                            .try_observed_regular(source, &layout, &reference, None, &mut probes)?
                            .is_some(),
                        "the opened current union qualifies on the same held request"
                    );
                    let indices = boxes
                        .iter()
                        .map(|&bounds| {
                            Ok(probes
                                .qualified_piece(
                                    source,
                                    &layout,
                                    None,
                                    DemandRole::Geometry,
                                    bounds,
                                )?
                                .expect("each component independently qualifies"))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let pieces = boxes
                        .into_iter()
                        .zip(indices)
                        .map(|(bounds, index)| (bounds, probes.successful(index).unwrap()))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        disconnected_component_map(source, coordinates, pieces.iter().copied())?,
                        Some(false),
                        "disjoint complete images compose without a rectangular hull"
                    );
                    Ok(())
                }
                inspect(&native, coordinates, whole, &windows)?;
                let SourceView::Native(current) = native else {
                    unreachable!()
                };
                let (owner, drawing) = current.into_drawing();
                let banked: SourceView<_> = SourceView::Banked(
                    SourceRestrictionDrawing::Straight(drawing)
                        .into_banks(owner, WindowClosure::SeparateBanks)?,
                );
                inspect(&banked, coordinates, whole, &windows)?;
                assert!(std::ptr::eq(banked.source_catalog(), original.catalog()));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the held native coordinate map")]
    fn matching_component_orientations_do_not_admit_overlapping_image_covers() {
        use super::super::super::window::WindowSource;

        let source_space = Space::planar(Frame::Crs("OGC:CRS84".into()));
        let operation = SpaceCoordinateTransform::new(
            &source_space,
            Space::planar(Frame::Crs("EPSG:3857".into())),
            TransformOptions::default(),
        )
        .unwrap();
        // The occupied triangles are disjoint, but their complete rectangular
        // covers overlap. The retained outer guard is another real component.
        let rows = [
            "POLYGON((0 0,2 0,0 2,0 0))",
            "POLYGON((1.5 1.5,3 1.5,3 3,1.5 1.5))",
        ]
        .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &rows,
            &mut ExpansionBudget::new("to_space", "overlapping component covers"),
        )
        .unwrap();
        let OriginalSource::Planar(owner) = &original else {
            unreachable!()
        };
        let source: SourceView<_> = SourceView::Native(
            WindowSource::build_windows(
                std::sync::Arc::clone(owner),
                &[Bounds::new_raw(-1.0, -1.0, 4.0, 4.0)],
                &owner.conversion_selection(),
            )
            .unwrap(),
        );
        operation
            .with_request(|coordinates| {
                let boxes = source
                    .current_bank_envelopes()?
                    .unwrap()
                    .into_iter()
                    .map(|envelope| {
                        let SourceEnvelope::Coordinates(bounds) = envelope else {
                            panic!("the complete current drawing has finite input covers");
                        };
                        bounds
                    })
                    .collect::<Vec<_>>();
                assert!(
                    boxes.len() >= 2,
                    "the actual drawing has separate components"
                );
                let layout = selected_layout(&source, &source.geometry_selection()?);
                let mut probes = AdmissionProbes::new(coordinates);
                let indices = boxes
                    .iter()
                    .map(|&bounds| {
                        Ok(probes
                            .qualified_piece(&source, &layout, None, DemandRole::Geometry, bounds)?
                            .expect("each complete box qualifies independently"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let pieces = boxes
                    .into_iter()
                    .zip(indices)
                    .map(|(bounds, index)| (bounds, probes.successful(index).unwrap()))
                    .collect::<Vec<_>>();
                let mut images = Vec::with_capacity(pieces.len());
                for piece in &pieces {
                    assert_eq!(
                        complete_geometry_boxes(coordinates, std::iter::once(*piece))?,
                        Some(false),
                    );
                    let image = coordinates
                        .coordinate_box_image_observed(piece.0, piece.1)?
                        .expect("each independently qualified component has its actual image");
                    assert_eq!(image.domain, crate::crs::CoordinateBoxDomain::AdmittedXY);
                    images.push(Bounds::new_raw(
                        image.image[0].lower(),
                        image.image[1].lower(),
                        image.image[0].upper(),
                        image.image[1].upper(),
                    ));
                }
                assert!(images.iter().enumerate().any(|(index, bounds)| {
                    images[..index].iter().any(|other| {
                        bounds.minx() <= other.maxx()
                            && other.minx() <= bounds.maxx()
                            && bounds.miny() <= other.maxy()
                            && other.miny() <= bounds.maxy()
                    })
                }));
                assert_eq!(
                    disconnected_component_map(&source, coordinates, pieces.iter().copied())?,
                    None,
                    "matching signs cannot exclude contacts between complete target images"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the genuine NOAA reader")]
    fn disjoint_geometry_and_independent_field_pieces_keep_corresponding_native_probes() {
        struct RestoreRuntime(RuntimeConfig);
        impl Drop for RestoreRuntime {
            fn drop(&mut self) {
                configure_runtime(
                    ConfigUpdate::Set(self.0.search_paths.clone()),
                    ConfigUpdate::Set(self.0.user_writable_directory.clone()),
                )
                .expect("restore the previous native resource configuration");
            }
        }
        let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let previous = crate::crs::runtime_state_snapshot().unwrap();
        let _restore = RestoreRuntime((*previous.config).clone());
        let directory = crate::test_support::package_path("tests/fixtures");
        assert!(
            std::path::Path::new(&directory)
                .join("us_noaa_alhpgn.tif")
                .is_file()
        );
        configure_runtime(
            ConfigUpdate::Set(Some(vec![directory])),
            ConfigUpdate::Set(None),
        )
        .unwrap();
        let source_space = Space::planar(Frame::Crs("EPSG:4269".into()));
        let target = Space::planar(Frame::Crs("EPSG:4152".into()));
        let operation = SpaceCoordinateTransform::new(&source_space, target, TransformOptions {
            allow_ballpark: Some(true),
            only_best: Some(false),
            ..Default::default()
        })
        .unwrap();
        let rows = [
            "POLYGON Z((-87.1 31.9 11,-86.95 31.9 11,-86.95 32.1 11,-87.1 32.1 11,-87.1 31.9 11))",
            "POLYGON Z((-86.8 32.4 23,-86.6 32.4 23,-86.6 32.6 23,-86.8 32.6 23,-86.8 32.4 23))",
            "POLYGON Z((-86.8 32.05 47,-86.6 32.05 47,-86.6 32.2 47,-86.8 32.2 47,-86.8 32.05 47))",
        ]
        .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &rows,
            &mut ExpansionBudget::for_input("observed source pieces", "original records"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!("literal parcels use their Cartesian source owner");
        };
        let source = SourceView::Native(std::sync::Arc::clone(source));
        let mut selection = source.row_selection(0).unwrap();
        let second = source.row_selection(1).unwrap();
        for (left, right) in selection.faces.iter_mut().zip(second.faces) {
            *left |= right;
        }
        for (left, right) in selection.spans.iter_mut().zip(second.spans) {
            *left |= right;
        }
        for (left, right) in selection.nodes.iter_mut().zip(second.nodes) {
            *left |= right;
        }
        let layout = selected_layout(&source, &selection);
        let reference =
            RegionReference::regional(&source, &layout, selection.faces.iter().copied(), false)
                .unwrap();
        let mut polygons = (0..2)
            .map(|row| selected_layout(&source, &source.row_selection(row).unwrap()))
            .collect::<Vec<_>>();
        // The third real member supplies independent absent-from-fill fields.
        // Its source boundary remains available without selecting its area.
        polygons.push(SelectedLayout {
            areal: ArealLayout::Empty,
            lines: Vec::new(),
            points: Vec::new(),
        });
        let nodes = (0..source.node_count())
            .map(|node| u32::try_from(node).unwrap())
            .collect::<Vec<_>>();
        let requests = source.request_nodes(&nodes, CoordinateAxes::XYZ).unwrap();
        let fields = PolygonFieldInterest::build(
            &source,
            &polygons,
            &nodes,
            &requests,
            FieldDemand::GridEligibility,
        )
        .unwrap();
        assert!(!fields.is_empty());
        assert!(fields.spans.iter().all(|field| field.polygon == 2));
        let boxes = [
            Bounds::new_raw(-87.1, 31.9, -86.95, 32.1),
            Bounds::new_raw(-86.8, 32.4, -86.6, 32.6),
        ];
        assert!(boxes[0].maxx() < boxes[1].minx());
        let obligations = SourceObligations::Inspect {
            selection,
            support: boxes.into_iter().map(SourceEnvelope::Coordinates).collect(),
        };
        operation.with_request(|held| held.with_stable_selection(|| {
            let source_boxes = obligations.coordinate_boxes(&source, held, None)?.unwrap();
            assert_eq!(source_boxes.len(), 2, "the two parcels must not become one hull");
            let mut probes = AdmissionProbes::new(held);
            let geometry = obligations.try_observed_regular(
                &source, &layout, &reference, None, &mut probes,
            )?.expect("both genuine disjoint parcels qualify on their corresponding grid probes");
            let first = probes.qualified_piece(
                &source, &layout, None, DemandRole::Geometry, source_boxes[0],
            )?.unwrap();
            let second = probes.qualified_piece(
                &source, &layout, None, DemandRole::Geometry, source_boxes[1],
            )?.unwrap();
            assert_ne!(first, second, "disjoint source boxes cannot share an actual root input");
            let first_observation = probes.successful(first).unwrap();
            assert!(
                first_observation.phases(crate::crs::NativePhaseKind::PreparedInput)
                    .iter().any(|phase| matches!(phase.mapping.method(), Some("hgridshift" | "gridshift"))),
                "the actual NOAA reader must execute rather than only a ballpark candidate",
            );
            assert!(
                held.coordinate_boxes_regularity_observed(
                    &[(source_boxes[1], first_observation)],
                )?.is_none(),
                "reusing the first parcel's native witness must fail the other parcel's eligibility",
            );
            let children = source_boxes.iter().copied().enumerate().map(|(ordinal, bounds)| {
                DemandPiece { role: DemandRole::Geometry, ordinal, bounds }
            }).collect::<Vec<_>>();
            assert!(
                obligations.try_refined_observed(
                    &source, &layout, &reference, None, &children, &mut probes,
                )?.is_some(),
                "source-refined disjoint pieces and their final union retain corresponding witnesses",
            );
            // Nominate a conservative cover across the actual reader's west
            // boundary. These coordinates choose the control; only the held
            // native predicates below grant qualification or source exclusion.
            let phase = probes.successful(first).unwrap()
                .phases(crate::crs::NativePhaseKind::PreparedInput).into_iter()
                .find(|phase| matches!(phase.mapping.method(), Some("hgridshift" | "gridshift")))
                .unwrap();
            let mut reader = None;
            phase.mapping.visit_grid_window(
                crate::crs::GridPhase::Main,
                [phase.point.x, phase.point.y, phase.point.x, phase.point.y],
                |view| {
                    if let crate::crs::GridView::Support(support) = view
                        && support.reader().is_some()
                    {
                        assert!(support.is_geographic());
                        reader = Some(*support.extent());
                    }
                    Ok(())
                },
            )?;
            let reader = reader.expect("the actual selected support lends its native reader lattice");
            let west = (reader[0] - reader[4].abs()).to_degrees();
            let hull = Bounds::new_raw(
                source_boxes.iter().map(|bounds| bounds.minx()).fold(west, f64::min),
                source_boxes.iter().map(|bounds| bounds.miny()).fold(f64::INFINITY, f64::min),
                source_boxes.iter().map(|bounds| bounds.maxx()).fold(f64::NEG_INFINITY, f64::max),
                source_boxes.iter().map(|bounds| bounds.maxy()).fold(f64::NEG_INFINITY, f64::max),
            );
            let parent = DemandPiece { role: DemandRole::Geometry, ordinal: 0, bounds: hull };
            assert!(probes.qualified_piece(
                &source, &layout, None, parent.role, parent.bounds,
            )?.is_none(), "crossing the actual reader boundary must decline the parent");
            let (qualified, refined) = obligations.refine_regular_pieces_with(
                &source, None, vec![parent], |piece| {
                    obligations.nominate_piece_inputs(&source, &layout, None, piece, &mut probes)?;
                    Ok(probes.qualified_piece(
                        &source, &layout, None, piece.role, piece.bounds,
                    )?.is_some())
                },
            )?.expect("real source exclusion and corresponding child probes resolve the cover");
            assert!(refined && !qualified.is_empty());
            assert!(qualified.iter().all(|piece| piece.bounds != hull));
            // The strict children have disjoint interiors. Exact intersection
            // area establishes full closed-rectangle coverage of both selected
            // parcels, not merely retention of one nominated source point.
            let area = |bounds: Bounds| -> Result<crate::geometry::ExactRational> {
                crate::geometry::ExactRational::from_f64(bounds.maxx())
                    .try_subtract(&crate::geometry::ExactRational::from_f64(bounds.minx()))?
                    .try_product(&crate::geometry::ExactRational::from_f64(bounds.maxy())
                        .try_subtract(&crate::geometry::ExactRational::from_f64(bounds.miny()))?)
            };
            for (index, piece) in qualified.iter().enumerate() {
                for other in &qualified[..index] {
                    if let Some(overlap) = super::super::intersect_bounds(piece.bounds, other.bounds) {
                        assert!(area(overlap)?.is_zero());
                    }
                }
            }
            for parcel in &source_boxes {
                let mut covered = crate::geometry::ExactRational::zero();
                for piece in &qualified {
                    if let Some(overlap) = super::super::intersect_bounds(*parcel, piece.bounds) {
                        covered = covered.try_add(&area(overlap)?)?;
                    }
                }
                assert_eq!(covered, area(*parcel)?,
                    "strict qualification retains each whole selected parcel");
            }
            assert!(obligations.try_refined_observed(
                &source, &layout, &reference, None, &[parent], &mut probes,
            )?.is_some(), "the real strict refinement also feeds final common-bank admission");
            let before = probes.observations.len();
            assert!(
                SourceObligations::Fields { geometry }.try_observed_regular(
                    &source, &layout, &reference, Some(&fields), &mut probes,
                )?.is_some(),
                "independent field boxes qualify without joining geometry's injection",
            );
            assert!(probes.observations.len() > before,
                "the disjoint third member needs its own authentic field inputs");
            let mut field_pieces = Vec::new();
            let mut pending = Vec::new();
            SourceObligations::append_field_demands(
                &source, Some(&fields), &mut field_pieces, &mut pending,
            )?;
            assert!(pending.is_empty() && !field_pieces.is_empty());
            assert!(
                SourceObligations::Fields { geometry }.try_refined_observed(
                    &source, &layout, &reference, Some(&fields), &field_pieces, &mut probes,
                )?.is_some(),
                "field refinement keeps its source role and independent endpoint inputs",
            );
            let complete = probes.observations.len();
            assert!(
                SourceObligations::Fields { geometry }.try_observed_regular(
                    &source, &layout, &reference, Some(&fields), &mut probes,
                )?.is_some(),
            );
            assert_eq!(probes.observations.len(), complete,
                "unchanged piece qualification retains its original probes");
            Ok(())
        })).unwrap();
    }
}
