//! Actual source demand covered by native nomination products.
//!
//! The source and held request remain borrowed together. Native cells cover the
//! original evaluators and their positioning; their nearest-input preimages are
//! never used as rational replacement carriers. Execution domain and the common
//! geometric bank remain separate qualifications.

use super::*;
use crate::crs::{CoordinateBoxDomain, NativeInputProduct, SourceNominationCell};
use crate::geometry::ExactRational;
use crate::geometry::graph::CellSelection;
use crate::geometry::space_conversion::regions::SourceSiteSampler;
use crate::geometry::space_conversion::regions::source_location::SourceSampleParameter;

mod folding;

/// Relation of an actual complete sampler interval to one native input product.
#[derive(Debug, PartialEq, Eq)]
enum InputRelation {
    Inside,
    Outside,
    /// A source-directed subdivision or a stronger evaluator law is still owed.
    NeedsRefinement,
}

/// A complete demand cover on this source and this held operation.
///
/// Cells may conservatively include inputs not selected by the source. Qualifying
/// those extra inputs is sufficient, never necessary; failure retains ordinary
/// source work. Neither a cell nor its execution domain selects source geometry.
struct InputProducts<'source, 'map, 'request, C> {
    source: &'source SourceView<C>,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    cells: Vec<SourceNominationCell>,
}

impl<'source, 'map, 'request, C: RegionSource> InputProducts<'source, 'map, 'request, C> {
    fn collect(
        obligations: &SourceObligations,
        source: &'source SourceView<C>,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        fields: Option<&PolygonFieldInterest>,
        role: DemandRole,
    ) -> Result<Option<Self>> {
        if source.source_catalog().domain != coordinates.source_domain()
            || !matches!(
                (coordinates.source_domain(), coordinates.target_domain()),
                (TopologyDomain::Chart(_), _)
                    | (TopologyDomain::Cartesian, TopologyDomain::Cartesian)
            )
        {
            return Ok(None);
        }
        let bounds = match role {
            DemandRole::Geometry => {
                let SourceObligations::Inspect { selection, .. } = obligations else {
                    return Ok(None);
                };
                let Some(mut bounds) = obligations.coordinate_boxes(source, coordinates, None)?
                else {
                    return Ok(None);
                };
                // The complete face cover remains mandatory. Boundary samples
                // cannot recover a Full face, a hole or its occupied background.
                // Add the actual current sampler and guard travel independently
                // of the original support summary's representation.
                let mut nodes = selection.nodes.clone();
                for span in 0..source.span_count() {
                    let dart = (span as u32).wrapping_mul(2);
                    if !selection.covers_span(source, span) {
                        continue;
                    }
                    let (sampling, parameters) = if source.proof_only_span(dart) {
                        (super::super::super::SpanSampling::Guard, [
                            ExactRational::zero(),
                            ExactRational::one(),
                        ])
                    } else {
                        let primary = super::super::super::source_span_primary(source, dart)?;
                        super::super::super::source_span_sampling(source, dart, primary)?
                    };
                    let limits = [
                        SourceSampleParameter::endpoint(false, parameters[0].clone()),
                        SourceSampleParameter::endpoint(true, parameters[1].clone()),
                    ];
                    let Some(cover) = source.source_interval_coordinate_cover(
                        dart,
                        sampling,
                        limits.each_ref(),
                    )?
                    else {
                        return Ok(None);
                    };
                    bounds.push(cover);
                    for node in source.span_nodes(span) {
                        mark_required_node(&mut nodes, node);
                    }
                }
                for (node, selected) in nodes.into_iter().enumerate() {
                    if selected {
                        let Some(cover) =
                            super::super::super::source_view::geometry_positioning_cover(
                                &source.site_sampler(node as u32),
                            )?
                        else {
                            return Ok(None);
                        };
                        bounds.push(cover);
                    }
                }
                bounds
            },
            // FieldNodeCovers and the original field-interval owners retain
            // their own roots, source sheets and arclength/native clocks.
            DemandRole::Field => {
                let Some(bounds) =
                    SourceObligations::demand_boxes(&[], source, coordinates, fields)?
                else {
                    return Ok(None);
                };
                bounds
            },
        };
        let mut cells = Vec::new();
        for bounds in bounds {
            let Some(mut cover) = coordinates.source_nomination_cells(bounds)? else {
                return Ok(None);
            };
            cells.append(&mut cover);
        }
        Ok(Some(Self {
            source,
            coordinates,
            cells,
        }))
    }

    /// Nonareal support can exclude a native cell only through every actual
    /// interval and selected point. A face keeps its complete input cover.
    fn geometry_cell_required(&self, selection: &CellSelection, cell: usize) -> Result<bool> {
        if selection.faces.iter().any(|&selected| selected) {
            return Ok(true);
        }
        for (span, &selected) in selection.spans.iter().enumerate() {
            if !selected {
                continue;
            }
            let dart = (span as u32).wrapping_mul(2);
            let primary = super::super::super::source_span_primary(self.source, dart)?;
            let (sampling, parameters) =
                super::super::super::source_span_sampling(self.source, dart, primary)?;
            let limits = [
                SourceSampleParameter::endpoint(false, parameters[0].clone()),
                SourceSampleParameter::endpoint(true, parameters[1].clone()),
            ];
            if self.interval_relation(cell, dart, sampling, limits.each_ref())?
                != InputRelation::Outside
            {
                return Ok(true);
            }
        }
        for (node, &selected) in selection.nodes.iter().enumerate() {
            if !selected {
                continue;
            }
            if self.point_relation(cell, &self.source.site_sampler(node as u32))?
                != InputRelation::Outside
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// One connected closed rectangle or point inside a current selected face.
    ///
    /// Current native membership selects its centre; complete current boundary
    /// and isolated-site covers exclude every possible change of source cell.
    fn selected_interior_rectangle(&self, bounds: [f64; 4]) -> Result<bool> {
        if !bounds.iter().all(|value| value.is_finite())
            || bounds[0] > bounds[2]
            || bounds[1] > bounds[3]
        {
            return Ok(false);
        }
        let point = Point::new_raw_xy(bounds[0].midpoint(bounds[2]), bounds[1].midpoint(bounds[3]));
        if self.source.native_point_is_unselected(point)? != Some(false) {
            return Ok(false);
        }
        let separated = |cover: Bounds| {
            cover.maxx() < bounds[0]
                || bounds[2] < cover.minx()
                || cover.maxy() < bounds[1]
                || bounds[3] < cover.miny()
        };
        for span in 0..self.source.span_count() {
            let Some(cover) = self
                .source
                .native_span_coordinate_cover((span as u32).wrapping_mul(2))?
            else {
                return Ok(false);
            };
            if !separated(cover) {
                return Ok(false);
            }
        }
        for (node, _) in self.source.isolated_hosts() {
            let Some(cover) = super::super::super::source_view::geometry_positioning_cover(
                &self.source.site_sampler(node),
            )?
            else {
                return Ok(false);
            };
            if !separated(cover) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// A cell selected from this held request's complete nomination product.
    #[expect(
        clippy::indexing_slicing,
        reason = "product cell ordinals are issued by this same immutable nomination inventory"
    )]
    fn cell(&self, ordinal: usize) -> &SourceNominationCell {
        &self.cells[ordinal]
    }

    /// Nominate an actual selected input when no existing observation qualifies.
    ///
    /// Native closed-support membership is paired with complete boundary/point
    /// clearance, so a line or isolated point cannot masquerade as face input.
    /// This supplies only an authentic programme observation, never the cell's
    /// domain or its common map. Unknown clearance keeps the cell pending.
    fn nominate_geometry_cell(
        &self,
        obligations: &SourceObligations,
        cell: usize,
        selection: &CellSelection,
        layout: &super::super::super::SelectedLayout,
        probes: &mut AdmissionProbes<'map, 'request>,
    ) -> Result<()> {
        let product = self.cell(cell).input_product();
        let [west, south, east, north] = *product.bounds();
        if matches!(self.coordinates.source_domain(), TopologyDomain::Cartesian) {
            // A Cartesian carrier can meet even a singleton native product.
            // Borrow its restricted sampler to observe that input without
            // introducing this proof partition into the retained drawing.
            let bounds = Bounds::new_raw(west, south, east, north);
            obligations.nominate_piece_inputs(
                self.source,
                layout,
                None,
                DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal: cell,
                    bounds,
                },
                probes,
            )?;
            probes.with_piece_probe(
                self.source,
                layout,
                None,
                DemandRole::Geometry,
                bounds,
                ProbeRequirement::Required,
                |_| Ok(Some(())),
            )?;
        }
        if !selection.faces.iter().any(|&selected| selected) {
            return Ok(());
        }
        let current = self.source.geometry_selection()?;
        if current.faces != selection.faces
            || current.spans != selection.spans
            || current.nodes != selection.nodes
        {
            return Ok(());
        }
        let point = Point::new_raw_xy(west.midpoint(east), south.midpoint(north));
        if !product.contains(point)
            || !self.selected_interior_rectangle([point.x, point.y, point.x, point.y])?
        {
            return Ok(());
        }
        probes.observe_required_interior(self.source, layout, point)
    }

    /// Use only authentic observations of this held request. The native owner
    /// checks invariant nomination and ordinary success over the WHOLE product.
    fn ordinary_probe(
        &self,
        product: NativeInputProduct,
        probes: &AdmissionProbes<'map, 'request>,
    ) -> Result<Option<usize>> {
        if !std::ptr::eq(self.coordinates, probes.coordinates) {
            return Err(crate::geometry::GeometryErrorKind::message(
                "source input products require their issuing coordinate request",
            ));
        }
        for (index, observation) in probes.observations.iter().enumerate() {
            let SourceProbe::Successful(observation) = observation else {
                continue;
            };
            let Some(branch) = self.coordinates.observed_coordinate_branch(observation)? else {
                continue;
            };
            if branch
                .ordinary_image(product)?
                .is_some_and(|image| image.domain == CoordinateBoxDomain::AdmittedXY)
            {
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    /// The native cell's closed nearest-input preimage, with its actual tie
    /// still decided by evaluation. This rectangle is not a source curve.
    fn preimage(&self, cell: usize) -> &[ExactRational; 4] {
        &self.cell(cell).bounds
    }

    fn excludes(&self, cell: usize, bounds: Bounds) -> Result<bool> {
        let [west, south, east, north] = self.preimage(cell);
        Ok(ExactRational::from_f64(bounds.maxx())
            .try_cmp(west)?
            .is_lt()
            || ExactRational::from_f64(bounds.minx())
                .try_cmp(east)?
                .is_gt()
            || ExactRational::from_f64(bounds.maxy())
                .try_cmp(south)?
                .is_lt()
            || ExactRational::from_f64(bounds.miny())
                .try_cmp(north)?
                .is_gt())
    }

    /// Closed nearest-input preimages nominate ties; only the actual callback
    /// and ingress decide their native membership. Empty/one-sided uses retain
    /// their complete positioning obligation.
    fn point_relation(
        &self,
        cell: usize,
        sampler: &impl SourceSiteSampler,
    ) -> Result<InputRelation> {
        let Some(bounds) = super::super::super::source_view::geometry_positioning_cover(sampler)?
        else {
            return Ok(InputRelation::NeedsRefinement);
        };
        if self.excludes(cell, bounds)? {
            return Ok(InputRelation::Outside);
        }
        let mut observed = false;
        let mut inside = true;
        let mut one_sided = sampler.positioning().is_one_sided();
        let product = self.cell(cell).input_product();
        super::super::super::sampling::try_for_each_geometry_use(sampler, |leaf| {
            let point = leaf.sample_xy()?;
            let point = self.coordinates.source_coordinate_sheet().point(point)?;
            observed = true;
            one_sided |= leaf.positioning().is_one_sided();
            inside &= product.contains(point);
            Ok(())
        })?;
        Ok(if observed && inside && !one_sided {
            InputRelation::Inside
        } else {
            InputRelation::NeedsRefinement
        })
    }

    /// Classify the actual callback's whole interval, including endpoint Events
    /// and all positioning uses. A scalar floor or a field fraction is no inverse.
    fn interval_relation(
        &self,
        cell: usize,
        dart: u32,
        sampling: super::super::super::SpanSampling,
        limits: [&SourceSampleParameter; 2],
    ) -> Result<InputRelation> {
        let Some(bounds) = self
            .source
            .source_interval_coordinate_cover(dart, sampling, limits)?
        else {
            return Ok(InputRelation::NeedsRefinement);
        };
        let [west, south, east, north] = *self.cell(cell).input_product().bounds();
        Ok(if self.excludes(cell, bounds)? {
            InputRelation::Outside
        } else if west <= bounds.minx()
            && bounds.maxx() <= east
            && south <= bounds.miny()
            && bounds.maxy() <= north
        {
            InputRelation::Inside
        } else {
            InputRelation::NeedsRefinement
        })
    }
}

impl SourceObligations {
    /// Qualify actual source input products without replacing their evaluators.
    ///
    /// This is a Whole-source action. Every observation is already required by
    /// the selected geometry or independent field role. Ordinary product success
    /// never substitutes for the complete common-map/geographic-bank owner.
    pub(in crate::geometry::space_conversion::regions::admission) fn try_input_products(
        &self,
        source: &SourceView<impl RegionSource>,
        layout: &super::super::super::SelectedLayout,
        reference: &RegionReference,
        fields: Option<&PolygonFieldInterest>,
        probes: &mut AdmissionProbes<'_, '_>,
    ) -> Result<Option<TargetAdmission>> {
        if probes.has_failed_observations() {
            // Only the existing source exclusion/required-input transition can
            // retire a failed seed. A successful sibling programme cannot.
            return Ok(None);
        }
        let coordinates = probes.coordinates;
        let admission = match self {
            Self::Fields { geometry } => *geometry,
            Self::Inspect { selection, .. } => {
                let Some(inputs) =
                    InputProducts::collect(self, source, coordinates, None, DemandRole::Geometry)?
                else {
                    return Ok(None);
                };
                if inputs.cells.is_empty() {
                    return Ok(None);
                }
                probes.observe_required_role(source, Some(layout), None, DemandRole::Geometry)?;
                inputs.reject_selected_fold(selection, layout, probes)?;
                let mut uses = Vec::with_capacity(inputs.cells.len());
                for (index, cell) in inputs.cells.iter().enumerate() {
                    if !inputs.geometry_cell_required(selection, index)? {
                        continue;
                    }
                    let product = cell.input_product();
                    let probe = if let Some(probe) = inputs.ordinary_probe(product, probes)? {
                        Some(probe)
                    } else {
                        inputs.nominate_geometry_cell(self, index, selection, layout, probes)?;
                        inputs.ordinary_probe(product, probes)?
                    };
                    let Some(probe) = probe else {
                        return Ok(None);
                    };
                    let [west, south, east, north] = *product.bounds();
                    uses.push((Bounds::new_raw(west, south, east, north), probe));
                }
                if uses.is_empty() {
                    return Ok(None);
                }
                let Some(admission) = observed_geometry_admission(
                    source,
                    reference,
                    coordinates,
                    uses.iter().map(|&(bounds, probe)| {
                        (
                            bounds,
                            probes.successful(probe).expect("ordinary native product"),
                        )
                    }),
                )?
                else {
                    return Ok(None);
                };
                admission
            },
        };
        let Some(inputs) =
            InputProducts::collect(self, source, coordinates, fields, DemandRole::Field)?
        else {
            return Ok(None);
        };
        if !inputs.cells.is_empty() {
            probes.observe_required_role(source, Some(layout), fields, DemandRole::Field)?;
            for cell in &inputs.cells {
                if inputs
                    .ordinary_probe(cell.input_product(), probes)?
                    .is_none()
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(admission))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::space::{DirectedRegionAdmission, GeometryModel, Space};
    use crate::geometry::space_conversion::regions::SpanSampling;
    use crate::geometry::space_conversion::regions::field_interest::PolygonFieldSpan;
    use crate::geometry::topology::SelectedChartCut;
    use crate::geometry::{ExpansionBudget, OriginalSource};

    #[rstest::rstest]
    #[case::forward("LINESTRING ZM(100 -30 11 101,101 -20 31 201)", [301.0, -80.0])]
    #[case::reverse("LINESTRING ZM(101 -20 31 201,100 -30 11 101)", [302.0, -70.0])]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native datum programmes")]
    fn actual_chart_clock_qualifies_one_native_programme_without_a_replacement(
        #[case] wkt: &str,
        #[case] third_numerators: [f64; 2],
    ) {
        use crate::geometry::space_conversion::regions::sampling::GuardSiteSample;

        let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let space = Space::new(Frame::Crs("EPSG:4267".into()), GeometryModel::Chart).unwrap();
        let operation = SpaceCoordinateTransform::new(
            &space,
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap(),
            TransformOptions::default(),
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[crate::io::parse_wkt(wkt).unwrap()],
            &mut ExpansionBudget::new("input products", "original"),
        )
        .unwrap();
        let OriginalSource::Chart(owner) = &original else {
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
            .with_request(|held| {
                let inputs = InputProducts::collect(
                    &obligations,
                    &source,
                    held,
                    None,
                    DemandRole::Geometry,
                )?
                .expect("the actual finite Chart demand has native products");
                let dart = *layout.lines[0].darts().first().unwrap();
                let root = super::super::super::super::source_span_primary(&source, dart)?.unwrap();
                for directed in [dart & !1, dart | 1] {
                    for sampling in [SpanSampling::Native, SpanSampling::Guard] {
                        let limits = [
                            SourceSampleParameter::numerical(ExactRational::from_f64(0.25)),
                            SourceSampleParameter::numerical(ExactRational::from_f64(0.75)),
                        ];
                        let cover = source
                            .source_interval_coordinate_cover(
                                directed,
                                sampling,
                                limits.each_ref(),
                            )?
                            .expect(
                                "the real Chart native/guard callback supplies its complete range",
                            );
                        for parameter in [0.25, 0.5, 0.75] {
                            let parameter = if directed & 1 == 0 {
                                parameter
                            } else {
                                1.0 - parameter
                            };
                            let recipe = SourceSampleParameter::numerical(ExactRational::from_f64(
                                parameter,
                            ));
                            let actual = source
                                .parameter_sampler((directed / 2) as usize, sampling, &recipe)
                                .sample_xy()?;
                            assert!(cover.minx() <= actual.x && actual.x <= cover.maxx());
                            assert!(cover.miny() <= actual.y && actual.y <= cover.maxy());
                        }
                    }
                }
                let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                let recipe = SourceSampleParameter::numerical(third.clone());
                let input = source
                    .parameter_sampler((dart / 2) as usize, SpanSampling::Original(root), &recipe)
                    .sample_xy()?;
                assert!(
                    inputs
                        .cells
                        .iter()
                        .any(|cell| cell.input_product().contains(input))
                );
                let floors = [
                    SourceSampleParameter::numerical(third),
                    SourceSampleParameter::numerical(ExactRational::from_f64(1.0 / 3.0)),
                ];
                let at = |clock| {
                    source
                        .parameter_sampler((dart / 2) as usize, SpanSampling::Original(root), clock)
                        .sample_exact_xy()
                };
                let three = ExactRational::from_f64(3.0);
                let [x, y] = third_numerators.map(ExactRational::from_f64);
                assert_eq!(at(&floors[0])?, [
                    x.try_quotient(&three)?,
                    y.try_quotient(&three)?
                ]);
                assert_ne!(
                    at(&floors[0])?,
                    at(&floors[1])?,
                    "ordinary Chart interpolation preserves the original rational clock"
                );
                assert!(floors.iter().all(|parameter| parameter.event().is_none()));
                for (index, cell) in inputs.cells.iter().enumerate() {
                    if cell.input_product().contains(input) {
                        assert_ne!(
                            inputs.interval_relation(
                                index,
                                dart,
                                SpanSampling::Original(root),
                                floors.each_ref()
                            )?,
                            InputRelation::Outside,
                            "the source interval cannot disappear through the cut preimage",
                        );
                    }
                }
                let unknown =
                    GuardSiteSample::at([input.x, input.y].map(ExactRational::from_f64), None);
                for (index, cell) in inputs.cells.iter().enumerate() {
                    if cell.input_product().contains(input) {
                        assert_eq!(
                            inputs.point_relation(index, &unknown)?,
                            InputRelation::NeedsRefinement,
                            "a matching scalar input cannot discharge unknown one-sided positioning"
                        );
                    }
                }
                let mut probes = AdmissionProbes::new(held);
                assert!(
                    obligations
                        .try_input_products(&source, &layout, &reference, None, &mut probes,)?
                        .is_some(),
                    "one actual programme and its common bank can admit the unchanged source"
                );
                assert!(!probes.has_failed_observations());
                assert!(matches!(source, SourceView::Native(_)));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native datum programmes")]
    fn independent_chart_field_products_do_not_borrow_the_selected_face_hull() {
        let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let space = Space::new(Frame::Crs("EPSG:4267".into()), GeometryModel::Chart).unwrap();
        let operation = SpaceCoordinateTransform::new(
            &space,
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap(),
            TransformOptions::default(),
        )
        .unwrap();
        let input = DirectedRegionAdmission::default().admit(
            &crate::io::parse_wkt(
                "POLYGON ZM((100 -30 11 101,101 -30 13 103,101 -20 17 107,100 -20 19 109,100 -30 11 101))",
            ).unwrap(),
        ).unwrap();
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[input],
            &mut ExpansionBudget::new("input products", "field source"),
        )
        .unwrap();
        let OriginalSource::Chart(owner) = &original else {
            unreachable!()
        };
        let source = SourceView::Native(std::sync::Arc::clone(owner));
        let span = (0..source.span_count())
            .find(|&span| {
                let points = source
                    .span_nodes(span)
                    .map(|node| source.source_site(node).unwrap());
                points
                    .iter()
                    .all(|point| crate::geometry::same_topological_coordinate(point.y, -30.0))
                    && !source
                        .source_intervals((span as u32).wrapping_mul(2))
                        .unwrap()
                        .is_empty()
            })
            .unwrap();
        let fields = PolygonFieldInterest {
            spans: vec![PolygonFieldSpan { polygon: 0, span }],
            points: Vec::new(),
        };
        let selection = source.geometry_selection().unwrap();
        let faces = selection.faces.clone();
        let layout = selected_layout(&source, &selection);
        let reference =
            RegionReference::regional(&source, &layout, faces.into_iter(), false).unwrap();
        let geometry_obligations = SourceObligations::Inspect {
            support: original.support_envelopes().unwrap(),
            selection: source.geometry_selection().unwrap(),
        };
        operation.with_request(|held| {
            let geometry = geometry_obligations.try_input_products(
                &source, &layout, &reference, None, &mut AdmissionProbes::new(held),
            )?.expect("this actual source first qualifies its own geometry");
            let obligations = SourceObligations::Fields { geometry };
            let inputs = InputProducts::collect(
                &obligations, &source, held, Some(&fields), DemandRole::Field,
            )?.expect("the independent original field has a complete native cover");
            assert!(!inputs.cells.is_empty());
            for cell in &inputs.cells {
                let [_, south, _, north] = *cell.input_product().bounds();
                assert!(south < -29.9 && north < -29.9,
                    "the independent bottom edge cannot borrow the selected face's northern inputs");
            }
            let mut probes = AdmissionProbes::new(held);
            assert!(matches!(obligations.try_input_products(
                &source, &layout, &reference, Some(&fields), &mut probes,
            )?, Some(TargetAdmission::Chart { .. })));
            assert!(probes.geometry_inputs.is_none(),
                "field-only execution supplies no geometry/common-bank nomination");
            Ok(())
        }).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native datum programmes")]
    fn opened_chart_regional_products_preserve_noop_and_datum_support() {
        let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let space = Space::new(Frame::Crs("EPSG:4267".into()), GeometryModel::Chart).unwrap();
        let operation = SpaceCoordinateTransform::new(
            &space,
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap(),
            TransformOptions::default(),
        )
        .unwrap();
        for text in [
            "POLYGON((100 -30,101 -30,101 -20,100 -20,100 -30))",
            "POLYGON((-80.00000762939453 9.679961853027343,-79.99999237060547 9.679961853027343,-79.99999237060547 9.679977111816406,-80.00000762939453 9.679977111816406,-80.00000762939453 9.679961853027343))",
        ] {
            let shape = DirectedRegionAdmission::default()
                .admit(&crate::io::parse_wkt(text).unwrap())
                .unwrap();
            let original = OriginalSource::build_rows(
                operation.source_domain(),
                &[shape],
                &mut ExpansionBudget::new("input products", "opened regional source"),
            )
            .unwrap();
            let OriginalSource::Chart(owner) = original else {
                unreachable!()
            };
            let cut = SelectedChartCut::open_complete_chart(owner).unwrap();
            let source = SourceView::Native(cut);
            let selection = source.geometry_selection().unwrap();
            let faces = selection.faces.clone();
            let layout = selected_layout(&source, &selection);
            let reference =
                RegionReference::regional(&source, &layout, faces.into_iter(), false).unwrap();
            let obligations = SourceObligations::Inspect {
                support: match &source {
                    SourceView::Native(cut) => cut.layout_envelopes(&layout),
                    SourceView::Banked(_) => unreachable!("the regional source is unchanged"),
                },
                selection: source.geometry_selection().unwrap(),
            };
            operation
                .with_request(|held| {
                    assert!(
                        obligations
                            .try_input_products(
                                &source,
                                &layout,
                                &reference,
                                None,
                                &mut AdmissionProbes::new(held),
                            )?
                            .is_some(),
                        "the opened regional map is not a folded world band: {text}"
                    );
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect native datum programmes")]
    fn a_successful_closed_bank_probe_does_not_admit_the_whole_chart_band() {
        let _lock = crate::crs::RUNTIME_STATE_TEST_LOCK.lock().unwrap();
        let space = Space::new(Frame::Crs("EPSG:4267".into()), GeometryModel::Chart).unwrap();
        let operation = SpaceCoordinateTransform::new(
            &space,
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Chart).unwrap(),
            TransformOptions::default(),
        )
        .unwrap();
        let shape = DirectedRegionAdmission::default().admit(
            &crate::io::parse_wkt(
                "POLYGON((-180 -10,-90 -10,0 -10,90 -10,180 -10,180 10,90 10,0 10,-90 10,-180 10,-180 -10))",
            ).unwrap(),
        ).unwrap();
        let original = OriginalSource::build_rows(
            operation.source_domain(),
            &[shape],
            &mut ExpansionBudget::new("input products", "complete band"),
        )
        .unwrap();
        let OriginalSource::Chart(owner) = &original else {
            unreachable!()
        };
        let source = SourceView::Native(std::sync::Arc::new(
            SelectedChartCut::open_complete_chart(std::sync::Arc::clone(owner)).unwrap(),
        ));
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
            .with_request(|held| {
                let mut probes = AdmissionProbes::new(held);
                let probe = probes.observe(Point::new_raw_xy(180.0, 10.0))?;
                assert!(probes.successful(probe).is_some());
                let error = obligations
                    .try_input_products(&source, &layout, &reference, None, &mut probes)
                    .err()
                    .expect("the actual whole-product overlap excludes this areal map");
                assert!(
                    matches!(
                        error.kind(),
                        crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform { .. }),
                    ),
                    "the negative belongs to this actual transform: {error}"
                );
                assert_eq!(source.source_catalog().edge_count(), 10);
                assert!(matches!(source, SourceView::Native(_)));
                Ok(())
            })
            .unwrap();
    }
}
