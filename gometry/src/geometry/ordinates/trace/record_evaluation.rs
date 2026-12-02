//! Source-field evaluation and recipient-scoped resolution.
//!
//! The request table preserves original identities and parameter provenance.
//! Optional coordinate-operation Z transport runs on each eligible evaluated
//! original value before the shared weighted resolver; M keeps its independent
//! source accuracy and agreement policy.

use super::{
    ChartMetric, CoordinateAxes, ExactRational, GeometryErrorKind, NodeOrdinates, OriginalValueId,
    OriginalValueSite, RequestProvenance, RequestRowId, RequestRowInput, ResourceError, Result,
    RootCatalog, RootEvaluationContext, RootEvaluationState, RootId, RootRequestTable,
    RootSourceData, SourceArcMetricAccess, SourceArcRequest, SourceRootLongitude, Work,
    reserve_with_work, resolve_source_root, source_measure_at_request,
};
use crate::geometry::ordinates;
use crate::geometry::ordinates::SourceValue;

impl<C: RootCatalog, M: ChartMetric> RootEvaluationContext<'_, '_, '_, '_, C, M> {
    /// Resolve sites after transporting each available original-source Z value.
    ///
    /// `map_z` receives the supplied recipient-row index, original source curve
    /// and parameter/provenance after interpolation, before eligible values are averaged.
    /// The row index lets a caller retain its actual source-bank location rather
    /// than infer that location from an independently resolved field parameter.
    /// It is not a source identity or additional parameter qualification.
    /// Provenance completes the execution key: a projected endpoint estimate
    /// must not borrow a retained endpoint's location after eligibility filtering.
    /// Transport cannot add contributors, change occurrence weights or reinterpret
    /// M. Absent Z never invokes it and remains absent. Failure publishes no
    /// partially resolved output vector.
    pub(crate) fn resolve_rows_with_z(
        &mut self,
        rows: &[RequestRowInput],
        work: &mut impl Work,
        mut map_z: impl FnMut(
            usize,
            RootId,
            RootSourceData<'_>,
            &ExactRational,
            RequestProvenance,
            f64,
        ) -> Result<f64>,
    ) -> Result<Vec<NodeOrdinates>> {
        let mut table = RootRequestTable::from_rows(rows, work)?;
        let mut new_state_count = 0_usize;
        let mut previous_root = None;
        for record in &table.records {
            if previous_root != Some(record.root) {
                previous_root = Some(record.root);
                if !self.states.states.contains_key(&record.root) {
                    new_state_count = new_state_count
                        .checked_add(1)
                        .ok_or(ResourceError::SizeOverflow)?;
                }
            }
        }
        if new_state_count > 0 {
            work.charge_into_error(
                u64::try_from(new_state_count).map_err(|_| ResourceError::SizeOverflow)?,
            )?;
            self.states.states.reserve(new_state_count);
        }
        let mut output = Vec::new();
        reserve_with_work(&mut output, rows.len(), work)?;
        let mut values = Vec::new();
        let mut original_vertices = Vec::new();
        for row_index in 0..rows.len() {
            work.charge_into_error(1)?;
            let row_id = RequestRowId::from_index(row_index)?;
            let row_axes = table.axes(row_id)?;
            if !row_axes.has_z() && !row_axes.has_m() {
                output.push(NodeOrdinates::default());
                continue;
            }
            let request_count = table.row(row_id)?.len();
            values.clear();
            reserve_with_work(&mut values, request_count, work)?;
            original_vertices.clear();
            if request_count > 1 {
                reserve_with_work(&mut original_vertices, request_count, work)?;
                for &request_id in table.row(row_id)? {
                    work.charge_into_error(1)?;
                    let request = table.record(request_id)?;
                    if request.provenance != RequestProvenance::Retained
                        || (!request.parameter.is_zero() && !request.parameter.is_one())
                    {
                        continue;
                    }
                    let source = self.authority.source_root(request.root).ok_or_else(|| {
                        GeometryErrorKind::Invalid(
                            "source request references an unknown source root".into(),
                        )
                    })?;
                    original_vertices.push(self.authority.source_value_id(
                        request.root,
                        &request.parameter,
                        matches!(source, RootSourceData::Point(_)),
                        RequestProvenance::Retained,
                    ));
                }
                original_vertices.sort_unstable();
                original_vertices.dedup();
            }
            let mut previous_request = None;
            for request_index in 0..request_count {
                let request_id = table.request_id_at(row_id, request_index)?;
                if previous_request == Some(request_id) {
                    continue;
                }
                previous_request = Some(request_id);
                work.charge_into_error(1)?;
                let root = table.record(request_id)?.root;
                #[cfg(test)]
                ordinates::record_root_work(ordinates::RootWorkEvent::RootCatalogResolution);
                let source = self.authority.source_root(root).ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "source request references an unknown source root".into(),
                    )
                })?;
                let record = table.record_mut(request_id)?;
                let projected = matches!(record.provenance, RequestProvenance::Projected(_));
                if projected && matches!(source, RootSourceData::Point(_)) {
                    return Err(GeometryErrorKind::Invalid(
                        "a projected source request requires an original edge".into(),
                    )
                    .into());
                }
                let generated =
                    projected || (!record.parameter.is_zero() && !record.parameter.is_one());
                if generated && !matches!(source, RootSourceData::Point(_)) {
                    let source_record = self.authority.source_record(root);
                    if [false, true].into_iter().any(|end| {
                        original_vertices
                            .binary_search(&OriginalValueId {
                                record: source_record,
                                site: OriginalValueSite::Vertex(
                                    self.authority.source_vertex(root, end),
                                ),
                            })
                            .is_ok()
                    }) {
                        continue;
                    }
                }
                let value_id = self.authority.source_value_id(
                    root,
                    &record.parameter,
                    matches!(source, RootSourceData::Point(_)),
                    record.provenance,
                );
                let stations = (matches!(source, RootSourceData::ChartEdge { .. })
                    && !record.parameter.is_zero()
                    && !record.parameter.is_one())
                .then_some(&mut self.states.chart_stations)
                .and_then(Option::as_mut);
                let state = self.states.states.entry(root).or_default();
                if record.fraction.is_none() {
                    record.fraction = stations
                        .as_ref()
                        .and_then(|stations| stations.get(&root))
                        .and_then(|root_stations| root_stations.get(&record.parameter).copied());
                }
                let had_fraction = record.fraction.is_some();
                // Both fields use one metric selection for this evaluation.
                // Endpoints and absent fields never force the selection.
                let access = self.metric_access.map(|access| {
                    let metric = std::cell::OnceCell::new();
                    move || metric.get_or_try_init(access).copied()
                });
                let metric_access: Option<&SourceArcMetricAccess<'_, '_, M>> = access
                    .as_ref()
                    .map(|access| access as &SourceArcMetricAccess<'_, '_, M>);
                let z_axes = CoordinateAxes::new(
                    crate::geometry::HasZ(row_axes.has_z()),
                    crate::geometry::HasM(false),
                );
                let resolved = match source {
                    RootSourceData::Point(point) => ordinates::node_ordinates_at(point, z_axes),
                    RootSourceData::PlanarEdge([start, end]) => {
                        if record.parameter.is_zero() {
                            ordinates::node_ordinates_at(start, z_axes)
                        } else if record.parameter.is_one() {
                            ordinates::node_ordinates_at(end, z_axes)
                        } else {
                            let fraction =
                                ordinates::SourceFraction::parallel(&record.parameter, work)?;
                            let (z, _) = fraction.ordinate_values(
                                start,
                                end,
                                z_axes,
                                &record.parameter,
                                work,
                            )?;
                            let mut value = NodeOrdinates::default();
                            value.z.observe(z.0);
                            value
                        }
                    },
                    RootSourceData::ChartEdge {
                        frame,
                        points,
                        longitude,
                    } => {
                        let RootEvaluationState {
                            metric,
                            longitude: cached_longitude,
                        } = state;
                        let longitude = longitude.map_or(
                            SourceRootLongitude::Derived(cached_longitude),
                            SourceRootLongitude::Retained,
                        );
                        resolve_source_root(
                            *frame,
                            &points,
                            longitude,
                            &record.parameter,
                            z_axes,
                            metric_access,
                            metric,
                            &mut record.fraction,
                            work,
                        )?
                    },
                    RootSourceData::SphericalEdge { frame, points } => {
                        let request = SourceArcRequest::spherical(
                            *frame,
                            &points,
                            z_axes,
                            &record.parameter,
                        )?;
                        ordinates::source_arc_ordinates(
                            &request,
                            || {
                                metric_access.map_or_else(
                                || Err(crate::crs::CrsError::invalid(
                                    "geographic source-ordinate carry requires a CRS metric authority; no source CRS was supplied",
                                )),
                                |access| access(),
                            )
                            },
                            &mut state.metric,
                            &mut record.fraction,
                            work,
                        )?
                    },
                };
                let m = source_measure_at_request(
                    source,
                    row_axes,
                    &record.parameter,
                    record.provenance,
                    metric_access,
                    state,
                    &mut record.fraction,
                    work,
                )?;
                if !had_fraction
                    && let Some(fraction) = record.fraction
                    && let Some(stations) = stations
                {
                    work.charge_into_error(1)?;
                    let key = record.parameter.try_clone_with_work(work)?;
                    stations.entry(root).or_default().insert(key, fraction);
                }
                let z = resolved
                    .z_value()
                    .map(|z| {
                        map_z(
                            row_index,
                            root,
                            source,
                            &record.parameter,
                            record.provenance,
                            z,
                        )
                    })
                    .transpose()?;
                values.push(SourceValue { id: value_id, z, m });
            }
            let (z, m) = ordinates::resolve_original_values(&mut values, row_axes, |record| {
                self.authority.source_weight(record)
            })?;
            let mut ordinates = NodeOrdinates::default();
            ordinates.z.observe(z.0);
            ordinates.m.observe(m.0);
            work.charge_into_error(1)?;
            output.push(ordinates);
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ordinates::{
        RootEvaluationStates, RootRequest, SourceParameterUncertainty,
    };
    use crate::geometry::sources::SourceCatalog;
    use crate::geometry::{Shape, TopologyDomain};
    use crate::work::Unmetered;

    #[test]
    fn selected_site_prefers_first_vertex_but_generated_crossing_resolves_all_sources() {
        let source = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION ZM (POINT ZM (0 0 10 1),POINT ZM (0 0 99 9),\
             LINESTRING ZM (-1 -1 0 10,1 1 0 10),\
             LINESTRING ZM (-1 1 100 100,1 -1 100 100))",
        )
        .unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&source),
            source.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let projected = |root, work: &mut Unmetered| {
            RootRequest::projected_with_work(
                RootId::from_index(root),
                ExactRational::from_f64(0.5),
                SourceParameterUncertainty::Exact,
                work,
            )
            .unwrap()
        };
        let crossing = vec![projected(0, &mut work), projected(1, &mut work)];
        let first_point =
            RootRequest::new_with_work(RootId::from_index(2), ExactRational::zero(), &mut work)
                .unwrap();
        let second_point =
            RootRequest::new_with_work(RootId::from_index(3), ExactRational::zero(), &mut work)
                .unwrap();
        let mut rows = [
            RequestRowInput {
                axes: source.axes(),
                requests: vec![second_point, crossing[0].clone(), first_point],
            },
            RequestRowInput {
                axes: source.axes(),
                requests: crossing,
            },
        ];
        for row in &mut rows {
            row.retain_first_original_vertex(&catalog).unwrap();
        }
        let mut states = RootEvaluationStates::default();
        let result = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows(&rows, &mut work)
        .unwrap();
        assert_eq!(
            (result[0].z_value(), result[0].m_value()),
            (Some(10.0), Some(1.0))
        );
        assert_eq!(
            (result[1].z_value(), result[1].m_value()),
            (Some(50.0), None)
        );
    }

    #[test]
    fn identical_original_values_keep_recipient_scoped_z_transport() {
        let shape = crate::io::parse_wkt("LINESTRING ZM(0 0 10 4,1 0 10 4)").unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&shape),
            shape.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let root = RootId::from_index(0);
        let request =
            RootRequest::new_with_work(root, ExactRational::from_f64(0.5), &mut work).unwrap();
        let rows = [
            RequestRowInput {
                axes: shape.axes(),
                requests: vec![request.clone()],
            },
            RequestRowInput {
                axes: shape.axes(),
                requests: vec![request],
            },
        ];
        let mut states = RootEvaluationStates::default();
        let mut recipients = Vec::new();
        let output = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows_with_z(&rows, &mut work, |recipient, _, _, _, _, z| {
            recipients.push(recipient);
            Ok(z * [2.0, 3.0][recipient])
        })
        .unwrap();
        recipients.sort_unstable();
        assert_eq!(recipients, [0, 1]);
        assert_eq!(
            output
                .iter()
                .map(|value| (value.z_value(), value.m_value()))
                .collect::<Vec<_>>(),
            [(Some(20.0), Some(4.0)), (Some(30.0), Some(4.0))],
        );
    }

    #[test]
    fn endpoint_priority_transports_only_the_eligible_request_provenance() {
        let shape = crate::io::parse_wkt("LINESTRING Z(0 0 10,1 0 30)").unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&shape),
            shape.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let root = RootId::from_index(0);
        let retained = RootRequest::new_with_work(root, ExactRational::zero(), &mut work).unwrap();
        let projected = RootRequest::projected_with_work(
            root,
            ExactRational::zero(),
            SourceParameterUncertainty::Unqualified,
            &mut work,
        )
        .unwrap();
        let rows = [
            RequestRowInput {
                axes: shape.axes(),
                requests: vec![projected.clone(), retained],
            },
            RequestRowInput {
                axes: shape.axes(),
                requests: vec![projected],
            },
        ];
        let mut states = RootEvaluationStates::default();
        let output = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows_with_z(&rows, &mut work, |_, _, _, _, provenance, z| {
            Ok(match provenance {
                RequestProvenance::Retained => z,
                RequestProvenance::Projected(_) => z + 10.0,
            })
        })
        .unwrap();
        assert_eq!(
            output
                .iter()
                .map(|value| value.z_value())
                .collect::<Vec<_>>(),
            [Some(10.0), Some(20.0)],
        );
    }

    #[test]
    fn per_record_z_transport_precedes_weighted_resolution_and_preserves_m() {
        let shape = crate::io::parse_wkt("LINESTRING ZM(0 0 0 10,1 0 100 10)").unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&shape),
            shape.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let root = RootId::from_index(0);
        let requests = [0.0, 0.0, 1.0]
            .into_iter()
            .map(|parameter| {
                RootRequest::new_with_work(root, ExactRational::from_f64(parameter), &mut work)
                    .unwrap()
            })
            .collect();
        let rows = [RequestRowInput {
            axes: shape.axes(),
            requests,
        }];
        let mut states = RootEvaluationStates::default();
        let mut calls = 0_usize;
        let output = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows_with_z(&rows, &mut work, |_, _, _, _, _, z| {
            calls += 1;
            Ok(z * z)
        })
        .unwrap();
        assert_eq!(calls, 2);
        assert_eq!(output[0].z_value(), Some(5_000.0));
        assert_eq!(output[0].m_value(), Some(10.0));
    }

    #[test]
    fn stationary_chain_preserves_endpoint_identity_and_recipient_scope() {
        let shape = crate::io::parse_wkt("LINESTRING ZM(0 0 0 10,0 0 0 10,0 0 90 100)").unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
            std::iter::once(&shape),
            shape.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let request = |root, end, work: &mut Unmetered| {
            RootRequest::new_with_work(RootId::from_index(root), ExactRational::from_f64(end), work)
                .unwrap()
        };
        let first = request(0, 0.0, &mut work);
        let middle_left = request(0, 1.0, &mut work);
        let middle_right = request(1, 0.0, &mut work);
        let last = request(1, 1.0, &mut work);
        let rows = [
            RequestRowInput {
                axes: shape.axes(),
                requests: vec![
                    first.clone(),
                    middle_left.clone(),
                    middle_right,
                    last,
                    first.clone(),
                ],
            },
            RequestRowInput {
                axes: shape.axes(),
                requests: vec![first, middle_left],
            },
        ];
        let mut states = RootEvaluationStates::default();
        let output = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows_with_z(&rows, &mut work, |row, _, _, parameter, provenance, z| {
            assert_eq!(provenance, RequestProvenance::Retained);
            assert!(parameter.is_zero() || parameter.is_one());
            Ok(z + if row == 0 { 0.0 } else { 10.0 })
        })
        .unwrap();
        assert_eq!(
            (output[0].z_value(), output[0].m_value()),
            (Some(30.0), None)
        );
        assert_eq!(
            (output[1].z_value(), output[1].m_value()),
            (Some(10.0), Some(10.0))
        );
    }

    #[test]
    fn stationary_planar_edge_keeps_an_explicit_source_parameter() {
        let shape = crate::io::parse_wkt("LINESTRING ZM(0 0 0 10,0 0 100 100)").unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&shape),
            shape.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let rows = [RequestRowInput {
            axes: shape.axes(),
            requests: vec![
                RootRequest::new_with_work(
                    RootId::from_index(0),
                    ExactRational::from_f64(0.25),
                    &mut work,
                )
                .unwrap(),
            ],
        }];
        let mut states = RootEvaluationStates::default();
        let output = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows(&rows, &mut work)
        .unwrap();
        assert_eq!(
            (output[0].z_value(), output[0].m_value()),
            (Some(25.0), Some(32.5))
        );
    }

    #[test]
    fn absent_z_does_not_request_an_invented_height() {
        let shape: Shape = crate::io::parse_wkt("LINESTRING M(0 0 10,1 0 10)").unwrap();
        let catalog = SourceCatalog::collect(
            TopologyDomain::Cartesian,
            std::iter::once(&shape),
            shape.axes(),
        )
        .unwrap();
        let mut work = Unmetered;
        let rows = [RequestRowInput {
            axes: CoordinateAxes::XYZM,
            requests: vec![
                RootRequest::new_with_work(
                    RootId::from_index(0),
                    ExactRational::from_f64(0.5),
                    &mut work,
                )
                .unwrap(),
            ],
        }];
        let mut states = RootEvaluationStates::default();
        let output = RootEvaluationContext::<_, crate::crs::GeodesicMetric>::new(
            &catalog,
            None,
            &mut states,
        )
        .resolve_rows_with_z(&rows, &mut work, |_, _, _, _, _, _| {
            panic!("a missing source field must not acquire a physical height")
        })
        .unwrap();
        assert_eq!(output[0].z_value(), None);
        assert_eq!(output[0].m_value(), Some(10.0));
    }
}
