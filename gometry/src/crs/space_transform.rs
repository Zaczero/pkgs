//! Coordinate execution bound to complete source and target Spaces.
//!
//! This owner transports stored records and retains the exact requested target.
//! Shape-preserving curve mapping and target-model region admission compose
//! this stage rather than interpreting its output as a complete conversion.

use crate::crs::frame::GeometryTransformFrame;
use crate::crs::{Shape, TransformExecution, TransformOptions, TransformPlan};
use crate::error::Result;
use crate::geometry::Point;
use crate::geometry::space::{
    DirectedRegionAdmission, GeometryModel, PlanarRegionAdmission, ReinterpretationAdmission, Space,
};
use crate::geometry::storage::areal::PolygonRegionRow;
use crate::geometry::storage::{
    ArrayRows, GeometryArrayStorage, LogicalRow, ShapeRow, StorageLayout,
};

/// Input longitude meaning for the actually selected coordinate executor.
#[derive(Clone, Copy)]
pub(crate) enum SourceCoordinateSheet {
    /// Cartesian coordinates, including literal geographic Planar travel.
    Literal,
    /// Physical geographic points on a periodic source sheet.
    Geographic(crate::geographic::GeographicFrame),
}

impl SourceCoordinateSheet {
    /// Isolated sites and spherical arc endpoints denote physical locations,
    /// even when the selected operation itself does no longitude wrapping.
    pub(crate) const fn for_sites(domain: crate::geometry::TopologyDomain) -> Self {
        use crate::geometry::TopologyDomain;
        match domain {
            TopologyDomain::Cartesian => Self::Literal,
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
                Self::Geographic(frame)
            },
        }
    }

    /// Preserve literal coordinates or choose a physical alias before execution.
    pub(crate) fn longitude(self, longitude: f64) -> Result<f64> {
        match self {
            Self::Literal => Ok(longitude),
            Self::Geographic(frame) => {
                let axis = frame.longitude();
                axis.shortest_alias_step(0.0, longitude)
                    .map(|step| step.delta(axis))
                    .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))
            },
        }
    }

    /// Whether this executor keeps a longitude on its current sheet.
    ///
    /// A literal sheet performs no longitude admission. A geographic sheet's
    /// existing alias selection stays fallible. Signed zero does not change
    /// the topological coordinate.
    fn keeps_longitude(self, longitude: f64) -> Result<bool> {
        match self {
            Self::Literal => Ok(true),
            Self::Geographic(_) => Ok(crate::geometry::same_topological_coordinate(
                self.longitude(longitude)?,
                longitude,
            )),
        }
    }

    /// Check both endpoints in order, stopping at the first changed alias.
    /// This does not certify the interior of a longitude interval.
    pub(crate) fn keeps_longitude_endpoints(self, [first, last]: [f64; 2]) -> Result<bool> {
        Ok(self.keeps_longitude(first)? && self.keeps_longitude(last)?)
    }

    /// Apply the sheet spelling without editing original Z/M records.
    pub(crate) fn point(self, point: Point) -> Result<Point> {
        Ok(point.with_xy_raw(self.longitude(point.x)?, point.y))
    }

    /// Choose a physical geographic alias near one bounded source window.
    ///
    /// Literal Planar coordinates retain their spelling. Z/M remain original
    /// record values; only the geometric source-sheet representative changes.
    pub(crate) fn point_near(self, point: Point, longitude: f64) -> Result<Point> {
        let point = self.point(point)?;
        match self {
            Self::Literal => Ok(point),
            Self::Geographic(frame) => frame
                .longitude()
                .nearest_longitude_alias(longitude, point.x)
                .map(|x| point.with_xy_raw(x, point.y))
                .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string())),
        }
    }
}

/// One coordinate operation with its exact requested output interpretation.
///
/// Both unreferenced Spaces use a coordinate identity; one-sided missing CRS
/// is rejected during construction. Source and target model differences do
/// not make an identity coordinate operation a shape-preserving conversion.
pub(crate) struct SpaceCoordinateTransform {
    operation: Option<TransformPlan>,
    target: Space,
    source_model: GeometryModel,
    target_admission: Option<ReinterpretationAdmission>,
    identity_admission: Option<ReinterpretationAdmission>,
    /// A geocentric source or target needs a present physical source Z.
    requires_physical_z: bool,
}

mod request;
pub(crate) use request::{ObservedCoordinateExecution, SpaceCoordinateRequest};
mod phases;
pub(crate) use phases::{CoordinateObservation, NativePhaseKind, NativePhaseMap, PhaseSample};
mod stages;
pub(crate) use stages::{
    CoordinateBoxDomain, CoordinateBoxImage, CoordinateChartAffine, CoordinateDomainRelation,
    CoordinateDomainRequirement, CoordinateGeographicBoxRegularity, CoordinateMapDomain,
    CoordinateMapUse, CoordinateNormalArc, CoordinateSurfaceRegularity, FixedCoordinateAffine,
    ForwardGridCell, ForwardGridPartition, GridSubdivision, InverseDomain, NativeInputAxis,
    NativeInputProduct, ObservedCoordinateBranch, RawCoordinateSample, SourceNominationCell,
    WorkingGridCell, binary64_cell,
};

impl SpaceCoordinateTransform {
    /// Preserve the prepared operation, runtime and endpoint interpretation.
    ///
    /// Only execution observations are fresh; concurrent prepared-source queries
    /// cannot consume one another's warnings or selected-operation diagnostics.
    pub(crate) fn for_invocation(&self) -> Self {
        Self {
            operation: self.operation.as_ref().map(TransformPlan::for_invocation),
            target: self.target.clone(),
            source_model: self.source_model,
            target_admission: self.target_admission.clone(),
            identity_admission: self.identity_admission.clone(),
            requires_physical_z: self.requires_physical_z,
        }
    }

    /// Source model and selected executor jointly determine point sheet spelling.
    pub(crate) fn source_coordinate_sheet(&self) -> SourceCoordinateSheet {
        if self.is_raw_web_mercator_forward() {
            SourceCoordinateSheet::for_sites(self.source_domain())
        } else {
            SourceCoordinateSheet::Literal
        }
    }

    /// Resolve the CRS operation, source epoch and exact target metadata.
    ///
    /// A geocentric target requires a source CRS declaring three physical axes.
    /// Record admission requires present Z for a geocentric source or target;
    /// a carried attribute on a two-dimensional source is never substituted for
    /// physical height when converting to a geocentric target.
    pub(crate) fn new(source: &Space, target: Space, options: TransformOptions) -> Result<Self> {
        let (frame, target) = GeometryTransformFrame::for_spaces(source, target, options)?;
        Self::from_frame(source, target, frame)
    }

    /// Resolve this direct endpoint operation in a joint preparation's runtime.
    ///
    /// The source and exact target retain their own models and epochs. This
    /// changes provider-state acquisition, not native operation selection.
    pub(crate) fn new_at(
        source: &Space,
        target: Space,
        options: TransformOptions,
        state: std::sync::Arc<super::RuntimeState>,
    ) -> Result<Self> {
        let (frame, target) =
            GeometryTransformFrame::for_spaces_at(source, target, options, state)?;
        Self::from_frame(source, target, frame)
    }

    /// Admit model/axis capabilities using the same resolved endpoint operation.
    fn from_frame(
        source: &Space,
        target: Space,
        frame: Option<GeometryTransformFrame>,
    ) -> Result<Self> {
        let requires_physical_z = match &frame {
            Some(frame) => {
                let target_geocentric = super::transformer::geometry_is_geocentric_at(
                    frame.target.as_str(),
                    &frame.state,
                )?;
                if target_geocentric
                    && super::transformer::geometry_spatial_axis_count_at(
                        frame.source.as_str(),
                        &frame.state,
                    )? != 3
                {
                    return Err(crate::geometry::GeometryErrorKind::projection(
                        "geocentric conversion requires a source CRS declaring physical height and present Z coordinates; declare a suitable three-dimensional source CRS and supply Z",
                    ));
                }
                target_geocentric
                    || super::transformer::geometry_is_geocentric_at(
                        frame.source.as_str(),
                        &frame.state,
                    )?
            },
            _ => false,
        };
        // Reinterpretation's Planar admission classifies the *source* selected
        // region. Mapped coordinates must never enter that classifier: a polar
        // projection can bound a source exterior, and metres are not angles.
        let target_admission = match &frame {
            Some(frame) => {
                ReinterpretationAdmission::new_with_state(&target, &target, &frame.state)?
            },
            None => None,
        };
        let operation = frame.map(TransformPlan::from_geometry_frame).transpose()?;
        let identity_admission = match &operation {
            Some(operation)
                if target.model() == GeometryModel::Planar
                    && source.model() != GeometryModel::Planar
                    && operation.is_identity() =>
            {
                ReinterpretationAdmission::new_with_state(
                    source,
                    &target,
                    operation.runtime_state(),
                )?
            },
            _ => None,
        };
        Ok(Self {
            operation,
            target,
            source_model: source.model(),
            target_admission,
            identity_admission,
            requires_physical_z,
        })
    }

    /// Exact requested target, including an absent epoch and the chosen model.
    pub(crate) const fn target(&self) -> &Space {
        &self.target
    }

    /// Whether the actual coordinate operation is an identity, independently of models.
    pub(crate) fn is_coordinate_identity(&self) -> bool {
        self.operation
            .as_ref()
            .is_none_or(TransformPlan::is_identity)
    }

    /// Fixed direct executor whose source bank aliases reach the kernel unchanged.
    pub(crate) fn is_raw_web_mercator_forward(&self) -> bool {
        self.operation.as_ref().is_some_and(|operation| {
            operation.is_raw_web_mercator_forward()
                && operation.source_geographic_frame()
                    == Some(crate::geographic::GeographicFrame::crs84())
        })
    }

    /// Candidate target rectangles from this actual prepared fixed operation.
    ///
    /// Input bounds use source coordinate units. `None` leaves the candidate
    /// unresolved, including a coarse box crossing a domain edge. These bounds
    /// neither execute a different operation nor admit selected interiors.
    pub(crate) fn candidate_forward_bounds(
        &self,
        source: crate::geometry::Bounds,
    ) -> Option<Vec<crate::geometry::Bounds>> {
        self.operation.as_ref()?.candidate_forward_bounds(source)
    }

    /// Source-degree rectangle of this actual fixed raw Mercator executor.
    ///
    /// The input is an outward target-plane work window. Periodic consumers
    /// select the appropriate original source sheets within this conservative preimage;
    /// no adaptive operation or geographic middle is selected here.
    pub(crate) fn mercator_source_bounds(
        &self,
        bounds: crate::geometry::Bounds,
    ) -> crate::geometry::Bounds {
        debug_assert!(self.is_raw_web_mercator_forward());
        super::in_core::raw_web_mercator_source_bounds(bounds)
    }

    /// Known excluded source pole of the actual cut-free planar map.
    ///
    /// Absence means this descriptor does not cover the selected operation;
    /// projection observations alone do not supply whole-domain admission.
    pub(crate) fn planar_map_excluded_pole(&self) -> Option<crate::geographic::GeodeticPole> {
        self.operation
            .as_ref()
            .and_then(TransformPlan::planar_map_excluded_pole)
    }

    /// Native-source coordinate of the selected fixed azimuthal map's exclusion.
    ///
    /// Source axes, angular units and prime meridian come from the same plan
    /// that executes the samples; this does not select a geographic middle.
    pub(crate) fn planar_map_excluded_point(&self) -> Result<Option<Point>> {
        let Some(operation) = &self.operation else {
            return Ok(None);
        };
        let Some((longitude, latitude)) = operation.planar_map_excluded_point() else {
            return Ok(None);
        };
        operation
            .source_geographic_frame()
            .expect("a fixed geographic forward kernel has a source frame")
            .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
            .map(Some)
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))
    }

    /// Missing target pole and native origin of the actual fixed polar inverse.
    pub(crate) fn polar_inverse_reference(
        &self,
    ) -> Option<(crate::geographic::GeodeticPole, Point)> {
        self.operation
            .as_ref()
            .and_then(TransformPlan::polar_inverse_reference)
            .map(|(pole, [x, y])| (pole, Point::new_raw_xy(x, y)))
    }

    /// Source-X conditioning interval of the actual selected Mercator inverse.
    pub(crate) fn mercator_inverse_longitude_step(&self) -> Option<f64> {
        self.operation
            .as_ref()
            .and_then(TransformPlan::mercator_inverse_longitude_step)
    }

    /// Admit a horizontal map for complete curves and selected interiors.
    ///
    /// Two-dimensional source Z is carried, while a compound vertical component
    /// transforms source-evaluated Z separately. Metadata or the complete actual
    /// held programme must establish horizontal independence. Geocentric
    /// endpoints and genuinely height-coupled datum shifts require vertex work.
    pub(crate) fn admit_continuum(&self) -> Result<()> {
        if !self.metadata_horizontal_map_depends_on_height()? {
            return Ok(());
        }
        // Intrinsic endpoint coupling needs no native request. In particular,
        // opening one would wrap this owning geometry error as a CRS transform
        // failure before the caller can choose its vertex alternative.
        if self.requires_physical_z {
            return Err(Self::continuum_height_error());
        }
        #[expect(
            clippy::redundant_closure_for_method_calls,
            reason = "the method item does not satisfy the callback for every request lifetime"
        )]
        let independent = self.with_request(|held| held.can_map_sample_xy())?;
        // Native inspection errors retain their ordinary cause. An unavailable
        // continuum capability is classified here, outside native execution's
        // CRS-error translation.
        if !independent {
            return Err(Self::continuum_height_error());
        }
        Ok(())
    }

    fn continuum_height_error() -> crate::error::Error {
        crate::geometry::GeometryErrorKind::projection(
            "to_space requires a height-independent horizontal map for curves and areas; use to_space_vertices to transform each stored vertex with its own Z",
        )
    }

    /// Conservative metadata classification before actual programme inspection.
    ///
    /// `false` establishes independence from the declared semantics; `true`
    /// can still be refined by the held native owner. Distinct datum objects
    /// remain distinct, including a datum versus a same-named ensemble.
    fn metadata_horizontal_map_depends_on_height(&self) -> Result<bool> {
        if self.is_coordinate_identity() {
            return Ok(false);
        }
        let operation = self
            .operation
            .as_ref()
            .expect("a nonidentity coordinate operation");
        let source = operation
            .geometry_source_crs()
            .expect("a geometry source CRS");
        let target = self.target.crs_str().expect("a geometry target CRS");
        let state = operation.runtime_state();
        if self.requires_physical_z {
            return Ok(true);
        }
        if super::transformer::geometry_has_geographic_height_at(source, state)? {
            let source_object = super::ProjObject::new_with_state(source, state)?;
            let target_object = super::ProjObject::new_with_state(target, state)?;
            Ok(
                !source_object.has_equivalent_horizontal_datum(&target_object)?
                    || operation.geometry_epoch_changes(),
            )
        } else {
            Ok(false)
        }
    }

    /// Source interpretation bound to the same admitted coordinate operation.
    pub(crate) fn source_domain(&self) -> crate::geometry::TopologyDomain {
        use crate::geometry::TopologyDomain;
        let frame = || {
            self.operation
                .as_ref()
                .and_then(TransformPlan::source_geographic_frame)
                .expect("a geographic source Space retains its geographic frame")
        };
        match self.source_model {
            GeometryModel::Planar => TopologyDomain::Cartesian,
            GeometryModel::Chart => TopologyDomain::Chart(frame()),
            GeometryModel::Spherical => TopologyDomain::Spherical(frame()),
        }
    }

    /// Exact target edge interpretation, including identity-coordinate conversions.
    pub(crate) fn target_domain(&self) -> crate::geometry::TopologyDomain {
        use crate::geometry::TopologyDomain;
        let frame = || {
            self.operation
                .as_ref()
                .and_then(TransformPlan::target_geographic_frame)
                .expect("a geographic target Space retains its geographic frame")
        };
        match self.target.model() {
            GeometryModel::Planar => TopologyDomain::Cartesian,
            GeometryModel::Chart => TopologyDomain::Chart(frame()),
            GeometryModel::Spherical => TopologyDomain::Spherical(frame()),
        }
    }

    /// Source CRS for the original-source ellipsoid authority.
    pub(crate) fn source_crs(&self) -> Option<&str> {
        self.operation
            .as_ref()
            .and_then(TransformPlan::geometry_source_crs)
    }

    /// Runtime snapshot shared with actual execution, absent for unreferenced identity.
    pub(crate) fn runtime_state(&self) -> Option<&crate::crs::RuntimeState> {
        self.operation
            .as_ref()
            .map(|operation| operation.runtime_state().as_ref())
    }

    /// Shared coordinate-execution observations, absent for unreferenced input.
    ///
    /// The handle survives detached execution so the public boundary can drain
    /// PROJ accuracy diagnostics after the complete geometry has been produced.
    pub(crate) fn execution(&self) -> Option<TransformExecution> {
        self.operation.as_ref().map(TransformPlan::execution)
    }

    /// Transform one selected source XY sample before target-curve publication.
    ///
    /// The target geographic chart is retained so its cut and side decisions
    /// can be made by the shape-conversion owner. This operation supplies no
    /// Z lane; a caller using it for represented curves must first establish
    /// that the horizontal map is independent of source height. Z/M are
    /// evaluated and transported only if the sample is eventually published.
    /// Identity geometry requires no synthesized height, while its original
    /// records must still satisfy physical-height admission.
    #[cfg(test)]
    pub(crate) fn map_sample_xy(&self, point: Point) -> Result<Point> {
        self.with_request(|request| request.map_sample_xy(point))
    }

    /// Transport an original or source-evaluated record before site resolution.
    ///
    /// A generated record must first evaluate its Z/M on the original source
    /// curve. PROJ then applies any vertical coordinate operation to that Z;
    /// the source CRS decides whether it is an axis or a carried attribute.
    /// M is carried literally and never becomes the coordinate epoch. Co-located
    /// records must be resolved only after this per-record operation, since a
    /// vertical map need not commute with averaging.
    ///
    /// This retains the target chart for subsequent cut/side publication.
    /// It is not curve/interior admission and makes no whole-shape claim.
    #[cfg(test)]
    pub(crate) fn map_sample_record(&self, point: Point) -> Result<Point> {
        self.with_request(|request| request.map_sample_record(point))
    }

    /// Map a present original Z before contributor averaging, without resampling XY.
    #[cfg(test)]
    pub(crate) fn map_sample_z(&self, point: Point, z: f64) -> Result<f64> {
        self.with_request(|request| request.map_sample_z(point, z))
    }

    /// Transport a record and observe native projection preparations on its
    /// actual selected operation, including native retries.
    ///
    /// The trace owns inert metadata only. The construction owner must still
    /// partition known cuts and admit every selected source interior; a finite
    /// sample or unchanged candidate is not a continuity/domain certificate.
    #[cfg(test)]
    pub(crate) fn map_sample_record_observed(
        &self,
        point: Point,
    ) -> Result<(Point, crate::crs::ProjectionTrace)> {
        self.with_request(|request| request.map_sample_record_observed(point))
    }

    /// Transform stored vertices and admit the complete target model.
    ///
    /// Geometry kind and component layout are retained. Original vertices are
    /// transformed once, and no claim is made about the image of their
    /// intervening curves. Full and selected regions must remain representable
    /// by the requested target model.
    pub(crate) fn transform_vertices(&self, shape: &Shape) -> Result<Shape> {
        // Physical record admission belongs to the source API, before native
        // execution/diagnostic policy wraps genuine coordinate failures.
        self.admit_source_axes(ShapeRow::Shape(shape))?;
        self.with_request(|request| request.transform_vertices(shape))
    }

    /// Convert canonical array rows directly, retaining nullable row ownership.
    ///
    /// Packed points, lines and polygons write selected coordinates and CSR
    /// offsets directly into their final columns. No computed-edge publication
    /// or per-row Shape expansion runs on that path. Mixed rows use the same
    /// scalar coordinate and representation owners. Failures name the first
    /// failing logical row, including duplicate gathers.
    pub(crate) fn transform_vertices_rows(
        &self,
        source: &ArrayRows,
    ) -> crate::error::BatchResult<ArrayRows> {
        self.with_request_rows(|request| {
            request.transform_vertices_rows(source, self.source_coordinate_sheet())
        })
    }

    fn transform_vertices_rows_in_request(
        &self,
        source: &ArrayRows,
        request: &SpaceCoordinateRequest<'_>,
        sheet: SourceCoordinateSheet,
    ) -> crate::error::BatchResult<ArrayRows> {
        use crate::error::BatchError;
        use crate::geometry::storage::packed_columns::{
            PackedColumnOutput, assemble_packed_output, map_selected_vertices,
        };

        let row_error = |row, error| BatchError::Row { row, error };
        if self.requires_physical_z {
            for row in source.logical_rows() {
                if let LogicalRow::Present { logical, row } = row
                    && let Err(error) = self.admit_source_axes(row)
                {
                    Self::check_vertex_prefix(source, logical, request, sheet)?;
                    return Err(row_error(logical, error));
                }
            }
        }
        let literal_identity =
            self.is_coordinate_identity() && matches!(sheet, SourceCoordinateSheet::Literal);
        let mapped = if literal_identity {
            let coordinate_failure = self
                .operation
                .as_ref()
                .and_then(|operation| operation.admit_identity_rows(source).err());
            let prefix = coordinate_failure
                .as_ref()
                .and_then(|failure| failure.coordinate)
                .unwrap_or(source.len());
            for row in source.logical_rows().take(prefix) {
                if let LogicalRow::Present { logical, row } = row {
                    if let Some(admission) = &self.identity_admission {
                        admission
                            .row(row)
                            .map_err(|error| row_error(logical, error))?;
                    }
                    self.admit_mapped_row(row)
                        .map_err(|error| row_error(logical, error))?;
                }
            }
            if let Some(failure) = coordinate_failure {
                return Err(match failure.coordinate {
                    Some(row) => row_error(row, failure.error),
                    None => BatchError::Batch(failure.error),
                });
            }
            source.clone()
        } else if let Some(columns) = source.packed_columns() {
            let output = match map_selected_vertices(
                columns,
                |x, y, zt| request.execute_vertex_columns(x, y, zt),
                sheet,
            ) {
                Ok(output) => output,
                Err(failure) => {
                    if let BatchError::Row { row: failed, .. } = &failure {
                        // Bulk coordinate execution can encounter a later bad
                        // coordinate before target admission visits an earlier
                        // row. Revisit only that successful prefix on failure.
                        Self::check_vertex_prefix(source, *failed, request, sheet)?;
                    }
                    return Err(failure);
                },
            };
            let layout = if matches!(&output, PackedColumnOutput::Points(_)) {
                StorageLayout::PresentOnly
            } else {
                StorageLayout::LogicalRows
            };
            let mapped = ArrayRows::admit(
                std::sync::Arc::new(assemble_packed_output(output)),
                source.missing().cloned(),
                layout,
            )
            .map_err(BatchError::Batch)?;
            for row in mapped.logical_rows() {
                if let LogicalRow::Present { logical, row } = row {
                    if let Some(admission) = &self.identity_admission {
                        let Some(LogicalRow::Present { row: original, .. }) =
                            source.logical_row(logical)
                        else {
                            unreachable!("vertex conversion preserves present logical rows");
                        };
                        admission
                            .row(original)
                            .map_err(|error| row_error(logical, error))?;
                    }
                    self.admit_mapped_row(row)
                        .map_err(|error| row_error(logical, error))?;
                }
            }
            mapped
        } else {
            let mut shapes = Vec::with_capacity(source.len());
            for row in source.logical_rows() {
                shapes.push(match row {
                    LogicalRow::Missing { .. } => ArrayRows::missing_placeholder(),
                    LogicalRow::Present { logical, row } => row
                        .with_shape(|shape| request.transform_vertices_on_sheet(shape, sheet))
                        .and_then(std::convert::identity)
                        .map_err(|error| row_error(logical, error))?,
                });
            }
            // Scalar conversion already published the target region metadata.
            return ArrayRows::admit(
                std::sync::Arc::new(GeometryArrayStorage::Mixed(shapes)),
                source.missing().cloned(),
                StorageLayout::LogicalRows,
            )
            .map_err(BatchError::Batch);
        };
        match (self.source_model, self.target.model()) {
            (GeometryModel::Planar, GeometryModel::Chart | GeometryModel::Spherical) => {
                Ok(mapped.with_directed_regions())
            },
            (GeometryModel::Chart | GeometryModel::Spherical, GeometryModel::Planar) => {
                mapped.with_planar_regions().map_err(BatchError::Batch)
            },
            _ => Ok(mapped),
        }
    }

    fn check_vertex_prefix(
        source: &ArrayRows,
        end: usize,
        request: &SpaceCoordinateRequest<'_>,
        sheet: SourceCoordinateSheet,
    ) -> crate::error::BatchResult<()> {
        for row in source.logical_rows().take(end) {
            if let LogicalRow::Present { logical, row } = row {
                row.with_shape(|shape| request.transform_vertices_on_sheet(shape, sheet))
                    .and_then(std::convert::identity)
                    .map_err(|error| crate::error::BatchError::Row {
                        row: logical,
                        error,
                    })?;
            }
        }
        Ok(())
    }

    /// Admit original physical-axis requirements without executing coordinates.
    ///
    /// Retained group factories use this before candidate pruning. In particular,
    /// carried Z cannot stand in for a CRS that never declared physical height.
    /// Complete-curve height independence is a separate continuum admission.
    pub(crate) fn admit_source_axes(&self, row: ShapeRow<'_>) -> Result<()> {
        if !self.requires_physical_z {
            return Ok(());
        }
        match row {
            ShapeRow::Shape(shape) => admit_physical_z_shape(shape),
            ShapeRow::Handle(handle) => admit_physical_z_shape(handle.shape()),
            ShapeRow::Point(point) => {
                if point.z().is_some() {
                    Ok(())
                } else {
                    Err(missing_physical_z())
                }
            },
            ShapeRow::Packed(row) => {
                if row.coord_count() == 0 || row.axes().has_z() {
                    Ok(())
                } else {
                    Err(missing_physical_z())
                }
            },
        }
    }

    fn admit_mapped_row(&self, row: ShapeRow<'_>) -> Result<()> {
        if let Some(admission) = &self.target_admission {
            admission.row(row)?;
        }
        if self.target.model() == GeometryModel::Planar {
            let full = match row {
                ShapeRow::Shape(shape) => shape.has_full_polygon(),
                ShapeRow::Handle(handle) => handle.shape().has_full_polygon(),
                ShapeRow::Packed(packed) => {
                    matches!(packed.polygon_region(), Some(PolygonRegionRow::Full))
                },
                ShapeRow::Point(_) => false,
            };
            if full {
                return Err(crate::geometry::GeometryErrorKind::FullRequiresGeographicSpace.into());
            }
        }
        Ok(())
    }

    /// Admit a complete already-mapped construction in the requested target.
    ///
    /// Curve and region construction has already chosen the mapped support and
    /// side ownership. This does not execute coordinates or apply source-side
    /// reinterpretation admission.
    pub(crate) fn admit_shape_output(&self, shape: Shape) -> Result<Shape> {
        self.admit_mapped_row(ShapeRow::Shape(&shape))?;
        Ok(shape)
    }

    fn admit_vertices(&self, shape: Shape) -> Result<Shape> {
        let shape = if self.source_model == GeometryModel::Planar
            && self.target.model() != GeometryModel::Planar
        {
            DirectedRegionAdmission::default()
                .admit(&shape)
                .unwrap_or(shape)
        } else {
            shape
        };
        self.admit_mapped_row(ShapeRow::Shape(&shape))?;
        match (self.source_model, self.target.model()) {
            (GeometryModel::Chart | GeometryModel::Spherical, GeometryModel::Planar) => {
                Ok(PlanarRegionAdmission::default()
                    .admit(&shape)?
                    .unwrap_or(shape))
            },
            _ => Ok(shape),
        }
    }
}

fn missing_physical_z() -> crate::error::Error {
    crate::geometry::GeometryErrorKind::projection(
        "geocentric conversion requires present physical Z coordinates; supply Z in a suitable three-dimensional source CRS",
    )
}

fn admit_physical_z_shape(shape: &Shape) -> Result<()> {
    use crate::geometry::{MetricSupportRun, RunIdentity};
    let missing = shape.for_each_first_support_run(RunIdentity::Full, |run| {
        let present = match run {
            MetricSupportRun::Point(point) => point.z().is_some(),
            MetricSupportRun::MultiPoint(points) => points.is_empty() || points.axes().has_z(),
            MetricSupportRun::SegmentChain(coords) => coords.is_empty() || coords.axes().has_z(),
        };
        if present {
            std::ops::ControlFlow::Continue(())
        } else {
            std::ops::ControlFlow::Break(())
        }
    });
    if missing.is_break() {
        Err(missing_physical_z())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{MOrdinate, ZOrdinate};

    #[test]
    fn sheet_check_keeps_literal_inputs_and_stops_at_the_first_alias() {
        let geographic =
            SourceCoordinateSheet::Geographic(crate::geographic::GeographicFrame::crs84());
        assert!(geographic.keeps_longitude_endpoints([-0.0, 10.0]).unwrap());
        assert!(
            !geographic
                .keeps_longitude_endpoints([360.0, f64::NAN])
                .unwrap()
        );
        geographic
            .keeps_longitude_endpoints([0.0, f64::NAN])
            .expect_err("a geographic sheet rejects a nonfinite endpoint");
        assert!(
            SourceCoordinateSheet::Literal
                .keeps_longitude_endpoints([360.0, f64::NAN])
                .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn complete_space_coordinate_stage_transports_vertices_and_attributes() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:3857")),
            GeometryModel::Planar,
        )
        .unwrap();
        let plan =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let input = Shape::Point(Point::new_raw_axes(
            1.0,
            0.0,
            ZOrdinate(Some(13.0)),
            MOrdinate(Some(-0.0)),
        ));
        let Shape::Point(point) = plan.transform_vertices(&input).unwrap() else {
            panic!("a point retains its kind during vertex transport");
        };
        assert!((point.x - 111_319.490_793_273_57).abs() < 1.0e-7);
        assert_eq!(point.y, 0.0);
        assert_eq!(point.z(), Some(13.0));
        assert_eq!(point.m().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(plan.target(), &target);
        assert_eq!(
            plan.map_sample_xy(Point::new_raw_xy(1.0, 0.0)).unwrap(),
            point.to_xy()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn observed_record_retains_the_executed_projection_and_source_fields() {
        let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +lon_0=20 +datum=WGS84 +units=m +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        assert!(
            !operation.operation.as_ref().unwrap().is_in_core(),
            "this control exercises the native projection observer"
        );
        let input = Point::new_raw_axes(10.0, 5.0, ZOrdinate(Some(13.0)), MOrdinate(Some(-0.0)));
        let (point, trace) = operation.map_sample_record_observed(input).unwrap();
        assert!((point.x + 1_113_194.907_932_735_7).abs() < 1.0e-7);
        assert!((point.y - 552_885.451_058_36).abs() < 1.0e-7);
        assert_eq!(point.z(), Some(13.0));
        assert_eq!(point.m().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(trace.selected_candidate(), None);
        let projection = trace
            .horizontal_stages()
            .find(|site| {
                site.candidate == -1 && site.method.as_deref() == Some("eqc") && site.event == 1
            })
            .expect("the fixed equidistant cylindrical projection was observed");
        assert!((projection.coordinate[0] - (-10.0_f64).to_radians()).abs() < 1.0e-15);
        assert!((projection.coordinate[1] - 5.0_f64.to_radians()).abs() < 1.0e-15);
        assert_eq!(projection.direction, proj_sys::PJ_DIRECTION_PJ_FWD);
        assert_eq!(operation.map_sample_record(input).unwrap(), point);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn observed_projection_failure_releases_the_callback_before_the_next_map() {
        let target_crs = "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs";
        let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let error = operation
            .with_request(|held| {
                let error = held
                    .map_sample_record_observed(Point::new_raw_xy(180.0, 0.0))
                    .unwrap_err();
                assert!(
                    matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                        )
                    ),
                    "the held executor retains its native domain cause: {error:?}"
                );
                Err::<(), _>(error)
            })
            .unwrap_err();
        assert!(
            matches!(
                error.kind(),
                crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform {
                    from, to, message, ..
                }) if from.as_ref() == "OGC:CRS84"
                    && to.as_ref() == target_crs
                    && message.contains("projection failed")
            ),
            "the ordinary request retains the operation and native cause: {error:?}"
        );
        // Ordinary execution follows the failed observed call on the same cached
        // pipeline. Native must no longer hold that call's stack callback state.
        let point = operation
            .map_sample_record(Point::new_raw_xy(1.0, 0.0))
            .unwrap();
        assert!(point.x.is_finite() && point.x > 0.0);
        assert!(point.y.abs() < 1.0e-9);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_gnomonic_inverse_preserves_small_and_far_offsets() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +lat_0=0 +lon_0=0 +R=1 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static("+proj=longlat +R=1 +type=crs")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                for x in [1.0e-10_f64, 1.0e8, -1.0e8] {
                    let input =
                        Point::new_raw_axes(x, 0.0, ZOrdinate(Some(13.0)), MOrdinate(Some(-0.0)));
                    let point = held.map_sample_record(input)?;
                    let expected = x.atan().to_degrees();
                    assert!(
                        (point.x - expected).abs() < 1.0e-12,
                        "{x}: {} != {expected}",
                        point.x
                    );
                    assert_eq!(point.y, 0.0);
                    assert_eq!(point.z(), Some(13.0));
                    assert_eq!(point.m().unwrap().to_bits(), (-0.0_f64).to_bits());
                }
                Ok(())
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::equatorial_below_native_origin_threshold(
        "+proj=gnom +lat_0=0.0000000028647889756541163 +lon_0=0 +R=1 +units=m +type=crs",
        0.0
    )]
    #[case::oblique_above_native_origin_threshold(
        "+proj=gnom +lat_0=0.000000011459155902616465 +lon_0=0 +R=1 +units=m +type=crs",
        -2.0e-10
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_gnomonic_uses_the_actual_native_near_equatorial_mode(
        #[case] target_crs: &'static str,
        #[case] expected_y: f64,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static("+proj=longlat +R=1 +type=crs")));
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        assert!(
            !operation.operation.as_ref().unwrap().is_in_core(),
            "authored Gnomonic coordinates must use their actual native operation"
        );
        let point = operation
            .map_sample_xy(Point::new_raw_xy(0.0, 0.0))
            .unwrap();
        // Native spherical Gnomonic selects equatorial mode below 1e-10
        // radians. Above that threshold, this equatorial source point maps to
        // y = -tan(phi0); at phi0 = 2e-10 the cubic term is below 3e-30.
        assert!(
            (point.y - expected_y).abs() < 1.0e-24,
            "{target_crs}: {} != {expected_y}",
            point.y
        );
        assert_eq!(point.x, 0.0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn chosen_image_sample_transports_original_planar_parameter_ordinates() {
        use crate::geometry::{SourceArcContext, SourceCurve};

        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let northing = |latitude: f64| {
            6_378_137.0
                * (std::f64::consts::FRAC_PI_4 + latitude.to_radians() * 0.5)
                    .tan()
                    .ln()
        };
        let end = northing(80.0);
        let parameter = northing(60.0) / end;
        let mut curve = SourceCurve::new(
            [
                Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(10.0)), MOrdinate(Some(0.0))),
                Point::new_raw_axes(0.0, end, ZOrdinate(Some(110.0)), MOrdinate(Some(100.0))),
            ],
            SourceArcContext::cartesian(),
        )
        .unwrap();
        let xy = curve.sample_xy(parameter).unwrap();
        let (z, m) = curve.sample_ordinates(parameter).unwrap();
        let mapped = operation
            .map_sample_record(Point::new_raw_axes(xy.x, xy.y, z, m))
            .unwrap();
        assert!(mapped.x.abs() < 1.0e-10);
        assert!((mapped.y - 60.0).abs() < 1.0e-10);
        assert!((mapped.z().unwrap() - (10.0 + parameter * 100.0)).abs() < 1.0e-12);
        assert!((mapped.m().unwrap() - parameter * 100.0).abs() < 1.0e-12);
        // The source-Mercator parameter is about 0.541, not the target
        // latitude chord's fraction 60/80. This stage does not add a vertex
        // merely to retain that intervening attribute field.
        assert!((mapped.m().unwrap() - 75.0).abs() > 20.0);
        assert_eq!(operation.map_sample_xy(xy).unwrap(), mapped.to_xy());
    }

    #[test]
    fn unreferenced_coordinate_stage_keeps_the_original_value() {
        let space = Space::default();
        let plan =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let input = Shape::Point(Point::new_raw_xy(1.0, 2.0));
        assert_eq!(plan.transform_vertices(&input).unwrap(), input);
        assert_eq!(plan.target(), &space);
    }

    #[rstest::rstest]
    #[case::xy("EPSG:4978", None)]
    #[case::carried_z("EPSG:4978", Some(1_000.0))]
    #[case::bound_geocentric(
        "+proj=geocent +ellps=clrk66 +towgs84=1,2,3 +units=m +type=crs",
        Some(1_000.0)
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geocentric_target_rejects_a_two_dimensional_source_declaration(
        #[case] target: &'static str,
        #[case] z: Option<f64>,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
        let target = Space::planar(Frame::Crs(crs_arc_static(target)));
        let input = Shape::Point(Point::new_raw_axes(0.0, 0.0, ZOrdinate(z), MOrdinate(None)));
        let error = SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
            .and_then(|operation| operation.transform_vertices(&input))
            .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Projection(_))
        ));
        assert!(error.to_string().contains("three-dimensional source CRS"));
    }

    #[rstest::rstest]
    #[case::geocentric_target("EPSG:4979", "EPSG:4978", 0.0)]
    #[case::geocentric_source("EPSG:4978", "EPSG:4326", 6_378_137.0)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geocentric_conversion_requires_present_z_in_a_physical_source(
        #[case] source: &'static str,
        #[case] target: &'static str,
        #[case] x: f64,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static(source)));
        let target = Space::planar(Frame::Crs(crs_arc_static(target)));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let point = Point::new_raw_xy(x, 0.0);
        let error = operation
            .transform_vertices(&Shape::Point(point))
            .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Projection(_))
        ));
        assert!(error.to_string().contains("present physical Z"));
        operation
            .with_request(|held| {
                let sample_error = held.map_sample_record(point).unwrap_err();
                assert!(matches!(
                    sample_error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::Projection(_)
                    )
                ));
                assert!(sample_error.to_string().contains("present physical Z"));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geocentric_identity_geometry_keeps_original_height_admission_separate() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        let source = crate::io::parse_wkt("LINESTRING Z(0 0 1,1 0 2)").unwrap();
        operation
            .admit_source_axes(ShapeRow::Shape(&source))
            .unwrap();
        operation.admit_continuum().unwrap();
        let xy = Point::new_raw_xy(0.25, 0.75);
        let geometry = operation.map_sample_xy(xy).unwrap();
        assert_eq!((geometry.x, geometry.y, geometry.z()), (0.25, 0.75, None));
        assert!(matches!(
            operation.map_sample_record(xy).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Projection(_))
        ));
        operation
            .with_request(|held| {
                held.with_stable_selection(|| {
                    let geometry = held.map_sample_xy(xy)?;
                    assert_eq!((geometry.x, geometry.y, geometry.z()), (0.25, 0.75, None));
                    assert!(matches!(
                        held.map_sample_record(xy).unwrap_err().kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::Projection(_)
                        )
                    ));
                    let original =
                        Point::new_raw_axes(xy.x, xy.y, ZOrdinate(Some(13.0)), MOrdinate(None));
                    assert_eq!(held.map_sample_record(original)?.z(), Some(13.0));
                    assert_eq!(held.map_sample_z(xy, 17.0)?, 17.0);
                    Ok(())
                })
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::geocentric_target("EPSG:4979", "EPSG:4978")]
    #[case::geocentric_source("EPSG:4978", "EPSG:4326")]
    #[case::three_dimensional_datum_shift(
        "EPSG:4979",
        "+proj=longlat +ellps=clrk66 +towgs84=37,-11,53 +vunits=m +type=crs"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn whole_conversion_requires_vertex_alternative_for_height_dependent_maps(
        #[case] source: &'static str,
        #[case] target: &'static str,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static(source)));
        let target = Space::planar(Frame::Crs(crs_arc_static(target)));
        let operation = crate::geometry::SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(1.0),
            false,
        )
        .unwrap();
        for wkt in [
            "LINESTRING Z (0 0 13,1 1 26)",
            "POLYGON Z ((0 0 13,1 0 14,1 1 26,0 0 13))",
        ] {
            let source = crate::io::parse_wkt(wkt).unwrap();
            let error = operation.transform(&source).unwrap_err();
            assert!(
                matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::Projection(_)
                    )
                ),
                "the owning continuum rejection must survive native error translation: {error:?}"
            );
            assert!(error.to_string().contains("to_space_vertices"));
        }
    }

    #[rstest::rstest]
    #[case::two_dimensional_datum_shift("EPSG:4326", "EPSG:4258")]
    #[case::same_datum_projection("EPSG:4979", "EPSG:3857")]
    #[case::same_datum_dimension_change("EPSG:4979", "EPSG:4326")]
    #[case::compound_vertical("EPSG:4326+3855", "EPSG:3857")]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn continuum_height_admission_retains_independent_horizontal_maps(
        #[case] source: &'static str,
        #[case] target: &'static str,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static(source)));
        let target = Space::planar(Frame::Crs(crs_arc_static(target)));
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
            .unwrap()
            .admit_continuum()
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn physical_height_reaches_geocentric_output_and_returns_as_carried_height() {
        let geographic = Space::planar(Frame::Crs(crs_arc_static("EPSG:4979")));
        let geocentric = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
        let two_dimensional = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
        let input = Shape::Point(Point::new_raw_axes(
            0.0,
            0.0,
            ZOrdinate(Some(1_000.0)),
            MOrdinate(Some(-0.0)),
        ));
        let forward = SpaceCoordinateTransform::new(
            &geographic,
            geocentric.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        let Shape::Point(ecef) = forward.transform_vertices(&input).unwrap() else {
            panic!("point conversion retains its kind");
        };
        assert!((ecef.x - 6_379_137.0).abs() < 1.0e-6);
        assert!(ecef.y.abs() < 1.0e-9);
        assert!(ecef.z().unwrap().abs() < 1.0e-6);
        let Shape::Point(original) = &input else {
            unreachable!("the source record is a point");
        };
        forward
            .with_request(|held| {
                let xy = held.grid_subdivision([original.to_xy(); 2])?;
                assert!(
                    !xy.is_known(),
                    "an XY-only capability cannot invent this height"
                );
                let supplied = held.grid_subdivision([*original; 2])?;
                assert!(
                    supplied.is_known(),
                    "this actual Cartesian kernel contains no grid"
                );
                assert!(supplied.parameters().is_empty());
                assert_eq!(held.observe_sample(*original)?.mapped(), ecef);
                let missing_height = held.map_sample_record(original.to_xy()).unwrap_err();
                assert!(
                    matches!(
                        missing_height.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::Projection(_)
                        )
                    ) && missing_height.to_string().contains("present physical Z"),
                    "record admission must reject missing physical height: {missing_height:?}"
                );
                let invalid = original.with_xy_raw(0.0, 100.0);
                let Err(error) = held.grid_subdivision([invalid; 2]) else {
                    panic!("a supplied-height execution must retain its native latitude error")
                };
                // A Planar model still has geographic CRS axes. Held ingress
                // rejects this latitude before Cartesian native execution.
                assert!(
                    matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            crate::geometry::GeometryErrorKind::Projection(_)
                        )
                    ) && error
                        .to_string()
                        .contains("latitude 1e2 is outside the geographic coordinate domain"),
                    "supplied height must retain the latitude failure: {error:?}"
                );
                assert_eq!(held.observe_sample(*original)?.mapped(), ecef);
                Ok(())
            })
            .unwrap();
        let reverse = SpaceCoordinateTransform::new(
            &geocentric,
            two_dimensional.clone(),
            TransformOptions::default(),
        )
        .unwrap();
        let Shape::Point(point) = reverse.transform_vertices(&Shape::Point(ecef)).unwrap() else {
            panic!("point conversion retains its kind");
        };
        assert!(point.x.abs() < 1.0e-9);
        assert!(point.y.abs() < 1.0e-9);
        assert!((point.z().unwrap() - 1_000.0).abs() < 1.0e-6);
        assert_eq!(point.m().unwrap().to_bits(), (-0.0_f64).to_bits());
        assert_eq!(reverse.target(), &two_dimensional);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn declared_height_units_reach_record_and_original_field_transport() {
        const FEET_HEIGHT: &str = "+proj=longlat +datum=WGS84 +vunits=ft +type=crs";
        let source = Space::planar(Frame::Crs(crs_arc_static(FEET_HEIGHT)));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let original =
            Point::new_raw_axes(1.0, 0.0, ZOrdinate(Some(1_000.0)), MOrdinate(Some(17.0)));
        let mapped = operation.map_sample_record(original).unwrap();
        // One international foot is exactly 0.3048 metres. The native unit
        // conversion and its final binary64 store need only rounding-scale slack.
        assert!((mapped.z().unwrap() - 304.8).abs() < 1.0e-10);
        assert_eq!(mapped.m(), Some(17.0));
        assert!((operation.map_sample_z(original, 1_000.0).unwrap() - 304.8).abs() < 1.0e-10);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compound_vertical_units_do_not_change_the_horizontal_datum_image() {
        // Both compounds use NAVD88 vertical heights. Only its unit changes;
        // the separate NAD27 -> WGS84 horizontal datum map uses no source Z.
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4267+6360")));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326+5703")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let point =
            |z| Point::new_raw_axes(-100.0, 40.0, ZOrdinate(Some(z)), MOrdinate(Some(17.0)));
        let expected_xy = operation.map_sample_xy(point(1_000.0)).unwrap();
        let heights = [1_000.0, 1_000_000.0];
        for height in heights {
            let mapped = operation.map_sample_record(point(height)).unwrap();
            assert_eq!(mapped.to_xy(), expected_xy);
            // EPSG:9003 is the US survey foot, exactly 1200/3937 metres.
            // One micrometre covers binary64 unit conversion at these heights.
            let expected_z = height * (1_200.0 / 3_937.0);
            assert!((mapped.z().unwrap() - expected_z).abs() < 1.0e-6);
            assert!(
                (operation.map_sample_z(point(height), height).unwrap() - expected_z).abs()
                    < 1.0e-6
            );
            assert_eq!(mapped.m(), Some(17.0));
        }
        let input = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(
                heights.map(|height| Shape::Point(point(height))).to_vec(),
            )),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        let output = operation.transform_vertices_rows(&input).unwrap();
        assert_eq!(output.len(), heights.len());
        for (row, height) in output.logical_rows().zip(heights) {
            let LogicalRow::Present { row, .. } = row else {
                panic!("present input rows retain their original heights");
            };
            let Shape::Point(mapped) = row.with_shape(Clone::clone).unwrap() else {
                panic!("a point retains its kind");
            };
            assert_eq!(mapped.to_xy(), expected_xy);
            assert!((mapped.z().unwrap() - height * (1_200.0 / 3_937.0)).abs() < 1.0e-6);
            assert_eq!(mapped.m(), Some(17.0));
        }
        let mut x = [-100.0; 2];
        let mut y = [40.0; 2];
        let mut z = heights;
        operation
            .operation
            .as_ref()
            .unwrap()
            .transform_coordinates_indexed_for_shape(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
        assert_eq!(x, [expected_xy.x; 2]);
        assert_eq!(y, [expected_xy.y; 2]);
        for (z, height) in z.into_iter().zip(heights) {
            assert!((z - height * (1_200.0 / 3_937.0)).abs() < 1.0e-6);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geometry_height_admission_does_not_change_raw_coordinate_execution() {
        let raw = TransformPlan::new("EPSG:4326", "EPSG:4978").unwrap();
        let mut x = [0.0];
        let mut y = [0.0];
        let mut z = [1_000.0];
        raw.transform_coordinates(&mut x, &mut y, crate::Zt::Z(&mut z))
            .unwrap();
        assert!((x[0] - 6_379_137.0).abs() < 1.0e-6);
        assert!(y[0].abs() < 1.0e-9);
        assert!(z[0].abs() < 1.0e-6);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn vertex_conversion_admits_bounded_west_positive_surface() {
        use crate::geometry::types::SurfaceRing;

        const WEST_POSITIVE: &str = concat!(
            "GEOGCRS[\"WGS 84 west\",",
            "DATUM[\"World Geodetic System 1984\",",
            "ELLIPSOID[\"WGS 84\",6378137,298.257223563]],",
            "PRIMEM[\"Greenwich\",0,ANGLEUNIT[\"degree\",0.017453292519943295]],",
            "CS[ellipsoidal,2],AXIS[\"Longitude\",west,ORDER[1]],",
            "AXIS[\"Latitude\",north,ORDER[2]],",
            "ANGLEUNIT[\"degree\",0.017453292519943295]]"
        );
        let crs = crs_arc_static(WEST_POSITIVE);
        let source = Space::new(Frame::Crs(crs.clone()), GeometryModel::Spherical).unwrap();
        let target = Space::new(Frame::Crs(crs), GeometryModel::Planar).unwrap();
        let planar = crate::io::parse_wkt("POLYGON ((0 0,-1 0,-1 1,0 1,0 0))").unwrap();
        let Shape::Polygon(polygon) = &planar else {
            unreachable!();
        };
        // Raw clockwise becomes physically counterclockwise when west is
        // positive, so the geographic Left side is the bounded region.
        let spherical = Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(polygon.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let plan =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        assert_eq!(plan.transform_vertices(&spherical).unwrap(), planar);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
    fn vertex_conversion_can_bound_a_large_polar_region() {
        use crate::geometry::types::SurfaceRing;

        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:3413")),
            GeometryModel::Planar,
        )
        .unwrap();
        let Shape::Polygon(raw) =
            crate::io::parse_wkt("POLYGON ((-135 -80,-45 -78,45 -75,135 -79,-135 -80))").unwrap()
        else {
            unreachable!();
        };
        // Eastward circulation selects the large northward side. The target
        // projection's omitted south pole lies in the excluded small cap, so
        // the selected side maps to a bounded planar region.
        let spherical = Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let frame = crate::geographic::GeographicFrame::crs84();
        let north = Shape::Point(Point::new_raw_xy(0.0, 90.0));
        let south = Shape::Point(Point::new_raw_xy(0.0, -90.0));
        assert!(
            crate::geometry::spherical_relate(&spherical, &north, frame)
                .unwrap()
                .is_covers()
        );
        assert!(
            crate::geometry::spherical_relate(&spherical, &south, frame)
                .unwrap()
                .is_disjoint()
        );
        let plan =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let Shape::Polygon(mapped) = plan.transform_vertices(&spherical).unwrap() else {
            panic!("vertex conversion retains the polygon kind");
        };
        assert!(!mapped.is_surface());
        assert_eq!(mapped.shell().unwrap().len(), raw.shell().unwrap().len());
        assert!(
            Shape::Polygon(mapped)
                .covers(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
                .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
    fn vertex_conversion_never_reads_projected_rings_as_source_angles() {
        use crate::geometry::types::SurfaceRing;

        let source_crs = "+proj=longlat +a=1000 +b=1000 +type=crs";
        let target_crs = "+proj=eqc +lat_ts=0 +a=1000 +b=1000 +units=m +type=crs";
        let source = Space::new(
            Frame::Crs(crs_arc_static(source_crs)),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static(target_crs)),
            GeometryModel::Planar,
        )
        .unwrap();
        let Shape::Polygon(raw) =
            crate::io::parse_wkt("POLYGON ((-45 10,45 10,0 9,0 11,-45 10))").unwrap()
        else {
            unreachable!();
        };
        let input = Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Right),
            Vec::new(),
        ));
        let crate::geometry::TopologyDomain::Spherical(frame) =
            crate::geometry::topology_domain(&source).unwrap()
        else {
            unreachable!();
        };
        let validity = crate::geometry::spherical_validity(&input, frame).unwrap();
        assert!(
            validity.is_none(),
            "source spherical validity: {validity:?}"
        );
        let plan =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let mapped = plan.transform_vertices(&input).unwrap();
        let Shape::Polygon(polygon) = &mapped else {
            panic!("vertex mapping retains polygon kind");
        };
        let shell = polygon.shell().unwrap();
        // The mapped straight chords form a zero-winding bow-tie. Its metre
        // ordinates exceed the source latitude domain and must not be passed
        // back into source-space region classification.
        assert!(shell.iter().any(|point| point.y > 90.0));
        assert_eq!(
            crate::geometry::ring_winding(shell),
            crate::geometry::RingWinding::Degenerate
        );
        assert!(!polygon.is_surface());
        assert_eq!(shell.len(), raw.shell().unwrap().len());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn vertex_conversion_admits_target_model_after_coordinate_identity() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let planar = Space::new(frame.clone(), GeometryModel::Planar).unwrap();
        let chart = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let spherical = Space::new(frame, GeometryModel::Spherical).unwrap();
        let polygon = crate::io::parse_wkt("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))").unwrap();
        let to_chart =
            SpaceCoordinateTransform::new(&planar, chart.clone(), TransformOptions::default())
                .unwrap();
        let Shape::Polygon(surface) = to_chart.transform_vertices(&polygon).unwrap() else {
            panic!("vertex conversion retains polygon kind");
        };
        assert_eq!(surface.ring_interior(0), Some(SurfaceSide::Left));

        let to_planar =
            SpaceCoordinateTransform::new(&chart, planar.clone(), TransformOptions::default())
                .unwrap();
        let Shape::Polygon(bounded) = to_planar
            .transform_vertices(&Shape::Polygon(surface))
            .unwrap()
        else {
            panic!("vertex conversion retains polygon kind");
        };
        assert!(!bounded.is_surface());
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        to_planar.transform_vertices(&full).unwrap_err();
        assert!(matches!(full, Shape::Polygon(polygon) if polygon.is_full()));

        let to_spherical =
            SpaceCoordinateTransform::new(&planar, spherical, TransformOptions::default()).unwrap();
        let antipodal = crate::io::parse_wkt("LINESTRING (0 0, 180 0)").unwrap();
        let invalid_latitude = crate::io::parse_wkt("LINESTRING (0 100, 1 0)").unwrap();
        let input = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                antipodal,
                invalid_latitude,
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        let crate::error::BatchError::Row { row, error } =
            to_spherical.transform_vertices_rows(&input).unwrap_err()
        else {
            panic!("target admission retains the first failing logical row");
        };
        assert_eq!(row, 0);
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::AntipodalSphericalEdge
            )
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn force_over_keeps_longitude_travel_but_not_invalid_latitudes() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:3857")),
            GeometryModel::Planar,
        )
        .unwrap();
        let plan = SpaceCoordinateTransform::new(&source, target, TransformOptions {
            force_over: true,
            ..TransformOptions::default()
        })
        .unwrap();
        let Shape::Point(point) = plan
            .transform_vertices(&Shape::Point(Point::new_raw_xy(540.0, 0.0)))
            .unwrap()
        else {
            panic!("point conversion retains its kind");
        };
        assert!((point.x - 3.0 * std::f64::consts::PI * 6_378_137.0).abs() < 1.0e-7);
        plan.transform_vertices(&Shape::Point(Point::new_raw_xy(0.0, 100.0)))
            .unwrap_err();
    }
}
