//! Represented-shape conversion with original-source attribute ownership.
//!
//! One coordinate plan and its metric authorities serve independent array rows
//! and original members. Collections retain their containers and shared owners.
//! Leaf construction carries source requests until target publication; coordinate
//! transport runs on each contributing record before ordinate resolution.

use std::collections::VecDeque;
use std::sync::OnceLock;

use crate::collections::{HashMap, try_hash_map, try_hash_set};
use crate::crs::{
    self, GeodesicMetric, MetricModel, ResolvedMetric, SpaceCoordinateRequest,
    SpaceCoordinateTransform, TransformExecution, TransformOptions,
};
use crate::error::{BatchError, BatchResult, Result};
use crate::geometry::generated_budget::{ExpansionBudget, GENERATED_ITEM_LIMIT};
use crate::geometry::ordinates::{
    NodeOrdinates, RequestRowInput, RootCatalog, RootEvaluationContext, RootEvaluationStates,
};
use crate::geometry::space::Space;
use crate::geometry::storage::{
    ArrayRows, GeometryArrayStorage, LogicalRow, ShapeRow, StorageLayout,
};
use crate::geometry::{
    CoordinateAxes, GeodesicMetric as _, GeometryErrorKind, GeometryKind, LineSeq, Point, Polygon,
    Shape, ShapeOwnerKey, SourceArcContext, TopologyDomain,
};
use crate::work::Unmetered;

mod cartesian;
mod curves;
mod positioning;
mod regions;
mod retained;
mod sampling;
mod world;
pub(crate) use retained::RetainedShapeSource;
mod tile;
pub(crate) use tile::{
    CompletePointImage, CoverageBounds, CoverageRun, TileCoverageSource, TileSampling,
    TileShapeImage, TileShapeTransform,
};

/// One complete source-to-target shape map, shared across independent recipients.
pub(crate) struct SpaceShapeTransform {
    coordinates: SpaceCoordinateTransform,
    control: PositionControl,
    source_metric: OnceLock<GeodesicMetric>,
    requested_image: RequestedImage,
    /// Grid eligibility is explicit even when the requested image is Whole.
    field_demand: regions::FieldDemand,
}

/// Target support requested by one conversion, independently of its accuracy.
///
/// Bounds use target-native coordinates before the tile affine. They nominate
/// source restriction work; they establish neither a source preimage nor domain,
/// continuity, or side admission.
pub(crate) enum RequestedImage {
    /// Convert the complete original support.
    Whole,
    /// Convert support contributing to these work rectangles, including halos.
    ///
    /// An empty list requests no support. Periodic callers retain every copy.
    Bounded(Box<[crate::geometry::Bounds]>),
}

/// User-native metrics and tile-grid approximation have different unit owners.
enum PositionControl {
    Natural {
        tolerance: Option<f64>,
        meters: bool,
        precision: OnceLock<ConversionPrecision>,
    },
    /// An explicitly resolved output objective, including a conditioned frame.
    Resolved(ConversionPrecision),
}

impl PositionControl {
    /// Admit the caller's natural-unit objective before provider resolution.
    fn natural(target: &Space, tolerance: Option<f64>, meters: bool) -> Result<Self> {
        if let Some(tolerance) = tolerance
            && (!tolerance.is_finite() || tolerance < 0.0)
        {
            return Err(GeometryErrorKind::NonNegativeFinite("tolerance", tolerance).into());
        }
        if meters && target.crs_str().is_none() {
            return Err(crs::CrsError::invalid(
                "unit='meters' requires a target CRS with a known length unit",
            ));
        }
        Ok(Self::Natural {
            tolerance,
            meters,
            precision: OnceLock::new(),
        })
    }
}

impl SpaceShapeTransform {
    /// Resolve the complete coordinate operation and positional control once.
    ///
    /// `meters` selects the public `unit="meters"` control; otherwise tolerance
    /// uses the target CRS's natural distance units. Metric products are lazy so
    /// points, empty values and exact identities need no approximation setup.
    pub(crate) fn new(
        source: &Space,
        target: Space,
        options: TransformOptions,
        tolerance: Option<f64>,
        meters: bool,
    ) -> Result<Self> {
        let control = PositionControl::natural(&target, tolerance, meters)?;
        let coordinates = SpaceCoordinateTransform::new(source, target, options)?;
        Ok(Self::from_coordinates(coordinates, control))
    }

    /// Prepare a direct shape map in an enclosing preparation's captured state.
    ///
    /// Coverage comparison and rendering plans share this state while retaining
    /// their own complete endpoint Spaces and native selection policies.
    pub(crate) fn new_at(
        source: &Space,
        target: Space,
        options: TransformOptions,
        tolerance: Option<f64>,
        meters: bool,
        state: std::sync::Arc<crs::RuntimeState>,
    ) -> Result<Self> {
        let control = PositionControl::natural(&target, tolerance, meters)?;
        let coordinates = SpaceCoordinateTransform::new_at(source, target, options, state)?;
        Ok(Self::from_coordinates(coordinates, control))
    }

    /// Metric and positional products belong to this shape invocation alone.
    const fn from_coordinates(
        coordinates: SpaceCoordinateTransform,
        control: PositionControl,
    ) -> Self {
        Self {
            coordinates,
            control,
            source_metric: OnceLock::new(),
            requested_image: RequestedImage::Whole,
            field_demand: regions::FieldDemand::NodeAttributes,
        }
    }

    /// Approximate in the actual tile's continuous grid before integer rounding.
    ///
    /// The returned type owns its conditioned coordinate frame. Its positional
    /// objective uses continuous tile units even for a geographic custom frame;
    /// the actual operation/runtime and original-field metrics are unchanged.
    pub(crate) fn for_tile_grid<'grid>(
        &self,
        grid: &'grid crate::geometry::TileGrid,
        requested_image: RequestedImage,
    ) -> TileShapeTransform<'grid> {
        debug_assert!(matches!(
            self.coordinates.target_domain(),
            TopologyDomain::Cartesian
        ));
        let mut owner = Self::from_coordinates(
            self.coordinates.for_invocation(),
            PositionControl::Resolved(ConversionPrecision::Tile(Box::new(grid.clone()))),
        );
        owner.requested_image = requested_image;
        owner.field_demand = regions::FieldDemand::GridEligibility;
        TileShapeTransform::new(owner, grid)
    }

    /// Exact requested output interpretation, including an absent target epoch.
    pub(crate) const fn target(&self) -> &Space {
        self.coordinates.target()
    }

    /// Coordinate-operation diagnostics retained through complete publication.
    pub(crate) fn execution(&self) -> Option<TransformExecution> {
        self.coordinates.execution()
    }

    /// Whether unchanged vertex representation needs no continuum preparation.
    pub(crate) fn exactly_representable_identity(&self) -> bool {
        use TopologyDomain::{Cartesian, Chart, Spherical};
        self.tile_grid().is_none()
            && self.coordinates.is_coordinate_identity()
            && matches!(
                (
                    self.coordinates.source_domain(),
                    self.coordinates.target_domain()
                ),
                (Cartesian, Cartesian) | (Chart(_), Chart(_)) | (Spherical(_), Spherical(_))
            )
    }

    /// Convert one represented value without flattening original collections.
    pub(crate) fn transform(&self, shape: &Shape) -> Result<Shape> {
        self.transform_in_windows(shape, None)
    }

    /// Whether an original-source rectangle can precede this raw Mercator map.
    pub(crate) fn has_mercator_window(&self) -> bool {
        self.coordinates.is_raw_web_mercator_forward()
    }

    /// Whether a target-plane rectangle is already in the original source sheet.
    pub(crate) fn has_literal_source_window(&self) -> bool {
        self.coordinates.is_coordinate_identity()
            && matches!(self.coordinates.source_domain(), TopologyDomain::Cartesian)
            && matches!(self.coordinates.target_domain(), TopologyDomain::Cartesian)
    }

    /// Nominate target rectangles over a conservative original-source box.
    ///
    /// The actual prepared coordinate operation supplies this optional pruning
    /// capability. Preserve every returned rectangle; `None` retains the source
    /// candidate and does not establish a geometry-domain failure.
    pub(crate) fn candidate_forward_bounds(
        &self,
        source: crate::geometry::Bounds,
    ) -> Option<Vec<crate::geometry::Bounds>> {
        self.coordinates.candidate_forward_bounds(source)
    }

    /// Convert only original support in an admitted finite source window.
    ///
    /// The caller supplies a nonpolar rectangle in the actual raw Mercator
    /// executor's source degrees. Window guards receive no original field weight.
    #[cfg(test)]
    pub(crate) fn transform_window(
        &self,
        shape: &Shape,
        bounds: crate::geometry::Bounds,
    ) -> Result<Shape> {
        debug_assert!(self.has_mercator_window());
        self.transform_in_windows(shape, Some(&[bounds]))
    }

    fn transform_in_windows(
        &self,
        shape: &Shape,
        window: Option<&[crate::geometry::Bounds]>,
    ) -> Result<Shape> {
        if self.exactly_representable_identity() && window.is_none() {
            return self
                .coordinates
                .with_request(|coordinates| coordinates.transform_vertices(shape));
        }
        if window.is_none()
            && let Some(image) = self.segment_mercator_image(shape)?
        {
            return Ok(image);
        }
        let source = self.retain_source(shape)?;
        self.transform_retained(shape, &source, window)
    }

    /// Map a single ordinary XY chart segment without building an incidence graph.
    /// Axis-aligned images are exact; curved images require a planar error budget.
    fn segment_mercator_image(&self, shape: &Shape) -> Result<Option<Shape>> {
        let Shape::LineString(line) = shape else {
            return Ok(None);
        };
        if self.tile_grid().is_some()
            || !matches!(self.requested_image, RequestedImage::Whole)
            || shape.axes() != CoordinateAxes::XY
            || !self.coordinates.is_raw_web_mercator_forward()
        {
            return Ok(None);
        }
        let TopologyDomain::Chart(frame) = self.coordinates.source_domain() else {
            return Ok(None);
        };
        let seq = line.as_coords();
        let (&[ax, bx], &[ay, by]) = (seq.xs(), seq.ys()) else {
            return Ok(None);
        };
        let order = |a: f64, b: f64| a.partial_cmp(&b);
        let x_order = order(ax, bx);
        let y_order = order(ay, by);
        let x_constant = x_order == Some(std::cmp::Ordering::Equal);
        let y_constant = y_order == Some(std::cmp::Ordering::Equal);
        if x_constant && y_constant {
            return Ok(None);
        }
        let Some(bounds) = crate::geometry::Bounds::from_coords(seq) else {
            return Ok(None);
        };
        if !frame.bounds_certify_ordinary_support(bounds)
            || !self
                .coordinates
                .source_coordinate_sheet()
                .keeps_longitude_endpoints([ax, bx])?
        {
            return Ok(None);
        }
        self.coordinates.admit_source_axes(ShapeRow::Shape(shape))?;
        self.coordinates.admit_continuum()?;
        let precision = self.precision()?;
        let refined;
        let input = if !x_constant && !y_constant {
            let ConversionPrecision::Metric {
                tolerance,
                metric: ResolvedMetric::Planar { to_metre },
            } = precision
            else {
                return Ok(None);
            };
            let radius = crs::WEB_MERCATOR_RADIUS;
            let phi = ay.abs().max(by.abs()).to_radians();
            let cosine = phi.cos();
            let tolerance = tolerance / to_metre.get();
            // Reserve half the tolerance for station interpolation and floating-point
            // projection. Near a pole the latitude sensitivity grows as R / cos(phi).
            if cosine <= 0.01
                || !tolerance.is_finite()
                || tolerance <= 128.0 * f64::EPSILON * radius / cosine
            {
                return Ok(None);
            }
            // Longitude is affine; latitude's chord error is at most max|y''| h²/8.
            let curvature = radius * phi.tan() / cosine;
            let pieces = ((by - ay).to_radians().abs() * (curvature / (4.0 * tolerance)).sqrt())
                .ceil()
                .max(1.0);
            if pieces > GENERATED_ITEM_LIMIT as f64 {
                return Ok(None);
            }
            let pieces = pieces as usize;
            let stations = pieces.wrapping_add(1); // Bounded by GENERATED_ITEM_LIMIT above.
            let mut xs = Vec::with_capacity(stations);
            let mut ys = Vec::with_capacity(stations);
            xs.push(ax);
            ys.push(ay);
            for i in 1..pieces {
                let station = i as f64 / pieces as f64;
                xs.push((bx - ax).mul_add(station, ax));
                ys.push((by - ay).mul_add(station, ay));
            }
            xs.push(bx);
            ys.push(by);
            refined = Shape::LineString(LineSeq::try_new(
                crate::geometry::CoordSeq::try_from_vecs(xs, ys, None, None)?,
            )?);
            &refined
        } else {
            shape
        };
        let image = self.coordinates.transform_vertices(input)?;
        if let Shape::LineString(mapped) = &image
            && mapped
                .as_coords()
                .xs()
                .array_windows()
                .all(|&[a, b]| order(a, b) == x_order)
            && mapped
                .as_coords()
                .ys()
                .array_windows()
                .all(|&[a, b]| order(a, b) == y_order)
        {
            return Ok(Some(image));
        }
        Ok(None)
    }

    /// Prepare one shared mandatory image before optional work or member fields.
    fn transform_sources(
        &self,
        shape: &Shape,
        window: Option<&[crate::geometry::Bounds]>,
        members: &[SourceMember<'_>],
        source: &regions::CanonicalRegion,
        budget: ExpansionBudget,
    ) -> Result<Shape> {
        let result = self.transform_sources_with_witnesses(
            shape,
            window,
            members,
            source,
            budget,
            None::<fn() -> fn(Point) -> std::ops::ControlFlow<std::convert::Infallible>>,
        )?;
        match result {
            std::ops::ControlFlow::Continue(shape) => Ok(shape),
            std::ops::ControlFlow::Break(never) => match never {},
        }
    }

    /// Keep an optional error proof inside the same source and stable request.
    ///
    /// Each policy restart creates fresh consumer state. A break proves only the
    /// consumer's error; it never creates an admitted image or source readiness.
    fn transform_sources_with_witnesses<T, Visit: FnMut(Point) -> std::ops::ControlFlow<T>>(
        &self,
        shape: &Shape,
        window: Option<&[crate::geometry::Bounds]>,
        members: &[SourceMember<'_>],
        source: &regions::CanonicalRegion,
        budget: ExpansionBudget,
        mut witnesses: Option<impl FnMut() -> Visit>,
    ) -> Result<std::ops::ControlFlow<T, Shape>> {
        let mut budget = budget;
        let whole = (window.is_none()
            && self.tile_grid().is_none()
            && matches!(self.requested_image, RequestedImage::Whole))
        .then_some(shape);
        // Keep the retained source, grid precision, admission and preflight
        // spend. An identity restriction needs neither a new window drawing
        // nor another bounded search during target admission.
        let (window, requested_image) =
            if window.is_some_and(|bounds| self.contains_literal_tile_lines(shape, bounds)) {
                (None, &RequestedImage::Whole)
            } else {
                (window, &self.requested_image)
            };
        self.coordinates
            .with_shape_request(whole, |coordinates, cut| {
                let precision = self.precision()?;
                let metric_access = || self.source_metric();
                let domain = self.coordinates.source_domain();
                let context = SourceArcContext::new(
                    domain,
                    (!matches!(domain, TopologyDomain::Cartesian)).then_some(&metric_access as &_),
                );
                let axes = members
                    .iter()
                    .fold(CoordinateAxes::XY, |axes, member| axes.union(member.axes()));
                // Discard target staging on policy changes, while retaining
                // source construction and all work already spent on this row.
                let plan = if let Some(bounds) = window {
                    regions::prepare_windows(
                        source.clone(),
                        bounds,
                        axes,
                        coordinates,
                        &context,
                        precision,
                        requested_image,
                        self.field_demand,
                        &mut budget,
                    )?
                } else if let Some(make_visit) = &mut witnesses
                    // A cut image is still in the working chart, not the
                    // final opened (and possibly translated) coordinates.
                    && cut.is_none()
                {
                    let mut visit = make_visit();
                    match regions::prepare_region_with_witnesses(
                        axes,
                        source.clone(),
                        coordinates,
                        &context,
                        precision,
                        requested_image,
                        self.field_demand,
                        &mut budget,
                        &mut visit,
                    )? {
                        std::ops::ControlFlow::Break(proof) => {
                            return Ok(std::ops::ControlFlow::Break(proof));
                        },
                        std::ops::ControlFlow::Continue(plan) => plan,
                    }
                } else {
                    regions::prepare_region(
                        axes,
                        source.clone(),
                        coordinates,
                        &context,
                        precision,
                        requested_image,
                        self.field_demand,
                        &mut budget,
                    )?
                };
                let images = regions::finish_native_members(
                    plan,
                    source,
                    members,
                    &context,
                    precision,
                    &mut budget,
                )?;
                let image = ConversionSession {
                    collections: try_hash_map()?,
                    images: images.into(),
                }
                .convert(shape)?;
                let image = if let Some(cut) = &cut {
                    let opened = self.open_chart(cut, &image, precision, &mut budget)?;
                    let center = coordinates
                        .cut_center()
                        .expect("a chart opening has a centre");
                    if center == 0.0 {
                        opened
                    } else {
                        opened.translate(center, 0.0)?
                    }
                } else {
                    image
                };
                Ok(std::ops::ControlFlow::Continue(image))
            })
    }

    /// Open an already positioned chart using the ordinary same-CRS seam and
    /// pole construction, including all members and their shared work account.
    fn open_chart(
        &self,
        cut: &SpaceCoordinateTransform,
        image: &Shape,
        precision: &ConversionPrecision,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        let domain = cut.source_domain();
        let members = source_members(image)?;
        let shapes = members.iter().map(SourceMember::shape).collect::<Vec<_>>();
        let axes = members
            .iter()
            .fold(CoordinateAxes::XY, |axes, member| axes.union(member.axes()));
        let source = regions::CanonicalRegion::build_rows(domain, &shapes, budget)?;
        let metric = OnceLock::new();
        let resolve = || {
            metric.get_or_try_init(|| {
                let runtime = cut
                    .runtime_state()
                    .expect("a referenced chart retains its runtime");
                GeodesicMetric::from_model(&crs::metric_model_at(cut.source_crs(), runtime)?)
            })
        };
        let context = SourceArcContext::new(domain, Some(&resolve));
        cut.with_request(|coordinates| {
            let plan = regions::prepare_region(
                axes,
                source.clone(),
                coordinates,
                &context,
                precision,
                &RequestedImage::Whole,
                self.field_demand,
                budget,
            )?;
            let images = regions::finish_native_members(
                plan, &source, &members, &context, precision, budget,
            )?;
            ConversionSession {
                collections: try_hash_map()?,
                images: images.into(),
            }
            .convert(image)
        })
    }

    /// Keep point-only values on the existing held-request vertex batch path.
    fn transform_point_members(
        &self,
        shape: &Shape,
        members: &[SourceMember<'_>],
        windows: Option<&[crate::geometry::Bounds]>,
    ) -> Result<Shape> {
        self.coordinates.with_request(|coordinates| {
            coordinates.with_stable_selection(|| {
                let Some(windows) = windows else {
                    return self.transform_vertices_at_output(coordinates, shape);
                };
                let sheet = crs::SourceCoordinateSheet::for_sites(coordinates.source_domain());
                let mut images = VecDeque::with_capacity(members.len());
                for member in members {
                    let selected = match member {
                        SourceMember::Point(point) => select_window_point(windows, sheet, *point)?
                            .map_or_else(
                                || Shape::Empty(GeometryKind::Point, point.axes()),
                                Shape::Point,
                            ),
                        SourceMember::Points(points) => {
                            let mut selected = Vec::with_capacity(points.member_count());
                            for member in points.members() {
                                match member {
                                    crate::geometry::MultiMember::Empty => {
                                        selected.push(crate::geometry::MultiMember::Empty);
                                    },
                                    crate::geometry::MultiMember::Value(index) => {
                                        if let Some(point) = select_window_point(
                                            windows,
                                            sheet,
                                            points.point_at(index),
                                        )? {
                                            selected
                                                .push(crate::geometry::MultiMember::Value(point));
                                        }
                                    },
                                }
                            }
                            if selected.is_empty() {
                                Shape::Empty(GeometryKind::MultiPoint, points.axes())
                            } else {
                                Shape::MultiPoint(crate::geometry::MultiPoint::try_new(
                                    points.axes(),
                                    selected,
                                )?)
                            }
                        },
                        SourceMember::Line(_) | SourceMember::Polygon(_) => {
                            unreachable!("continuum recipients use the shared source construction")
                        },
                    };
                    images.push_back(self.transform_vertices_at_output(coordinates, &selected)?);
                }
                ConversionSession {
                    collections: try_hash_map()?,
                    images,
                }
                .convert(shape)
            })
        })
    }

    /// Apply the scalar rule in logical order and preserve the first failure.
    pub(crate) fn transform_rows(&self, source: &ArrayRows) -> BatchResult<ArrayRows> {
        use crate::geometry::storage::packed_columns::PackedColumns;

        if self.tile_grid().is_none()
            && (self.exactly_representable_identity()
                || matches!(source.packed_columns(), Some(PackedColumns::Points(_))))
        {
            return self.coordinates.with_request_rows(|coordinates| {
                let sheet = if self.exactly_representable_identity() {
                    coordinates.source_coordinate_sheet()
                } else {
                    crs::SourceCoordinateSheet::for_sites(coordinates.source_domain())
                };
                coordinates
                    .with_stable_selection(|| coordinates.transform_vertices_rows(source, sheet))
            });
        }
        // This fixed executor cannot change coordinate selection or accumulate
        // PROJ diagnostics between rows. Each scalar image has its own work
        // budget; a completed image can serve identical original records.
        let reuse = self.tile_grid().is_none()
            && matches!(self.requested_image, RequestedImage::Whole)
            && matches!(self.field_demand, regions::FieldDemand::NodeAttributes)
            && self.coordinates.is_raw_web_mercator_forward();
        // One recent success per continuum kind covers interleaved repeats
        // without growing with cardinality or retaining any additional payload.
        let mut line = None;
        let mut polygon = None;
        let mut output = Vec::with_capacity(source.len());
        for row in source.logical_rows() {
            let LogicalRow::Present { logical, row } = row else {
                output.push(ArrayRows::missing_placeholder());
                continue;
            };
            let transform = || row.try_with_shape(|shape| self.transform(shape));
            let result = match row {
                ShapeRow::Shape(Shape::LineString(shape)) if reuse => recent_image(
                    &mut line,
                    shape.as_coords().shared_point_run_key(),
                    &output,
                    |a, b| a == b,
                    transform,
                ),
                ShapeRow::Shape(Shape::Polygon(shape)) if reuse => recent_image(
                    &mut polygon,
                    Some(shape),
                    &output,
                    Polygon::shares_boundary_records,
                    transform,
                ),
                ShapeRow::Handle(_)
                | ShapeRow::Shape(_)
                | ShapeRow::Point(_)
                | ShapeRow::Packed(_) => transform(),
            };
            output.push(result.map_err(|error| BatchError::Row {
                row: logical,
                error,
            })?);
        }
        ArrayRows::admit(
            std::sync::Arc::new(GeometryArrayStorage::Mixed(output)),
            source.missing().cloned(),
            StorageLayout::LogicalRows,
        )
        .map_err(BatchError::Batch)
    }

    fn precision(&self) -> Result<&ConversionPrecision> {
        let (requested_tolerance, meters, precision) = match &self.control {
            PositionControl::Resolved(precision) => {
                return Ok(precision);
            },
            PositionControl::Natural {
                tolerance,
                meters,
                precision,
            } => (*tolerance, *meters, precision),
        };
        precision.get_or_try_init(|| {
            let referenced = self.target().crs_str().map(|crs| {
                let runtime = self
                    .coordinates
                    .runtime_state()
                    .expect("a referenced target retains its runtime");
                (crs, runtime)
            });
            let model = match (referenced, meters) {
                (Some((crs, runtime)), true) => crs::metric_model_meters_at(crs, runtime)?,
                (Some((crs, runtime)), false) => crs::metric_model_at(Some(crs), runtime)?,
                // An unreferenced planar identity has no runtime; explicit
                // approximation uses its raw-coordinate units.
                (None, _) => MetricModel::COORDINATE,
            };
            let tolerance = match requested_tolerance {
                Some(tolerance) => tolerance,
                None if matches!(&model, MetricModel::Geodesic { .. }) || meters => 0.1,
                None => {
                    let (crs, runtime) = referenced.ok_or_else(|| {
                        crs::CrsError::invalid(
                            "an automatic conversion tolerance requires a target length unit; supply tolerance=",
                        )
                    })?;
                    let meters = crs::metric_model_meters_at(crs, runtime)?;
                    0.1 / meters.coordinate_scale()
                },
            };
            Ok(ConversionPrecision::Metric {
                tolerance,
                metric: ResolvedMetric::from_model(&model)?,
            })
        })
    }

    /// An actual conditioned output frame, absent from ordinary world geometry.
    fn tile_grid(&self) -> Option<&crate::geometry::TileGrid> {
        match &self.control {
            PositionControl::Resolved(ConversionPrecision::Tile(grid)) => Some(grid),
            PositionControl::Natural { .. }
            | PositionControl::Resolved(ConversionPrecision::Metric { .. }) => None,
        }
    }

    /// Map admitted point recipients in the actual output frame on this request.
    ///
    /// Retained source admission owns original axes/domain validity. Tile output
    /// executes every original record and Z before changing its coordinate frame;
    /// world output keeps the ordinary vertex owner's validation/publication path.
    fn transform_vertices_at_output(
        &self,
        coordinates: &SpaceCoordinateRequest<'_>,
        shape: &Shape,
    ) -> Result<Shape> {
        match self.tile_grid() {
            Some(grid) => {
                let prepared =
                    sampling::PreparedCoordinateSampling::new(coordinates, shape.bounds())?;
                let sampling = prepared.tile(grid);
                shape.map_points(&|point| sampling.publication_record(point))
            },
            None => coordinates.transform_vertices_on_sheet(
                shape,
                crs::SourceCoordinateSheet::for_sites(coordinates.source_domain()),
            ),
        }
    }

    fn source_metric(&self) -> Result<&GeodesicMetric> {
        self.source_metric.get_or_try_init(|| {
            let state = self
                .coordinates
                .runtime_state()
                .expect("geographic source fields have an admitted runtime");
            // CRS-only selection keeps original fields on their ellipsoid,
            // independently of either Space's optional measuring sphere.
            let model = crs::metric_model_at(self.coordinates.source_crs(), state)?;
            GeodesicMetric::from_model(&model)
        })
    }
}

/// Clone a matching image from the caller's output prefix, or run the scalar
/// rule. Only a successful miss nominates the next output slot for reuse.
fn recent_image<K: Copy, Same, Transform>(
    slot: &mut Option<(K, usize)>,
    key: Option<K>,
    output: &[Shape],
    same: Same,
    transform: Transform,
) -> Result<Shape>
where
    Same: FnOnce(K, K) -> bool,
    Transform: FnOnce() -> Result<Shape>,
{
    let Some(key) = key else {
        return transform();
    };
    if let Some((previous, index)) = *slot
        && same(previous, key)
    {
        return Ok(output
            .get(index)
            .expect("cached image is in the output prefix")
            .clone());
    }
    let image = transform()?;
    *slot = Some((key, output.len()));
    Ok(image)
}

/// Target positional objective, independent of original-source attribute metrics.
enum ConversionPrecision {
    Metric {
        tolerance: f64,
        metric: ResolvedMetric,
    },
    /// Geometry is evaluated in `(tile X, -tile Y)` continuous publication units.
    Tile(Box<crate::geometry::TileGrid>),
}

impl ConversionPrecision {
    const fn tolerance(&self) -> f64 {
        match self {
            Self::Metric { tolerance, .. } => *tolerance,
            Self::Tile(_) => 0.1,
        }
    }

    fn distance(&self, start: Point, end: Point) -> f64 {
        match self {
            Self::Metric {
                metric: ResolvedMetric::Planar { to_metre },
                ..
            } => (end.x - start.x).hypot(end.y - start.y) * to_metre.get(),
            Self::Metric {
                metric: ResolvedMetric::Geodesic(metric),
                ..
            } => metric.segment_length(start, end),
            Self::Tile(_) => (end.x - start.x).hypot(end.y - start.y),
        }
    }
}

/// Restore original containers after the shared image and all fields complete.
struct ConversionSession {
    collections: HashMap<ShapeOwnerKey, Shape>,
    /// Primitive recipients in the source manifest's first-visit order.
    images: VecDeque<Shape>,
}

impl ConversionSession {
    fn convert(&mut self, shape: &Shape) -> Result<Shape> {
        match shape {
            Shape::Empty(..) => Ok(shape.clone()),
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::LineString(_) | Shape::Polygon(_) => {
                Ok(self
                    .images
                    .pop_front()
                    .expect("each primitive source has one shared-image recipient"))
            },
            Shape::GeometryCollection(collection) => {
                let key = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(mapped) = key.as_ref().and_then(|key| self.collections.get(key)) {
                    return Ok(mapped.clone());
                }
                let mapped = Shape::GeometryCollection(
                    collection.try_map_members(|member| self.convert(member))?,
                );
                if let Some(key) = key {
                    self.collections.insert(key, mapped.clone());
                }
                Ok(mapped)
            },
            Shape::MultiLineString(lines) => {
                let mut parts = Vec::with_capacity(lines.len());
                for line in lines.iter() {
                    append_parts(self.convert(&Shape::LineString(line.clone()))?, &mut parts);
                }
                assemble(parts, GeometryKind::MultiLineString, shape.axes())
            },
            Shape::MultiPolygon(polygons) => {
                let mut parts = Vec::with_capacity(polygons.len());
                for polygon in polygons.iter() {
                    append_parts(self.convert(&Shape::Polygon(polygon.clone()))?, &mut parts);
                }
                assemble(parts, GeometryKind::MultiPolygon, shape.axes())
            },
            crate::geometry::Shape::Extended(extended) => Err(
                crate::geometry::GeometryErrorKind::curve_or_surface("to_space", extended.kind()),
            ),
        }
    }
}

fn window_contains(bounds: crate::geometry::Bounds, point: Point) -> bool {
    point.x >= bounds.minx()
        && point.x <= bounds.maxx()
        && point.y >= bounds.miny()
        && point.y <= bounds.maxy()
}

/// One physical geographic point selects an available original window bank once.
fn select_window_point(
    windows: &[crate::geometry::Bounds],
    sheet: crate::crs::SourceCoordinateSheet,
    point: Point,
) -> Result<Option<Point>> {
    let literal = matches!(sheet, crate::crs::SourceCoordinateSheet::Literal);
    let first = if literal {
        windows.partition_point(|bounds| bounds.maxx() < point.x)
    } else {
        0
    };
    let (_, candidates) = windows.split_at(first);
    for bounds in candidates {
        if literal && bounds.minx() > point.x {
            break;
        }
        let point = sheet.point_near(point, bounds.minx().midpoint(bounds.maxx()))?;
        if window_contains(*bounds, point) {
            return Ok(Some(point));
        }
    }
    Ok(None)
}

/// Original leaf ownership retained without allocating temporary Shape wrappers.
enum SourceMember<'a> {
    Point(Point),
    Points(&'a crate::geometry::MultiPoint),
    Line(&'a LineSeq),
    Polygon(&'a Polygon),
}

impl SourceMember<'_> {
    fn shape(&self) -> Shape {
        match self {
            Self::Point(point) => Shape::Point(*point),
            Self::Points(points) => Shape::MultiPoint((*points).clone()),
            Self::Line(line) => Shape::LineString((*line).clone()),
            Self::Polygon(polygon) => Shape::Polygon((*polygon).clone()),
        }
    }

    fn axes(&self) -> CoordinateAxes {
        match self {
            Self::Point(point) => point.axes(),
            Self::Points(points) => points.axes(),
            Self::Line(line) => line.as_coords().axes(),
            Self::Polygon(polygon) => polygon.axes(),
        }
    }

    /// Whether this recipient requires a represented curve or selected region.
    const fn is_continuum(&self) -> bool {
        matches!(self, Self::Line(_) | Self::Polygon(_))
    }

    const fn kind(&self) -> GeometryKind {
        match self {
            Self::Point(_) => GeometryKind::Point,
            Self::Points(_) => GeometryKind::MultiPoint,
            Self::Line(_) => GeometryKind::LineString,
            Self::Polygon(_) => GeometryKind::Polygon,
        }
    }
}

/// Original primitive recipients in publication order, without expanding shared owners.
fn source_members(shape: &Shape) -> Result<Vec<SourceMember<'_>>> {
    let mut output = Vec::new();
    let mut pending = vec![shape];
    let mut shared = try_hash_set()?;
    while let Some(shape) = pending.pop() {
        match shape {
            Shape::Point(point) => output.push(SourceMember::Point(*point)),
            Shape::MultiPoint(points) => output.push(SourceMember::Points(points)),
            Shape::LineString(line) => output.push(SourceMember::Line(line)),
            Shape::Polygon(polygon) => output.push(SourceMember::Polygon(polygon)),
            Shape::MultiLineString(lines) => output.extend(lines.iter().map(SourceMember::Line)),
            Shape::MultiPolygon(polygons) => {
                output.extend(polygons.iter().map(SourceMember::Polygon));
            },
            Shape::GeometryCollection(collection) => {
                if collection.members_are_shared()
                    && !shared.insert(ShapeOwnerKey::new(collection.as_slice()))
                {
                    continue;
                }
                pending.extend(collection.iter().rev());
            },
            Shape::Empty(..) => {},
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "to_space",
                    extended.kind(),
                ));
            },
        }
    }
    Ok(output)
}

/// Flatten only synthetic leaf images while composing a multipart source.
///
/// Original GeometryCollection containers take the separate memoized branch
/// above and never pass through this operation.
fn append_parts(shape: Shape, parts: &mut Vec<Shape>) {
    match shape {
        Shape::Empty(..) => {},
        Shape::Point(_) | Shape::LineString(_) | Shape::Polygon(_) | Shape::Extended(_) => {
            parts.push(shape);
        },
        Shape::MultiPoint(points) => parts.extend(points.iter().map(Shape::Point)),
        Shape::MultiLineString(lines) => {
            parts.extend(lines.iter().cloned().map(Shape::LineString));
        },
        Shape::MultiPolygon(polygons) => {
            parts.extend(polygons.iter().cloned().map(Shape::Polygon));
        },
        Shape::GeometryCollection(collection) => {
            for member in &collection {
                append_parts(member.clone(), parts);
            }
        },
    }
}

/// Assemble mapped dimensions without inventing missing ordinate axes or
/// averaging records from independent original members.
fn assemble(
    mut parts: Vec<Shape>,
    empty_kind: GeometryKind,
    empty_axes: CoordinateAxes,
) -> Result<Shape> {
    if parts.is_empty() {
        return Ok(Shape::Empty(empty_kind, empty_axes));
    }
    if parts.len() == 1 {
        return Ok(parts.remove(0));
    }
    let axes = parts.first().expect("nonempty mapped parts").axes();
    if parts.iter().all(|part| part.axes() == axes) {
        if parts.iter().all(|part| matches!(part, Shape::Point(_))) {
            return Shape::narrow_points(
                axes,
                parts
                    .into_iter()
                    .map(|part| {
                        let Shape::Point(point) = part else {
                            unreachable!("point-only mapped image");
                        };
                        point
                    })
                    .collect(),
            );
        }
        if parts
            .iter()
            .all(|part| matches!(part, Shape::LineString(_)))
        {
            return Ok(Shape::narrow_lines(
                axes,
                parts
                    .into_iter()
                    .map(|part| {
                        let Shape::LineString(line) = part else {
                            unreachable!("curve-only mapped image");
                        };
                        line
                    })
                    .collect(),
            ));
        }
        if parts.iter().all(|part| matches!(part, Shape::Polygon(_))) {
            return Ok(Shape::narrow_polygons(
                axes,
                parts
                    .into_iter()
                    .map(|part| {
                        let Shape::Polygon(polygon) = part else {
                            unreachable!("areal-only mapped image");
                        };
                        polygon
                    })
                    .collect(),
            ));
        }
    }
    Shape::geometry_collection(parts)
}

/// Resolve final recipients after transporting each original source field.
///
/// Endpoints keep literal source positions. Generated samples use the original
/// root and parameter; no mapped chord or previously averaged Z becomes input
/// to a vertical coordinate operation.
fn resolve_records<C: RootCatalog>(
    sources: &C,
    requests: &[RequestRowInput],
    inputs: &[Vec<regions::output::FieldSample>],
    coordinates: &SpaceCoordinateRequest<'_>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
) -> Result<Vec<NodeOrdinates>> {
    debug_assert_eq!(requests.len(), inputs.len());
    let by_root = inputs
        .iter()
        .map(|row| {
            let mut samples = row.iter().collect::<Vec<_>>();
            samples.sort_unstable_by_key(|sample| sample.request.root());
            samples
        })
        .collect::<Vec<_>>();
    let mut states = RootEvaluationStates::default();
    RootEvaluationContext::new(sources, context.metric_access(), &mut states).resolve_rows_with_z(
        requests,
        &mut Unmetered,
        |row, root, _, parameter, provenance, z| {
            let mut transformed = None;
            #[expect(clippy::indexing_slicing, reason = "the resolver issues row IDs from the same request roster that sizes the bound sample rows")]
            let samples = &by_root[row];
            let first = samples.partition_point(|sample| sample.request.root() < root);
            let (_, candidates) = samples.split_at(first);
            for input in candidates.iter()
                .take_while(|sample| sample.request.root() == root)
            {
                if input.request.parameter() == parameter
                    && input.request.provenance() == provenance
                {
                    transformed = Some(coordinates.map_sample_z(input.location, z)?);
                }
            }
            transformed.ok_or_else(|| {
                GeometryErrorKind::message(
                    "an eligible original field has no source-issued execution input",
                )
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::overlay::ExactSourceInventory;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::topology::{RetainedSphericalSource, SelectedChartComplex};
    use crate::geometry::{CoordSeq, MOrdinate, ZOrdinate, topology};

    mod members;
    mod mercator;
    mod repeated_rows;
    mod window;

    #[test]
    fn unreferenced_identity_resolves_explicit_coordinate_precision_without_a_runtime() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            Some(0.125),
            false,
        )
        .unwrap();
        assert!(transform.coordinates.runtime_state().is_none());
        assert_eq!(transform.precision().unwrap().tolerance(), 0.125);
        let shape = crate::io::parse_wkt("LINESTRING ZM(0 0 11 101,3 1 23 205)").unwrap();
        assert_eq!(transform.transform(&shape).unwrap(), shape);

        let automatic = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        assert_eq!(
            automatic.transform(&shape).unwrap(),
            shape,
            "an exact identity needs no approximation metric or CRS runtime"
        );
        assert!(
            matches!(
                automatic.precision().err().unwrap().kind(),
                crate::error::ErrorKind::Crs(_)
            ),
            "automatic length-unit resolution remains an ordinary admission error"
        );
    }

    fn spherical_to_chart(input: &Shape, tolerance: f64) -> Shape {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let target = Space::new(frame, GeometryModel::Chart).unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(tolerance),
            false,
        )
        .unwrap();
        transform.transform(input).unwrap()
    }

    fn spherical_line_to_chart(points: &[Point], tolerance: f64) -> Shape {
        let input = Shape::LineString(
            LineSeq::try_new(CoordSeq::try_from_points(points).unwrap()).unwrap(),
        );
        spherical_to_chart(&input, tolerance)
    }

    #[rstest::rstest]
    #[case::north_large("EPSG:3413", 1.0, false)]
    #[case::south_large("EPSG:3031", -1.0, false)]
    #[case::north_annulus("EPSG:3413", 1.0, true)]
    #[case::south_annulus("EPSG:3031", -1.0, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
    fn polar_whole_map_transports_large_selection_and_source_established_shell(
        #[case] target_crs: &'static str,
        #[case] sign: f64,
        #[case] hole: bool,
    ) {
        use crate::geographic::GeographicFrame;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{Polygon, Ring};

        let ring = |latitude, direction| {
            Ring::closed(
                [0.0, 90.0, 180.0, -90.0, 0.0]
                    .map(|longitude| Point::new_raw_xy(direction * longitude, latitude))
                    .to_vec(),
            )
            .unwrap()
        };
        let outer = SurfaceRing::new(ring(-sign * 70.0, sign), SurfaceSide::Left);
        let polygon = if hole {
            // This stored first boundary becomes the *hole* in the plane.
            // The excluded-pole face, not storage order, identifies the shell.
            Polygon::surface(
                SurfaceRing::new(ring(sign * 70.0, -sign), SurfaceSide::Left),
                vec![outer],
            )
        } else {
            Polygon::surface(outer, Vec::new())
        };
        let input = Shape::Polygon(polygon);
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(50_000.0),
            false,
        )
        .unwrap();
        assert!(
            transform
                .coordinates
                .with_request(|held| { Ok(held.polar_forward_domain()?.is_some()) })
                .unwrap(),
            "the actual held polar constructor lends its source exclusion"
        );
        let output = transform.transform(&input).unwrap();
        let frame = GeographicFrame::crs84();
        for point in [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(sign * 45.0, -sign * 74.0),
        ] {
            assert!(
                crate::geometry::spherical_relate(&input, &Shape::Point(point), frame)
                    .unwrap()
                    .is_covers()
            );
            let mapped = transform.coordinates.map_sample_xy(point).unwrap();
            assert!(
                output.covers(&Shape::Point(mapped)).unwrap(),
                "whole curves include source interior beyond the projected vertex chord"
            );
        }
        let center = Point::new_raw_xy(0.0, sign * 90.0);
        assert_eq!(
            crate::geometry::spherical_relate(&input, &Shape::Point(center), frame)
                .unwrap()
                .is_covers(),
            !hole,
        );
        assert_eq!(
            output
                .covers(&Shape::Point(
                    transform.coordinates.map_sample_xy(center).unwrap(),
                ))
                .unwrap(),
            !hole
        );
        let outside = Point::new_raw_xy(0.0, -sign * 85.0);
        assert!(
            !crate::geometry::spherical_relate(&input, &Shape::Point(outside), frame)
                .unwrap()
                .is_covers()
        );
        assert!(
            !output
                .covers(&Shape::Point(
                    transform.coordinates.map_sample_xy(outside).unwrap(),
                ))
                .unwrap()
        );
        let Shape::Polygon(polygon) = output else {
            panic!("one connected polar source component remains one planar polygon");
        };
        assert_eq!(polygon.holes().len(), usize::from(hole));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
    fn polar_whole_map_rejects_selected_interior_at_its_excluded_pole() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(50_000.0),
            false,
        )
        .unwrap();
        let error = transform
            .transform(&Shape::Polygon(crate::geometry::Polygon::full()))
            .unwrap_err();
        let crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform { message, .. }) =
            error.kind()
        else {
            panic!("the actual native request retains its transform failure context: {error:?}");
        };
        assert!(
            message.contains("source support contains the polar projection's excluded pole"),
            "selected support is rejected by the actual source-pole law, not a coordinate sample"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn polar_whole_map_carries_the_large_chart_interior_and_parallel_boundary() {
        use crate::geographic::GeographicFrame;
        use crate::geometry::Ring;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};

        let ring = Ring::closed(
            [0.0, 90.0, 180.0, -90.0, 0.0]
                .map(|longitude| Point::new_raw_xy(longitude, -70.0))
                .to_vec(),
        )
        .unwrap();
        let input = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let frame = GeographicFrame::crs84();
        let native = SelectedChartComplex::build(&input, frame).unwrap();
        let query = native.area_query().unwrap();
        let inside = Point::new_raw_xy(45.0, -69.0);
        let outside = Point::new_raw_xy(45.0, -74.0);
        assert!(query.covers(inside).unwrap());
        assert!(!query.covers(outside).unwrap());
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3413"))),
            TransformOptions::default(),
            Some(50_000.0),
            false,
        )
        .unwrap();
        assert!(
            transform
                .coordinates
                .with_request(|held| { Ok(held.polar_forward_domain()?.is_some()) })
                .unwrap(),
            "the actual held polar constructor lends its source exclusion"
        );
        let output = transform.transform(&input).unwrap();
        for (source, covered) in [(inside, true), (outside, false)] {
            let mapped = transform.coordinates.map_sample_xy(source).unwrap();
            assert_eq!(output.covers(&Shape::Point(mapped)).unwrap(), covered);
        }
        assert!(
            output
                .covers(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
                .unwrap()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn fixed_azimuthal_chart_map_uses_the_actual_antipode_domain() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4258")),
            GeometryModel::Chart,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3035"))),
            TransformOptions::default(),
            Some(500.0),
            false,
        )
        .unwrap();
        let excluded = transform
            .coordinates
            .planar_map_excluded_point()
            .unwrap()
            .expect("the selected fixed LAEA kernel supplies its domain");
        assert_eq!(excluded, Point::new_raw_xy(-170.0, -52.0));
        assert!(matches!(
            transform
                .coordinates
                .map_sample_xy(excluded)
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
        ));
        let input = crate::io::parse_wkt("POLYGON ((5 48,15 48,15 56,5 56,5 48))").unwrap();
        let output = transform.transform(&input).unwrap();
        let center = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(10.0, 52.0))
            .unwrap();
        assert!(output.covers(&Shape::Point(center)).unwrap());
        assert!(matches!(
            transform
                .transform(&Shape::Polygon(Polygon::full()))
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
        ));
        let crossing = crate::io::parse_wkt("LINESTRING (-170 -60, -170 -40)").unwrap();
        for endpoint in [
            Point::new_raw_xy(-170.0, -60.0),
            Point::new_raw_xy(-170.0, -40.0),
        ] {
            transform.coordinates.map_sample_xy(endpoint).unwrap();
        }
        assert!(matches!(
            transform.transform(&crossing).unwrap_err().kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn fixed_azimuthal_spherical_map_retains_its_source_face_reference() {
        use crate::geometry::space::DirectedRegionAdmission;

        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4258")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3035"))),
            TransformOptions::default(),
            Some(500.0),
            false,
        )
        .unwrap();
        let excluded = transform
            .coordinates
            .planar_map_excluded_point()
            .unwrap()
            .unwrap();
        assert_eq!(excluded, Point::new_raw_xy(-170.0, -52.0));
        let input = crate::io::parse_wkt("POLYGON ((5 48,15 48,15 56,5 56,5 48))").unwrap();
        let input = DirectedRegionAdmission::default()
            .admit(&input)
            .expect("the counterclockwise geographic rectangle selects its left side");
        let output = transform.transform(&input).unwrap();
        let center = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(10.0, 52.0))
            .unwrap();
        assert!(output.covers(&Shape::Point(center)).unwrap());
        let touching = crate::io::parse_wkt("LINESTRING (-170 -60,-170 -52)").unwrap();
        for input in [Shape::Polygon(Polygon::full()), touching] {
            assert!(matches!(
                transform.transform(&input).unwrap_err().kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
            ));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn polar_inverse_chart_image_keeps_the_large_selected_cap() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Chart,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(5_000.0),
            false,
        )
        .unwrap();
        assert!(transform.coordinates.polar_inverse_reference().is_some());
        let input = crate::io::parse_wkt(
            "POLYGON ((-20000000 -20000000,20000000 -20000000,20000000 20000000,-20000000 20000000,-20000000 -20000000))",
        ).unwrap();
        let output = transform.transform(&input).unwrap();
        let native = topology::NativeChartSource::build(
            &output,
            crate::geographic::GeographicFrame::crs84(),
        )
        .unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(0.0, 0.0)).unwrap());
        assert!(!query.covers(Point::new_raw_xy(0.0, -90.0)).unwrap());
        for (point, inside) in [
            (Point::new_raw_xy(0.0, 10_000_000.0), true),
            (Point::new_raw_xy(30_000_000.0, 0.0), false),
        ] {
            assert_eq!(input.covers(&Shape::Point(point)).unwrap(), inside);
            let mapped = transform.coordinates.map_sample_xy(point).unwrap();
            assert_eq!(query.covers(mapped).unwrap(), inside);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn polar_inverse_spherical_image_keeps_the_large_selected_cap() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(5_000.0),
            false,
        )
        .unwrap();
        assert!(transform.coordinates.polar_inverse_reference().is_some());
        let input = crate::io::parse_wkt(
            "POLYGON ((-20000000 -20000000,20000000 -20000000,20000000 20000000,-20000000 20000000,-20000000 -20000000))",
        ).unwrap();
        let output = transform.transform(&input).unwrap();
        let mut witnesses = vec![
            (Point::new_raw_xy(0.0, 90.0), true),
            (Point::new_raw_xy(0.0, 0.0), true),
            (Point::new_raw_xy(0.0, -90.0), false),
        ];
        for (point, inside) in [
            (Point::new_raw_xy(0.0, 10_000_000.0), true),
            (Point::new_raw_xy(30_000_000.0, 0.0), false),
        ] {
            assert_eq!(input.covers(&Shape::Point(point)).unwrap(), inside);
            witnesses.push((transform.coordinates.map_sample_xy(point).unwrap(), inside));
        }
        let mut selected = topology::PreparedSphericalPoints::build(
            &output,
            crate::geographic::GeographicFrame::crs84(),
        )
        .unwrap();
        for (point, inside) in witnesses {
            assert_eq!(
                selected.location(point).unwrap() != crate::geometry::Loc::Exterior,
                inside,
                "{point:?}",
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn selected_laea_reduces_degree_aliases_before_lossy_radian_conversion() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4258")),
            GeometryModel::Chart,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3035"))),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        assert!(
            transform
                .coordinates
                .planar_map_excluded_point()
                .unwrap()
                .is_some()
        );
        let aliases = [(30.0, 360.0 * 1.0e12 + 30.0), (296.0, 1.0e308)];
        let mut inputs = Vec::new();
        let mut expected = Vec::new();
        for (longitude, alias) in aliases {
            // Both native remainders are exact, including 1e308 % 360 = 296.
            let point = Point::new_raw_xy(longitude, -52.0);
            let image = transform.coordinates.map_sample_xy(point).unwrap();
            let Shape::Point(actual) = transform
                .transform(&Shape::Point(Point::new_raw_xy(alias, -52.0)))
                .unwrap()
            else {
                panic!("a scalar point remains a point");
            };
            assert_eq!(actual.to_xy(), image);
            inputs.extend([point, Point::new_raw_xy(alias, -52.0)]);
            expected.extend([image, image]);
        }
        let input = Shape::narrow_points(CoordinateAxes::XY, inputs).unwrap();
        let Shape::MultiPoint(output) = transform.coordinates.transform_vertices(&input).unwrap()
        else {
            panic!("vertex execution retains a multipoint");
        };
        assert_eq!(output.iter().collect::<Vec<_>>(), expected);
        for longitude in [-170.0, -170.0 + 360.0 * 1.0e12] {
            assert!(matches!(
                transform
                    .coordinates
                    .map_sample_xy(Point::new_raw_xy(longitude, -52.0))
                    .unwrap_err()
                    .kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
            ));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn raw_mercator_degree_aliases_keep_literal_unwrapped_longitude() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        assert!(transform.coordinates.is_raw_web_mercator_forward());
        let first = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(30.0, 0.0))
            .unwrap();
        let turn = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(390.0, 0.0))
            .unwrap();
        let circumference = 2.0 * std::f64::consts::PI * 6_378_137.0;
        // One micrometre covers floating evaluation of the EPSG:3857 radius
        // times a complete turn; periodic wrapping would erase that whole turn.
        assert!((turn.x - first.x - circumference).abs() < 1.0e-6);
        assert_eq!(first.y, turn.y);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn prescribed_source_quotients_close_a_full_turn_and_collapse_a_pole_line() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let source = Space::planar(frame.clone());
        let circle = crate::io::parse_wkt("LINESTRING (0 0,360 0)").unwrap();
        let pole = crate::io::parse_wkt("LINESTRING (-20 90,20 90)").unwrap();
        for model in [GeometryModel::Chart, GeometryModel::Spherical] {
            let transform = SpaceShapeTransform::new(
                &source,
                Space::new(frame.clone(), model).unwrap(),
                TransformOptions::default(),
                Some(10_000.0),
                false,
            )
            .unwrap();
            assert!(transform.coordinates.is_coordinate_identity());
            let Shape::LineString(line) = transform.transform(&circle).unwrap() else {
                panic!("a one-turn source path is a complete closed geographic curve");
            };
            let points = (0..line.as_coords().len())
                .map(|index| line.as_coords().point_at(index))
                .collect::<Vec<_>>();
            let axis = crate::geographic::GeographicFrame::crs84();
            let keys = points
                .iter()
                .map(|point| axis.quotient_vertex(point.x, point.y))
                .collect::<Vec<_>>();
            assert_eq!(keys.first(), keys.last());
            for longitude in [0.0, 90.0, 180.0, -90.0] {
                assert!(keys.contains(&axis.quotient_vertex(longitude, 0.0)));
            }
            let Shape::Point(point) = transform.transform(&pole).unwrap() else {
                panic!("a prescribed pole fiber has one physical point image");
            };
            assert_eq!(point.y, 90.0);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn prescribed_periodic_area_sewing_preserves_a_band_and_full_chart_roundtrip() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let source = Space::planar(frame.clone());
        let band =
            crate::io::parse_wkt("POLYGON ((-180 -10,180 -10,180 10,-180 10,-180 -10))").unwrap();
        for model in [GeometryModel::Chart, GeometryModel::Spherical] {
            let transform = SpaceShapeTransform::new(
                &source,
                Space::new(frame.clone(), model).unwrap(),
                TransformOptions::default(),
                Some(10_000.0),
                false,
            )
            .unwrap();
            let output = transform.transform(&band).unwrap();
            for (point, inside) in [
                (Point::new_raw_xy(0.0, 0.0), true),
                (Point::new_raw_xy(170.0, 0.0), true),
                (Point::new_raw_xy(0.0, 90.0), false),
                (Point::new_raw_xy(0.0, -90.0), false),
            ] {
                let covered = if model == GeometryModel::Chart {
                    topology::NativeChartSource::build(
                        &output,
                        crate::geographic::GeographicFrame::crs84(),
                    )
                    .unwrap()
                    .query()
                    .unwrap()
                    .covers(point)
                    .unwrap()
                } else {
                    !topology::spherical_relate(
                        &output,
                        &Shape::Point(point),
                        crate::geographic::GeographicFrame::crs84(),
                    )
                    .unwrap()
                    .is_disjoint()
                };
                assert_eq!(covered, inside);
            }
        }
        let chart = Space::new(frame, GeometryModel::Chart).unwrap();
        let open = SpaceShapeTransform::new(
            &chart,
            source.clone(),
            TransformOptions::default(),
            Some(0.0),
            false,
        )
        .unwrap();
        let rectangle = open.transform(&Shape::Polygon(Polygon::full())).unwrap();
        let bounds = rectangle.bounds().unwrap();
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            [-180.0, -90.0, 180.0, 90.0]
        );
        let close = SpaceShapeTransform::new(
            &source,
            chart,
            TransformOptions::default(),
            Some(0.0),
            false,
        )
        .unwrap();
        assert!(
            matches!(close.transform(&rectangle).unwrap(),Shape::Polygon(polygon) if polygon.is_full())
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn bounded_point_admission_uses_chart_aliases_but_planar_literal_coordinates() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let window = crate::geometry::Bounds::new_raw(5.0, -5.0, 15.0, 5.0);
        for model in [GeometryModel::Chart, GeometryModel::Planar] {
            let transform = SpaceShapeTransform::new(
                &Space::new(frame.clone(), model).unwrap(),
                target.clone(),
                TransformOptions::default(),
                Some(0.0),
                false,
            )
            .unwrap();
            let expected = transform
                .coordinates
                .map_sample_xy(Point::new_raw_xy(10.0, 0.0))
                .unwrap();
            for longitude in [10.0, 370.0, -350.0] {
                let point = Shape::Point(Point::new_raw_xy(longitude, 0.0));
                let output = transform.transform_window(&point, window).unwrap();
                if model == GeometryModel::Planar
                    && !crate::geometry::same_topological_coordinate(longitude, 10.0)
                {
                    assert!(output.is_empty());
                } else {
                    assert_eq!(output, Shape::Point(expected));
                }
            }
            let multipoint = crate::io::parse_wkt("MULTIPOINT ((370 0),(10 0),(-350 0))").unwrap();
            let output = transform.transform_window(&multipoint, window).unwrap();
            assert!(
                output
                    .distinct_point_values()
                    .iter()
                    .all(|&point| point == expected)
            );
            assert!(!output.is_empty());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn periodic_endpoint_fibers_keep_original_curve_occurrence_fields() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let source = Space::planar(frame.clone());
        let input = crate::io::parse_wkt("LINESTRING ZM (0 0 13 0,360 0 17 100)").unwrap();
        for model in [GeometryModel::Chart, GeometryModel::Spherical] {
            let transform = SpaceShapeTransform::new(
                &source,
                Space::new(frame.clone(), model).unwrap(),
                TransformOptions::default(),
                Some(10_000.0),
                false,
            )
            .unwrap();
            let Shape::LineString(line) = transform.transform(&input).unwrap() else {
                panic!("a one-period original curve stays a closed line");
            };
            let coords = line.as_coords();
            let first = coords.point_at(0);
            let last = coords.point_at(coords.len().wrapping_sub(1));
            assert_eq!(first.to_xy(), last.to_xy());
            assert_eq!((first.z(), first.m()), (Some(13.0), Some(0.0)));
            assert_eq!((last.z(), last.m()), (Some(17.0), Some(100.0)));
            let physical = crate::geographic::GeographicFrame::crs84();
            let midpoint = (0..coords.len())
                .map(|index| coords.point_at(index))
                .find(|point| {
                    physical.quotient_vertex(point.x, point.y)
                        == physical.quotient_vertex(180.0, 0.0)
                })
                .expect("quarter-turn conditioning retains the original midpoint");
            assert_eq!((midpoint.z(), midpoint.m()), (Some(15.0), Some(50.0)));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn collapsed_pole_fibers_resolve_both_original_endpoint_measures() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let source = Space::planar(frame.clone());
        let input = crate::io::parse_wkt("LINESTRING ZM (-20 90 7 0,20 90 7 100)").unwrap();
        for model in [GeometryModel::Chart, GeometryModel::Spherical] {
            let transform = SpaceShapeTransform::new(
                &source,
                Space::new(frame.clone(), model).unwrap(),
                TransformOptions::default(),
                Some(10_000.0),
                false,
            )
            .unwrap();
            let Shape::Point(point) = transform.transform(&input).unwrap() else {
                panic!("the complete pole edge has one physical point image");
            };
            assert_eq!(point.y, 90.0);
            assert_eq!(point.z(), Some(7.0));
            assert_eq!(point.m(), None);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn prescribed_pole_fibers_keep_distinct_incident_source_curves() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let source = Space::planar(frame.clone());
        let target = Space::new(frame, GeometryModel::Chart).unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(10_000.0),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("POLYGON ((0 0,10 90,0 90,0 0))").unwrap();
        let output = transform.transform(&input).unwrap();
        let native = topology::NativeChartSource::build(
            &output,
            crate::geographic::GeographicFrame::crs84(),
        )
        .unwrap();
        let query = native.query().unwrap();
        assert!(query.covers(Point::new_raw_xy(1.0, 45.0)).unwrap());
        assert!(!query.covers(Point::new_raw_xy(7.0, 45.0)).unwrap());
        assert!(query.covers(Point::new_raw_xy(0.0, 90.0)).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn packed_geographic_point_sheets_preserve_missing_rows_and_duplicate_gathers() {
        use crate::geometry::storage::ValidityMask;
        use crate::geometry::storage::packed_columns::{
            PackedColumnOutput, PackedColumns, assemble_packed_output,
        };
        let coords = CoordSeq::try_from_points(&[
            Point::new_raw_xy(370.0, 0.0),
            Point::new_raw_xy(10.0, 0.0),
            Point::new_raw_xy(-350.0, 0.0),
        ])
        .unwrap();
        let rows = ArrayRows::admit(
            std::sync::Arc::new(assemble_packed_output(PackedColumnOutput::Points(coords))),
            ValidityMask::from_vec(4, vec![false, true, false, false]),
            StorageLayout::PresentOnly,
        )
        .unwrap();
        let selection = [3, 1, 0, 2, 3];
        let rows = rows.select(selection.into_iter()).unwrap();
        for model in [GeometryModel::Chart, GeometryModel::Planar] {
            let source = Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap();
            let transform = SpaceShapeTransform::new(
                &source,
                Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
                TransformOptions::default(),
                Some(0.0),
                false,
            )
            .unwrap();
            let output = transform.transform_rows(&rows).unwrap();
            assert!(matches!(
                output.packed_columns(),
                Some(PackedColumns::Points(_))
            ));
            for (logical, original) in selection.into_iter().enumerate() {
                let row = output.logical_row(logical).unwrap();
                if original == 1 {
                    assert!(matches!(row, LogicalRow::Missing { .. }));
                    continue;
                }
                let longitude = if model == GeometryModel::Chart {
                    10.0
                } else {
                    match original {
                        0 => 370.0,
                        2 => 10.0,
                        3 => -350.0,
                        _ => unreachable!(),
                    }
                };
                let LogicalRow::Present { row, .. } = row else {
                    panic!("a present gather stays present")
                };
                row.with_shape(|shape| {
                    let Shape::Point(point) = shape else {
                        panic!("a packed point remains a point")
                    };
                    // One micrometre covers binary64 EPSG:3857 multiplication.
                    assert!(
                        (point.x - longitude * std::f64::consts::PI / 180.0 * 6_378_137.0).abs()
                            < 1.0e-6
                    );
                    assert_eq!(point.y, 0.0);
                })
                .unwrap();
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn original_chart_window_removes_selected_poles_before_mercator_execution() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            TransformOptions::default(),
            Some(100.0),
            false,
        )
        .unwrap();
        let full = Shape::Polygon(Polygon::full());
        transform.transform(&full).unwrap_err();
        let window = crate::geometry::Bounds::new_raw(-10.0, -10.0, 10.0, 10.0);
        let output = transform.transform_window(&full, window).unwrap();
        assert!(
            output
                .covers(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
                .unwrap()
        );
        for (point, inside) in [
            (Point::new_raw_xy(9.0, 9.0), true),
            (Point::new_raw_xy(11.0, 0.0), false),
            (Point::new_raw_xy(0.0, 11.0), false),
        ] {
            let mapped = transform.coordinates.map_sample_xy(point).unwrap();
            assert_eq!(output.covers(&Shape::Point(mapped)).unwrap(), inside);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn original_source_window_keeps_cut_fields_and_omits_removed_roots() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            TransformOptions::default(),
            Some(0.0),
            false,
        )
        .unwrap();
        let window = crate::geometry::Bounds::new_raw(-5.0, -5.0, 5.0, 5.0);
        let input = crate::io::parse_wkt(
            "MULTILINESTRING ZM ((-20 0 0 0,20 0 100 1000),(40 10 900 9000,50 10 1000 10000))",
        )
        .unwrap();
        let output = transform.transform_window(&input, window).unwrap();
        let line = match &output {
            Shape::LineString(line) => line,
            Shape::MultiLineString(lines) if lines.len() == 1 => &lines[0],
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => panic!("only the restricted first original curve remains"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        };
        assert_eq!(line.as_coords().len(), 2);
        for (index, (longitude, z, m)) in [(-5.0, 37.5, 375.0), (5.0, 62.5, 625.0)]
            .into_iter()
            .enumerate()
        {
            let point = line.as_coords().point_at(index);
            let expected = transform
                .coordinates
                .map_sample_xy(Point::new_raw_xy(longitude, 0.0))
                .unwrap();
            assert_eq!([point.x, point.y], [expected.x, expected.y]);
            assert_eq!(point.z(), Some(z));
            assert_eq!(point.m(), Some(m));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn inverse_mercator_keeps_long_literal_travel_when_optional_work_is_exhausted() {
        use crate::geometry::overlay::FrozenPlanarComplex;

        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let target = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(0.0),
            false,
        )
        .unwrap();
        assert!(
            transform
                .coordinates
                .mercator_inverse_longitude_step()
                .is_some()
        );
        let input = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(0.0, 0.0),
                    Point::new_raw_xy(350.0_f64.to_radians() * 6_378_137.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        let mut budget = ExpansionBudget::new("to_space", "generated records");
        let limit = GENERATED_ITEM_LIMIT;
        budget.add(limit).unwrap();
        let inventory = ExactSourceInventory::from_shapes(std::slice::from_ref(&input)).unwrap();
        let source = FrozenPlanarComplex::build(inventory, "to_space test", &mut budget).unwrap();
        let context = SourceArcContext::cartesian();
        transform
            .coordinates
            .with_request(|coordinates| {
                let prepared = regions::prepare_region(
                    input.axes(),
                    regions::CanonicalRegion::Planar(source.into()),
                    coordinates,
                    &context,
                    transform.precision().unwrap(),
                    &RequestedImage::Whole,
                    regions::FieldDemand::NodeAttributes,
                    &mut budget,
                )
                .unwrap();
                let Shape::LineString(output) =
                    publish_prepared(&transform, &input, prepared, &mut budget).unwrap()
                else {
                    panic!("the complete almost-full-turn image remains one curve");
                };
                assert_eq!(output.as_coords().len(), 5);
                // The halfway source image is 175 degrees, not the midpoint of the
                // ten-degree complementary arc. The bound covers binary64 inversion.
                assert!((output.as_coords().point_at(2).x - 175.0).abs() < 1.0e-10);
                assert_eq!(budget.remaining(), 0);
                assert_eq!(budget.used(), limit.wrapping_add(5));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn polar_inverse_source_origin_retains_original_fields_in_geographic_images() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
        let input =
            crate::io::parse_wkt("LINESTRING ZM (-1000000 0 0 0, 1000000 0 100 1000)").unwrap();
        for (model, count) in [(GeometryModel::Chart, 4), (GeometryModel::Spherical, 3)] {
            let target = Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap();
            let transform = SpaceShapeTransform::new(
                &source,
                target,
                TransformOptions::default(),
                Some(0.0),
                false,
            )
            .unwrap();
            let Shape::LineString(line) = transform.transform(&input).unwrap() else {
                panic!("the complete inverse image remains one pole-crossing curve");
            };
            let points = (0..line.as_coords().len())
                .map(|index| line.as_coords().point_at(index))
                .collect::<Vec<_>>();
            assert_eq!(points.len(), count);
            for point in &points[1..count.wrapping_sub(1)] {
                assert_eq!(point.y, 90.0);
                // The origin bisects this Cartesian source edge. One millionth
                // of an ordinate allows binary64 transport and detects loss.
                assert!((point.z().unwrap() - 50.0).abs() < 1.0e-6);
                assert!((point.m().unwrap() - 500.0).abs() < 1.0e-6);
            }
            if model == GeometryModel::Chart {
                assert_eq!(points[1].x, points[0].x);
                assert_eq!(points[2].x, points[3].x);
                assert_ne!(points[1].x, points[2].x);
            }
        }
    }

    fn publish_prepared(
        transform: &SpaceShapeTransform,
        input: &Shape,
        proposal: regions::PreparedNativeRegion<'_, '_>,
        budget: &mut ExpansionBudget,
    ) -> Result<Shape> {
        let metric_access = || transform.source_metric();
        let context = SourceArcContext::new(
            transform.coordinates.source_domain(),
            Some(&metric_access as &_),
        );
        let base = regions::admit_base(proposal, &context, transform.precision()?, budget)?
            .expect_admitted("the prepared source fixture must admit its native base");
        let images = regions::map_members(
            base,
            &source_members(input)?,
            &context,
            transform.precision()?,
            budget,
        )?
        .expect_admitted("the prepared source fixture must retain its admitted image");
        ConversionSession {
            collections: try_hash_map()?,
            images: images.into(),
        }
        .convert(input)
    }

    fn prepare_spherical_curve<'pass, 'request>(
        transform: &'pass SpaceShapeTransform,
        coordinates: &'pass SpaceCoordinateRequest<'request>,
        input: &Shape,
        budget: &mut ExpansionBudget,
    ) -> Result<regions::PreparedNativeRegion<'pass, 'request>> {
        let domain = transform.coordinates.source_domain();
        let TopologyDomain::Spherical(frame) = domain else {
            unreachable!("this fixture supplies a spherical source");
        };
        let source = RetainedSphericalSource::build(std::slice::from_ref(input), frame, None)?;
        let metric_access = || transform.source_metric();
        let context = SourceArcContext::new(domain, Some(&metric_access as &_));
        regions::prepare_region(
            input.axes(),
            regions::CanonicalRegion::Spherical(std::sync::Arc::new(source)),
            coordinates,
            &context,
            transform.precision()?,
            &RequestedImage::Whole,
            regions::FieldDemand::NodeAttributes,
            budget,
        )
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn pole_crossing_accounts_for_both_ports_at_generated_limit() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let target = Space::new(frame, GeometryModel::Chart).unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(1_000_000.0),
            false,
        )
        .unwrap();
        let input = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(30.0, 70.0),
                    Point::new_raw_xy(-150.0, 80.0),
                ])
                .unwrap(),
            )
            .unwrap(),
        );
        let expected = [
            Point::new_raw_xy(30.0, 70.0),
            Point::new_raw_xy(30.0, 90.0),
            Point::new_raw_xy(-150.0, 90.0),
            Point::new_raw_xy(-150.0, 80.0),
        ];
        let assert_ports = |output: Shape| {
            let Shape::LineString(output) = output else {
                panic!("the complete pole-crossing path remains a line");
            };
            let coordinates = output.as_coords();
            assert_eq!(coordinates.len(), expected.len());
            for (index, point) in expected.iter().enumerate() {
                assert_eq!(coordinates.point_at(index), *point);
            }
        };
        // The ordinary consumer carries the same directed pole image.
        assert_ports(transform.transform(&input).unwrap());

        let limit = GENERATED_ITEM_LIMIT;
        // Two generated occurrences spell the same physical pole in the two
        // incident Chart longitudes. Source endpoint records receive input credit;
        // this computational pole has no semantic source-event credit.
        for allowance in [2, 1] {
            let mut budget = ExpansionBudget::new("to_space", "generated records");
            budget.add(limit - allowance).unwrap();
            let result = transform.coordinates.with_request(|coordinates| {
                // Ensure optional preparation cannot consume the publication slots.
                let prepared = budget.with_reserved(allowance, |budget| {
                    prepare_spherical_curve(&transform, coordinates, &input, budget)
                })?;
                publish_prepared(&transform, &input, prepared, &mut budget)
            });
            if allowance == 2 {
                assert_ports(result.unwrap());
                assert_eq!(budget.used(), limit + 2);
                assert_eq!(budget.remaining(), 0);
            } else {
                let error = result.unwrap_err();
                assert!(
                    matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            GeometryErrorKind::GeneratedOutputTooLarge {
                                operation: "to_space",
                                parameter: "generated records",
                                produced,
                                limit: error_limit,
                            }
                        ) if *produced == limit + 2 && *error_limit == limit + 1
                    ),
                    "unexpected one-short result: {error:?}"
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn fixed_projection_rejects_a_non_dyadic_interior_pole_without_optional_samples() {
        for (target, latitude) in [("EPSG:3857", 70.0_f64), ("EPSG:3413", -70.0_f64)] {
            let source = Space::new(
                Frame::Crs(crs_arc_static("EPSG:4326")),
                GeometryModel::Spherical,
            )
            .unwrap();
            let transform = SpaceShapeTransform::new(
                &source,
                Space::planar(Frame::Crs(crs::frame::crs_arc(target))),
                TransformOptions::default(),
                Some(0.0),
                false,
            )
            .unwrap();
            assert!(
                transform.coordinates.is_raw_web_mercator_forward()
                    || transform
                        .coordinates
                        .with_request(|held| { Ok(held.polar_forward_domain()?.is_some()) })
                        .unwrap()
            );
            let mut budget = ExpansionBudget::new("to_space", "generated records");
            let limit = GENERATED_ITEM_LIMIT;
            budget.add(limit).unwrap();
            let input = Shape::LineString(
                LineSeq::try_new(
                    CoordSeq::try_from_points(&[
                        Point::new_raw_xy(30.0, latitude),
                        Point::new_raw_xy(-150.0, latitude.signum() * 80.0),
                    ])
                    .unwrap(),
                )
                .unwrap(),
            );
            // The pole is at 2/3, not at any dyadic estimator sample. Both
            // stored endpoints have finite images under these fixed executors.
            let error = match transform.coordinates.with_request(|coordinates| {
                prepare_spherical_curve(&transform, coordinates, &input, &mut budget).map(drop)
            }) {
                Ok(()) => panic!("the original curve reaches an excluded pole"),
                Err(error) => error,
            };
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_)),
            ));
            assert_eq!(budget.used(), limit);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
    fn spherical_region_keeps_its_selected_face_when_coarse_chart_chords_flip_or_collapse() {
        use crate::geographic::{GeographicFrame, ScalarGeographicView};
        use crate::geometry::topology::ExactGeographicTopology;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{Loc, Polygon, Ring};

        let frame = GeographicFrame::crs84();
        for latitude in [10.01, 10.0] {
            let ring = Ring::try_from_closed(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(0.0, 0.0),
                    Point::new_raw_xy(10.0, latitude),
                    Point::new_raw_xy(20.0, 20.0),
                    Point::new_raw_xy(0.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap();
            let source = Shape::Polygon(Polygon::surface(
                SurfaceRing::new(ring, SurfaceSide::Left),
                Vec::new(),
            ));
            let inside = Point::new_raw_xy(10.0, 10.2);
            assert!(
                crate::geometry::spherical_relate(&source, &Shape::Point(inside), frame)
                    .unwrap()
                    .is_covers(),
                "the source selects the small spherical triangle"
            );
            let output = spherical_to_chart(&source, 1_000_000.0);
            let view = ScalarGeographicView::try_new(frame, &output).unwrap();
            let topology =
                ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
            assert_eq!(topology.locate_point(inside).unwrap().area, Loc::Interior);
            assert_eq!(
                topology
                    .locate_point(Point::new_raw_xy(-100.0, -40.0))
                    .unwrap()
                    .area,
                Loc::Exterior,
                "source selection must not become the large complement"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
    fn spherical_region_pole_cut_retains_both_incident_chart_ports() {
        use crate::geographic::{GeographicFrame, ScalarGeographicView};
        use crate::geometry::topology::ExactGeographicTopology;
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{Loc, Polygon, Ring};

        let frame = GeographicFrame::crs84();
        let ring = Ring::try_from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(30.0, 70.0),
                Point::new_raw_xy(-150.0, 80.0),
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(30.0, 70.0),
            ])
            .unwrap(),
        )
        .unwrap();
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let inside = Point::new_raw_xy(0.0, 85.0);
        let outside = Point::new_raw_xy(90.0, 85.0);
        assert!(
            crate::geometry::spherical_relate(&source, &Shape::Point(inside), frame,)
                .unwrap()
                .is_covers()
        );
        assert!(
            !crate::geometry::spherical_relate(&source, &Shape::Point(outside), frame,)
                .unwrap()
                .is_covers()
        );
        let output = spherical_to_chart(&source, 1_000_000.0);
        let Shape::Polygon(polygon) = &output else {
            panic!("the source triangle has one selected areal component");
        };
        let ring = polygon.shell().unwrap();
        assert!(
            ring.iter().any(|point| crate::geometry::same_point(
                point,
                crate::geometry::XY::new(30.0, 90.0)
            ))
        );
        assert!(ring.iter().any(|point| crate::geometry::same_point(
            point,
            crate::geometry::XY::new(-150.0, 90.0)
        )));
        let view = ScalarGeographicView::try_new(frame, &output).unwrap();
        let topology = ExactGeographicTopology::from_views(frame, std::iter::once(view)).unwrap();
        assert_eq!(topology.locate_point(inside).unwrap().area, Loc::Interior);
        assert_eq!(topology.locate_point(outside).unwrap().area, Loc::Exterior);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn spherical_pole_crossing_keeps_both_chart_meridians_at_loose_tolerance() {
        for sign in [1.0, -1.0] {
            let input = [
                Point::new_raw_xy(30.0, sign * 70.0),
                Point::new_raw_xy(-150.0, sign * 80.0),
            ];
            // A cut is mandatory even when the positional control would permit
            // a coarse chord. Neither meridian may turn into a diagonal leg.
            let Shape::LineString(output) = spherical_line_to_chart(&input, 1_000_000.0) else {
                panic!("a nonconstant meridian path remains a curve");
            };
            let output = output.as_coords().iter().collect::<Vec<_>>();
            assert_eq!(output.first(), Some(&input[0]));
            assert_eq!(output.last(), Some(&input[1]));
            let incoming = Point::new_raw_xy(30.0, sign * 90.0);
            let outgoing = Point::new_raw_xy(-150.0, sign * 90.0);
            assert!(
                output
                    .array_windows::<2>()
                    .any(|pair| *pair == [incoming, outgoing]),
                "the pole needs incoming and outgoing coordinate ports"
            );
            let mut passed_pole = false;
            for point in output {
                if point == outgoing {
                    passed_pole = true;
                }
                assert_eq!(point.x, if passed_pole { -150.0 } else { 30.0 });
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn stored_pole_ports_share_the_original_vertex_fields() {
        let input = [
            Point::new_raw_axes(30.0, 70.0, ZOrdinate(Some(4.0)), MOrdinate(Some(10.0))),
            Point::new_raw_axes(0.0, 90.0, ZOrdinate(Some(20.0)), MOrdinate(Some(100.0))),
            Point::new_raw_axes(-150.0, 80.0, ZOrdinate(Some(60.0)), MOrdinate(Some(200.0))),
        ];
        let Shape::LineString(output) = spherical_line_to_chart(&input, 1_000_000.0) else {
            panic!("the two meridian legs remain a curve");
        };
        let poles = output
            .as_coords()
            .iter()
            .filter(|point| point.y.to_bits() == 90.0_f64.to_bits())
            .collect::<Vec<_>>();
        assert_eq!(poles.len(), 2);
        assert_eq!(poles.iter().map(|point| point.x).collect::<Vec<_>>(), vec![
            30.0, -150.0
        ]);
        for point in poles {
            assert_eq!(point.z(), Some(20.0));
            assert_eq!(point.m(), Some(100.0));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn constant_pole_curve_resolves_original_endpoints_without_port_weight() {
        let input = [
            Point::new_raw_axes(0.0, 90.0, ZOrdinate(Some(2.0)), MOrdinate(Some(10.0))),
            Point::new_raw_axes(180.0, 90.0, ZOrdinate(Some(10.0)), MOrdinate(Some(20.0))),
        ];
        let Shape::Point(point) = spherical_line_to_chart(&input, 1_000_000.0) else {
            panic!("a constant physical path has point support");
        };
        assert_eq!(point.y, 90.0);
        assert_eq!(point.z(), Some(6.0));
        assert_eq!(point.m(), None);
    }
}
