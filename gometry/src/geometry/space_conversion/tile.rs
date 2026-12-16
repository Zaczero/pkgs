//! Continuous tile sampling through an already-held actual coordinate operation.
//!
//! Available exact source and affine-finalization lineage survives the tile
//! affine. Nonlinear evaluation retains its native accuracy limitations;
//! raw-lane spacing is not a kernel-error certificate. Original bindings and
//! field parameters remain with their source owner.

pub(super) use super::cartesian::TilePosition;
#[cfg(test)]
use super::cartesian::{CartesianSamplingQuality, tile_probe_fits};
use super::sampling::{CoordinateSample, CoordinateSampling, PreparedCoordinateSampling};
#[cfg(test)]
use crate::crs::FixedCoordinateAffine;
use crate::crs::{RawCoordinateSample, SpaceCoordinateRequest};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::source_curve::MappedSourceInterval;
use crate::geometry::storage::ShapeRow;
use crate::geometry::storage::packed_columns::PointColumns;
use crate::geometry::{Bounds, ExactRational, MOrdinate, Point, Shape, TileGrid, ZOrdinate};

mod coverage;
pub(crate) use coverage::{CoverageBounds, CoverageRun, TileCoverageSource};

impl super::SpaceShapeTransform {
    /// A literal Cartesian line stays inside the convex hull of its vertices.
    /// Only omit restriction when the whole original lies strictly inside both
    /// the preimage and the requested target rectangle. A periodic preimage
    /// alone can refer to a different world copy. Keep independent ordinate
    /// work and boundary contacts on the ordinary restricted path.
    pub(super) fn contains_literal_tile_lines(&self, shape: &Shape, windows: &[Bounds]) -> bool {
        let super::RequestedImage::Bounded(targets) = &self.requested_image else {
            return false;
        };
        let ([window], [target]) = (windows, targets.as_ref()) else {
            return false;
        };
        if self.tile_grid().is_none()
            || !self.has_literal_source_window()
            || !matches!(shape, Shape::LineString(_) | Shape::MultiLineString(_))
            || shape.axes() != crate::geometry::CoordinateAxes::XY
        {
            return false;
        }
        shape.bounds().is_some_and(|bounds| {
            [window, target].into_iter().all(|outer| {
                bounds.minx() > outer.minx()
                    && bounds.miny() > outer.miny()
                    && bounds.maxx() < outer.maxx()
                    && bounds.maxy() < outer.maxy()
            })
        })
    }
}

impl<'request> PreparedCoordinateSampling<'_, 'request> {
    /// Borrow the actual operation in its explicitly supplied tile frame.
    pub(super) fn tile<'scope>(
        &'scope self,
        grid: &'scope TileGrid,
    ) -> TileSampling<'scope, 'request> {
        TileSampling {
            execution: self.view(),
            grid,
        }
    }
}

/// A complete adaptive estimate retaining unresolved source-input narrowing.
#[cfg(test)]
struct TileInterval {
    /// Complete ordered estimate on the original sampler's parameter interval.
    pub(super) image: MappedSourceInterval<TilePosition>,
    /// Some actual nonlinear evaluation required narrowing an exact source site.
    /// Native output spacing alone cannot bound that lost source information.
    pub(super) narrowed_source: bool,
    /// Some observed native working floor exceeded the requested tile tolerance.
    /// A complete estimate must not be reported as meeting that finer goal.
    pub(super) resolution_limited: bool,
}

/// Refine tile positions through the same adaptive owner as native point images.
///
/// Residual and monotone-order decisions use rational tile geometry, including
/// off-screen coordinates beyond f64. Native spacing supplies only the existing
/// working-resolution plateau; unresolved source narrowing remains explicit.
#[cfg(test)]
fn approximate_tile_interval<E: From<crate::error::Error>>(
    interval: [f64; 2],
    tolerance: f64,
    interior_limit: usize,
    mut sample: impl FnMut(f64) -> Result<TilePosition, E>,
) -> Result<TileInterval, E> {
    use crate::geometry::source_curve::try_approximate_mapped_interval;

    let mut quality = CartesianSamplingQuality::default();
    let image = try_approximate_mapped_interval(
        interval,
        tolerance,
        interior_limit,
        |parameter| -> Result<TilePosition, E> {
            let point = sample(parameter)?;
            // The shared estimator has admitted tolerance before sampling.
            quality.observe(&point, tolerance)?;
            Ok(point)
        },
        |probe| tile_probe_fits(&probe, tolerance).map_err(E::from),
    )?;
    Ok(TileInterval {
        image,
        narrowed_source: quality.narrowed_source,
        resolution_limited: quality.resolution_limited,
    })
}

/// Immutable complete point output shared by snapshot indexing and rendering.
///
/// Exact target coordinates survive supported whole-operation or raw affine
/// finalization. This completed image is neither an original source nor a
/// reusable map receipt.
/// The native-observation variant keeps ordinary nonlinear snapshots compact.
pub(crate) struct CompletePointImage {
    geometry: PointImageGeometry,
}

enum PointImageGeometry {
    Native(Shape),
    Exact(Vec<[ExactRational; 2]>),
}

impl CompletePointImage {
    /// Empty logical support has no record to execute or coordinate to condition.
    pub(crate) const fn empty(kind: crate::geometry::GeometryKind) -> Self {
        Self {
            geometry: PointImageGeometry::Native(Shape::typed_empty(
                kind,
                crate::geometry::CoordinateAxes::XY,
            )),
        }
    }

    /// Per-point target-coordinate index bounds; None keeps the row unbounded.
    pub(crate) fn visit_bounds(&self, mut visit: impl FnMut(Option<Bounds>)) -> Result<()> {
        match &self.geometry {
            PointImageGeometry::Native(shape) => {
                shape.for_each_point(|point| {
                    visit(Some(Bounds::new_raw(point.x, point.y, point.x, point.y)));
                });
            },
            PointImageGeometry::Exact(points) => {
                let limit = ExactRational::from_f64(f64::MAX);
                let negative = ExactRational::from_f64(-f64::MAX);
                for point in points {
                    let mut bounded = true;
                    for coordinate in point {
                        if coordinate.try_cmp(&negative)?.is_lt()
                            || coordinate.try_cmp(&limit)?.is_gt()
                        {
                            bounded = false;
                            break;
                        }
                    }
                    if bounded {
                        let (minx, maxx) = point[0].outward_bounds()?;
                        let (miny, maxy) = point[1].outward_bounds()?;
                        visit(Some(Bounds::new_raw(minx, miny, maxx, maxy)));
                    } else {
                        visit(None);
                    }
                }
            },
        }
        Ok(())
    }

    /// Apply the tile affine to this same authoritative completed point image.
    pub(crate) fn tile_image<'grid>(&self, grid: &'grid TileGrid) -> Result<TileShapeImage<'grid>> {
        let points = match &self.geometry {
            PointImageGeometry::Native(shape) => {
                let map = |point: Point| {
                    grid.position_exact(
                        &ExactRational::from_f64(point.x),
                        &ExactRational::from_f64(point.y),
                    )
                };
                match shape {
                    Shape::Point(point) => vec![map(*point)?],
                    Shape::MultiPoint(points) => points.iter().map(map).collect::<Result<_>>()?,
                    Shape::Empty(..) => Vec::new(),
                    Shape::LineString(_)
                    | Shape::MultiLineString(_)
                    | Shape::Polygon(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_) => {
                        unreachable!("completed images contain only points or empty support")
                    },
                    crate::geometry::Shape::Extended(extended) => {
                        return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                            "this operation",
                            extended.kind(),
                        ));
                    },
                }
            },
            PointImageGeometry::Exact(points) => points
                .iter()
                .map(|[x, y]| grid.position_exact(x, y))
                .collect::<Result<_>>()?,
        };
        Ok(TileShapeImage {
            grid,
            geometry: TileImageGeometry::DownwardPoints(points),
        })
    }
}

impl super::SpaceShapeTransform {
    /// Consume packed XY records on the principal degree bank of the fixed
    /// in-core Mercator executor. The optional clipped windows contain the
    /// same padded source windows as indexed preparation, then any additional
    /// conservative nominations for shifted Planar windows. If the batch
    /// needs general source preparation, return false before visiting any row.
    pub(crate) fn visit_raw_tile_points(
        &self,
        columns: PointColumns<'_>,
        grid: &TileGrid,
        buffer: &ExactRational,
        windows: Option<(&[Bounds], &[Bounds])>,
        row_offset: usize,
        mut visit: impl FnMut(usize, Shape) -> pyo3::PyResult<()>,
    ) -> pyo3::PyResult<bool> {
        if !self.coordinates.is_raw_web_mercator_forward()
            || columns.coords().axes() != crate::geometry::CoordinateAxes::XY
        {
            return Ok(false);
        }
        // Check before publishing any row. This is eligibility, not another
        // geometry validity rule: the general owner admits all other inputs.
        for (logical, physical) in columns.rows().cursor() {
            if let Some(physical) = physical {
                crate::check_detached_python_signals(logical)?;
                let (x, y) = columns.physical_xy_at(physical);
                if !(-180.0 < x && x < 180.0 && -90.0 < y && y < 90.0) {
                    return Ok(false);
                }
                if let Some((source, wrapped)) = windows {
                    let point = Point::new_raw_xy(x, y);
                    if wrapped
                        .iter()
                        .any(|&window| super::window_contains(window, point))
                        && !source
                            .iter()
                            .any(|&window| super::window_contains(window, point))
                    {
                        // The literal Planar path may select an exact translated
                        // window. Its outward nomination alone does not prove it.
                        return Ok(false);
                    }
                }
            }
        }
        let publication = grid.native_tile_points(buffer, windows.is_some())?;
        let emitted = self
            .coordinates
            .with_request(|request| {
                // This actual in-core backend has no native stage suffix to
                // condition, selection to retry, or original Z to evaluate.
                let mut run = || -> pyo3::PyResult<()> {
                    for (logical, physical) in columns.rows().cursor() {
                        let Some(physical) = physical else { continue };
                        crate::check_detached_python_signals(logical)?;
                        let (x, y) = columns.physical_xy_at(physical);
                        let point = Point::new_raw_xy(x, y);
                        // Preflight excluded nominations that would need a
                        // translated source window. A point inside an original
                        // window also intersects its conservative index cover.
                        if let Some((windows, _)) = windows
                            && !windows
                                .iter()
                                .any(|&window| super::window_contains(window, point))
                        {
                            continue;
                        }
                        let global = row_offset.wrapping_add(logical);
                        let tile = request
                            .map_sample_record(point)
                            .and_then(|native| publication.prepare(native))
                            .map_err(|error| crate::error::BatchError::Row {
                                row: global,
                                error,
                            })?;
                        if let Some(tile) = tile {
                            visit(global, tile)?;
                        }
                    }
                    Ok(())
                };
                Ok(run())
            })
            .map_err(crate::error::BatchError::Batch)?;
        emitted?;
        Ok(true)
    }

    /// Capture complete point output before avoidable absolute affine narrowing.
    ///
    /// The caller supplies Point/MultiPoint support. Every original XYZ record
    /// executes under this same request and final guard before ancillary axes
    /// are discarded. Native point images remain the ordinary fallback.
    pub(crate) fn complete_point_image(&self, shape: &Shape) -> Result<CompletePointImage> {
        self.coordinates.admit_source_axes(ShapeRow::Shape(shape))?;
        self.coordinates.with_request(|coordinates| {
            coordinates.with_stable_selection(|| {
                let sampling = PreparedCoordinateSampling::new(coordinates, shape.bounds())?;
                let geometry = match &sampling {
                    PreparedCoordinateSampling::Native(_)
                        if coordinates.is_coordinate_identity() =>
                    {
                        PointImageGeometry::Native(
                            coordinates.transform_vertices(shape)?.force_2d()?,
                        )
                    },
                    PreparedCoordinateSampling::Native(_) => match shape {
                        Shape::Point(point) => {
                            capture_raw_points(std::iter::once(*point), coordinates)?
                        },
                        Shape::MultiPoint(points) => {
                            capture_raw_points(points.iter(), coordinates)?
                        },
                        Shape::LineString(_)
                        | Shape::MultiLineString(_)
                        | Shape::Polygon(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Empty(..) => {
                            unreachable!("complete point images have admitted point kind")
                        },
                        crate::geometry::Shape::Extended(extended) => {
                            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                                "this operation",
                                extended.kind(),
                            ));
                        },
                    },
                    PreparedCoordinateSampling::Affine(_) => {
                        let mapping = sampling.view();
                        let map = |point: Point| {
                            mapping.sample_exact(
                                &[
                                    ExactRational::from_f64(point.x),
                                    ExactRational::from_f64(point.y),
                                ],
                                ZOrdinate(point.z()),
                            )
                        };
                        let points = match shape {
                            Shape::Point(point) => vec![map(*point)?],
                            Shape::MultiPoint(points) => {
                                points.iter().map(map).collect::<Result<_>>()?
                            },
                            Shape::LineString(_)
                            | Shape::MultiLineString(_)
                            | Shape::Polygon(_)
                            | Shape::MultiPolygon(_)
                            | Shape::GeometryCollection(_)
                            | Shape::Empty(..) => {
                                unreachable!("complete point images have admitted point kind")
                            },
                            crate::geometry::Shape::Extended(extended) => {
                                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                                    "this operation",
                                    extended.kind(),
                                ));
                            },
                        };
                        PointImageGeometry::Exact(points)
                    },
                };
                Ok(CompletePointImage { geometry })
            })
        })
    }
}

/// Capture raw finalization without retaining rational storage for ordinary output.
///
/// Promote the completed native prefix only when a raw sample actually supplies
/// conditioned target coordinates. Every original record executes once; neither
/// promotion nor an unavailable suffix replays that prefix.
fn capture_raw_points(
    mut points: impl ExactSizeIterator<Item = Point>,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<PointImageGeometry> {
    let count = points.len();
    let mut native =
        crate::geometry::CoordSeqBuilder::with_capacity(crate::geometry::CoordinateAxes::XY, count);
    while let Some(point) = points.next() {
        let source = [
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ];
        match coordinates.raw_conditioned_sample(&source, ZOrdinate(point.z()))? {
            Some(RawCoordinateSample::Conditioned(position)) => {
                let mut exact = Vec::with_capacity(count);
                {
                    let prefix = native.finish()?;
                    exact.extend(prefix.iter().map(|point| {
                        [
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ]
                    }));
                }
                exact.push(position.xy);
                let sampling = CoordinateSampling::Native(coordinates);
                for point in points {
                    exact.push(sampling.sample_exact(
                        &[
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ],
                        ZOrdinate(point.z()),
                    )?);
                }
                return Ok(PointImageGeometry::Exact(exact));
            },
            Some(RawCoordinateSample::Native(mapped)) => native.push(mapped.to_xy()),
            None => native.push(coordinates.map_sample_record(point)?.to_xy()),
        }
    }
    let points = native.finish()?;
    Ok(PointImageGeometry::Native(if points.len() == 1 {
        Shape::Point(points.point_at(0))
    } else {
        Shape::MultiPoint(crate::geometry::MultiPoint::from_coordseq(points)?)
    }))
}

/// Invocation-local represented conversion with a typed conditioned result.
///
/// The prepared operation/runtime is unchanged. Geometry is sampled and admitted
/// in continuous tile units; only this wrapper can expose the resulting image.
pub(crate) struct TileShapeTransform<'grid> {
    owner: super::SpaceShapeTransform,
    grid: &'grid TileGrid,
}

impl<'grid> TileShapeTransform<'grid> {
    pub(super) const fn new(owner: super::SpaceShapeTransform, grid: &'grid TileGrid) -> Self {
        Self { owner, grid }
    }

    /// Convert the same retained original with invocation-local source accounting.
    #[cfg(test)]
    pub(crate) fn transform_retained(
        &self,
        shape: &Shape,
        source: &super::RetainedShapeSource,
        windows: Option<&[crate::geometry::Bounds]>,
    ) -> Result<TileShapeImage<'grid>> {
        self.owner
            .transform_retained(shape, source, windows)
            .map(|shape| TileShapeImage::from_upward(self.grid, shape))
    }

    /// Continue one original feature's existing allowance across prior preflight.
    pub(crate) fn transform_retained_with_budget(
        &self,
        shape: &Shape,
        source: &super::RetainedShapeSource,
        windows: Option<&[crate::geometry::Bounds]>,
        budget: crate::geometry::ExpansionBudget,
    ) -> Result<TileShapeImage<'grid>> {
        self.owner
            .transform_retained_with_budget(shape, source, windows, budget)
            .map(|shape| TileShapeImage::from_upward(self.grid, shape))
    }

    /// Diagnostics of the same actual source operation, independent of framing.
    pub(crate) fn execution(&self) -> Option<crate::crs::TransformExecution> {
        self.owner.execution()
    }
}

/// Completed geometry with its scalar or rational tile frame retained.
///
/// This is target publication geometry, never a replacement original source.
/// Scalar Shapes use `(tileX,-tileY)`; completed point rationals use downward
/// tile XY and reach grid clipping before scalar publication. Neither route
/// reapplies the world-to-tile affine.
pub(crate) struct TileShapeImage<'grid> {
    grid: &'grid TileGrid,
    geometry: TileImageGeometry,
}

/// Point images need no late source-field work and can retain rational positions.
enum TileImageGeometry {
    Upward(Shape),
    DownwardPoints(Vec<[ExactRational; 2]>),
}

impl<'grid> TileShapeImage<'grid> {
    /// Wrap an image after all actual XY and eligible original-Z work completes.
    pub(super) const fn from_upward(grid: &'grid TileGrid, shape: Shape) -> Self {
        Self {
            grid,
            geometry: TileImageGeometry::Upward(shape),
        }
    }

    /// Perform pixel routing and clipping in this image's declared tile frame.
    ///
    /// Buffer and generated-grid collapse diagnostics use continuous tile units.
    /// The source-to-tile affine has already run and is not repeated here.
    pub(crate) fn prepare(
        &self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<(Option<Shape>, bool)> {
        match &self.geometry {
            TileImageGeometry::Upward(shape) => {
                self.grid
                    .publication_grid()
                    .prepare_shape(shape, buffer, clip, track_collapse)
            },
            TileImageGeometry::DownwardPoints(points) => Ok(self
                .grid
                .prepare_point_paths(
                    points,
                    buffer,
                    clip,
                    &mut crate::geometry::ExpansionBudget::new("MVT", "buffer"),
                )?
                .rows
                .pop()
                .expect("one completed point image has one recipient")),
        }
    }

    /// Drop ancillary output axes only after actual original-field execution.
    pub(crate) fn force_2d(self) -> Result<Self> {
        Ok(Self {
            grid: self.grid,
            geometry: match self.geometry {
                TileImageGeometry::Upward(shape) => TileImageGeometry::Upward(shape.force_2d()?),
                TileImageGeometry::DownwardPoints(points) => {
                    TileImageGeometry::DownwardPoints(points)
                },
            },
        })
    }

    /// Apply a geometry-only policy in the explicitly named upward tile frame.
    ///
    /// The result retains its frame token. This is for primitive/dimension
    /// filtering after native execution, never original-source construction.
    pub(crate) fn map_upward(self, map: impl FnOnce(Shape) -> Shape) -> Result<Self> {
        let grid = self.grid;
        Ok(Self::from_upward(grid, map(self.into_upward_shape()?)))
    }

    /// Move publication geometry to a joint grid pass using the unit-grid adapter.
    ///
    /// Explicit scalar extraction can fail for off-screen rational points.
    /// Ordinary point rendering uses `prepare`, which clips before narrowing.
    pub(crate) fn into_upward_shape(self) -> Result<Shape> {
        match self.geometry {
            TileImageGeometry::Upward(shape) => Ok(shape),
            TileImageGeometry::DownwardPoints(points) => Shape::narrow_points(
                crate::geometry::CoordinateAxes::XY,
                points
                    .into_iter()
                    .map(|point| publication_point(&point))
                    .collect::<Result<_>>()?,
            ),
        }
    }
}

/// A tile affine and the actual source operation borrowed for one held pass.
///
/// This view neither acquires another executor nor qualifies source-domain,
/// interval, or field correspondence. Its borrow cannot survive the enclosing
/// coordinate request. Complete XY and original-Z work before that request's
/// final reader guard, staging effects until the guard succeeds.
#[derive(Clone, Copy)]
pub(crate) struct TileSampling<'map, 'request> {
    execution: CoordinateSampling<'map, 'request>,
    grid: &'map TileGrid,
}

impl<'map, 'request> TileSampling<'map, 'request> {
    /// The same continuous tile frame used by this sampler and its final router.
    #[cfg(test)]
    pub(super) const fn grid(self) -> &'map TileGrid {
        self.grid
    }

    /// Same actual request for geometry, fields and native stage inspection.
    pub(super) const fn coordinate_request(self) -> &'map SpaceCoordinateRequest<'request> {
        self.execution.coordinate_request()
    }

    /// Bind the caller's tile affine to the actual operation already held.
    #[cfg(test)]
    pub(crate) const fn new(
        coordinates: &'map SpaceCoordinateRequest<'request>,
        grid: &'map TileGrid,
    ) -> Self {
        Self {
            execution: CoordinateSampling::Native(coordinates),
            grid,
        }
    }

    /// Borrow a prepared relation and derive field execution from its SAME owner.
    #[cfg(test)]
    pub(crate) const fn from_affine(
        affine: &'map FixedCoordinateAffine<'map, 'request>,
        grid: &'map TileGrid,
    ) -> Self {
        Self {
            execution: CoordinateSampling::Affine(affine),
            grid,
        }
    }

    /// Execute an original sample and return continuous downward-positive tile XY.
    ///
    /// A present physical Z is passed to the actual executor; absent height is
    /// never invented. M does not participate in coordinate execution.
    #[cfg(test)]
    pub(crate) fn sample(self, source: Point) -> Result<[ExactRational; 2]> {
        self.sample_exact(
            &[
                ExactRational::from_f64(source.x),
                ExactRational::from_f64(source.y),
            ],
            ZOrdinate(source.z()),
        )
    }

    /// Preserve available Cartesian construction through the actual tile affine.
    ///
    /// Even an identity executes native admission on the nearest source spelling.
    /// Its observation does not replace the exact geometry. A prepared whole
    /// fixed-affine operation preserves its rational target lineage. Applicable
    /// raw nonlinear output retains its complete affine finalization; neither
    /// that arithmetic nor raw spacing certifies the nonlinear kernel's error.
    /// Unavailable raw conditioning uses the same ordinary native observation,
    /// and inexact source input retains its ordinary narrowing limitation.
    /// `z` is the sample's actual physical height, independent of ancillary field
    /// contributor evaluation.
    pub(crate) fn sample_exact(
        self,
        source: &[ExactRational; 2],
        z: ZOrdinate,
    ) -> Result<[ExactRational; 2]> {
        let [x, y] = self.execution.sample_exact(source, z)?;
        self.grid.position_exact(&x, &y)
    }

    /// Bound one-sided source placement in continuous downward-positive tile units.
    ///
    /// The ordered SOURCE box comes from the supplying sampler. Whole-affine
    /// extrema and the tile affine compose before any absolute scalar narrowing.
    /// None remains PositionLimited; this executes no synthetic source records
    /// and supplies no domain, continuity, side or original-field authority.
    pub(super) fn positioning_error_squared(
        self,
        observed: &[ExactRational; 2],
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<ExactRational>> {
        let Some((first, last)) = self.exact_box_image(lower, upper)? else {
            return Ok(None);
        };
        super::positioning::box_error_squared(observed, &first, &last).map(Some)
    }

    /// Complete affine range in downward-positive tile units, when available.
    pub(super) fn exact_box_image(
        self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        let Some((lower, upper)) = self.execution.exact_box_image(lower, upper)? else {
            return Ok(None);
        };
        let mut first = self.grid.position_exact(&lower[0], &lower[1])?;
        let mut last = self.grid.position_exact(&upper[0], &upper[1])?;
        for (first, last) in first.iter_mut().zip(&mut last) {
            if first.try_cmp(last)?.is_gt() {
                std::mem::swap(first, last);
            }
        }
        Ok(Some((first, last)))
    }

    /// Borrow the same prepared Chart sheet used by this tile execution.
    pub(super) fn chart_fragment_preimage(
        self,
        tile: &[[ExactRational; 2]; 2],
    ) -> Result<Option<([[ExactRational; 2]; 2], bool)>> {
        let CoordinateSampling::Affine(affine) = self.execution else {
            return Ok(None);
        };
        let [a, b] = tile
            .each_ref()
            .map(|point| self.grid.target_xy_exact(point));
        affine.chart_fragment_preimage(&[a?, b?])
    }

    /// Preserve the actual evaluation's working floor for rational refinement.
    #[cfg(test)]
    pub(super) fn sample_position(
        self,
        source: &[ExactRational; 2],
        z: ZOrdinate,
    ) -> Result<TilePosition> {
        self.position(self.execution.sample_coordinate(source, z)?)
    }

    /// Observe admitted continuum geometry without supplying an original Z lane.
    ///
    /// Identity XY does not require a synthesized physical height. Actual source
    /// records and final original-Z execution retain their separate admission.
    pub(super) fn sample_geometry_position(
        self,
        source: &[ExactRational; 2],
    ) -> Result<TilePosition> {
        self.position(self.execution.sample_geometry_coordinate(source)?)
    }

    /// Frame one actual observation without executing the coordinate owner again.
    fn position(self, sample: CoordinateSample) -> Result<TilePosition> {
        sample.in_frame(
            |xy| self.grid.position_exact(&xy[0], &xy[1]),
            |spacing| self.grid.transport_spacing(&spacing),
        )
    }

    /// Execute one eligible original Z before contributor aggregation or discard.
    ///
    /// `source` is its original geometric location, not a tile or mapped point.
    /// Calling this view does not grant a numerical source parameter endpoint
    /// preference or a field inverse certificate.
    pub(crate) fn sample_z(self, source: Point, z: f64) -> Result<f64> {
        self.execution.coordinate_request().map_sample_z(source, z)
    }

    /// Native Cartesian publication point, preserving source orientation.
    #[cfg(test)]
    pub(super) fn publication_point(self, source: Point) -> Result<Point> {
        publication_point(&self.sample(source)?)
    }

    /// Publish continuum geometry in upward-positive native tile coordinates.
    ///
    /// The geometry observation supplies no original Z lane. Downward-positive
    /// rational tile consumers retain `sample_geometry_position` directly.
    pub(super) fn publication_geometry_point(self, source: &[ExactRational; 2]) -> Result<Point> {
        let position = self.sample_geometry_position(source)?;
        publication_point(position.tile_coordinates())
    }

    /// Map one admitted original point record, including its actual Z before loss.
    pub(super) fn publication_record(self, source: Point) -> Result<Point> {
        let [x, y] = self.sample_exact(
            &[
                ExactRational::from_f64(source.x),
                ExactRational::from_f64(source.y),
            ],
            ZOrdinate(source.z()),
        )?;
        let z = source.z().map(|z| self.sample_z(source, z)).transpose()?;
        Ok(Point::new_raw_axes(
            x.round()?,
            -y.round()?,
            ZOrdinate(z),
            MOrdinate(source.m()),
        ))
    }
}

/// Narrow only after the tile affine, with upward-positive native Cartesian Y.
fn publication_point([x, y]: &[ExactRational; 2]) -> Result<Point> {
    Ok(Point::new_raw_xy(x.round()?, -y.round()?))
}

#[cfg(test)]
mod tests {
    use super::super::cartesian::CartesianEvaluation;
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::GeometryErrorKind;
    use crate::geometry::space::{GeometryModel, Space};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn whole_tile_line_requires_both_literal_windows() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation = super::super::SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let grid = TileGrid::custom([0.0, 0.0, 8.0, 8.0], 64).unwrap();
        let left = Bounds::new_raw(0.0, 0.0, 8.0, 8.0);
        let right = Bounds::new_raw(8.0, 0.0, 16.0, 8.0);
        let tile = operation.for_tile_grid(
            &grid,
            super::super::RequestedImage::Bounded(vec![left].into_boxed_slice()),
        );
        let fits = |wkt, window| {
            let shape = crate::io::parse_wkt(wkt).unwrap();
            tile.owner.contains_literal_tile_lines(&shape, &[window])
        };
        assert!(fits("LINESTRING(1 1,7 7,1 7,7 1)", left));
        assert!(!fits("LINESTRING(1 1,8 7,7 1)", left));
        assert!(!fits("LINESTRING(1 1,7 7)", right));
        assert!(!fits("LINESTRING(9 1,15 7)", right));
        assert!(!fits("LINESTRING M(1 1 4,7 7 9)", left));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn retained_feature_conditions_source_events_before_tile_publication() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation = super::super::SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "LINESTRING ZM(1000000000000000 -2000000000000000 7 3,\
             1000000000000001 1000000000000000 11 5)",
        )
        .unwrap();
        let source = operation.retain_source(&input).unwrap();
        let grid = TileGrid::custom([1e15, -1.0, 1e15 + 1.0, 1.0], 256).unwrap();
        let window = Bounds::new_raw(1e15, -1.0, 1e15 + 1.0, 1.0);
        let tile = operation.for_tile_grid(
            &grid,
            super::super::RequestedImage::Bounded(vec![window].into_boxed_slice()),
        );
        let image = tile
            .transform_retained_with_budget(
                &input,
                &source,
                Some(&[window]),
                source.invocation_budget(),
            )
            .unwrap()
            .map_upward(|shape| {
                shape.for_each_point(|point| {
                    assert!(
                        point.z().is_some() && point.m().is_some(),
                        "the retained original fields execute before pixel-axis loss"
                    );
                });
                shape
            })
            .unwrap();
        let (output, collapsed) = image
            .force_2d()
            .unwrap()
            .prepare(&ExactRational::zero(), true, true)
            .unwrap();
        assert!(!collapsed);
        let Some(Shape::LineString(line)) = output else {
            panic!("the constructed source event survives the real retained feature path")
        };
        assert_eq!(
            line.iter()
                .map(|point| [point.x, point.y])
                .collect::<Vec<_>>(),
            [[171.0, 256.0], [171.0, 0.0]]
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn completed_point_image_clips_before_scalar_tile_publication() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
        let operation = super::super::SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("MULTIPOINT Z((0 0 11),(1 0 1e308))").unwrap();
        let image = operation.complete_point_image(&input).unwrap();
        let grid = TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap();
        let (output, collapsed) = image
            .tile_image(&grid)
            .unwrap()
            .prepare(&ExactRational::zero(), true, true)
            .unwrap();
        assert!(!collapsed);
        let Some(Shape::Point(point)) = output else {
            panic!("the completed point owner clips its offscreen rational before narrowing")
        };
        assert_eq!([point.x, point.y], [0.0, 128.0]);
        assert_eq!(point.axes, crate::geometry::CoordinateAxes::XY);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn retained_lines_keep_original_fields_before_shared_pixel_routing() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation = super::super::SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input =
            crate::io::parse_wkt("MULTILINESTRING Z((0 0 0,4 0 8),(2 0.4 11,2 2 13))").unwrap();
        let source = operation.retain_source(&input).unwrap();
        let grid = TileGrid::custom([0.0, -1.0, 4.0, 3.0], 4).unwrap();
        let tile = operation.for_tile_grid(&grid, super::super::RequestedImage::Whole);
        let image = tile
            .transform_retained_with_budget(&input, &source, None, source.invocation_budget())
            .unwrap()
            .map_upward(|shape| {
                let Shape::MultiLineString(lines) = &shape else {
                    panic!("both original line recipients retain their native fields")
                };
                assert_eq!(lines.len(), 2);
                for (line, range) in lines.iter().zip([0.0..=8.0, 11.0..=13.0]) {
                    assert!(
                        line.iter()
                            .all(|point| point.z().is_some_and(|z| range.contains(&z))),
                        "sharing the later pixel cannot authorize another original's fields"
                    );
                }
                shape
            })
            .unwrap();
        let (output, collapsed) = image
            .force_2d()
            .unwrap()
            .prepare(&ExactRational::zero(), true, false)
            .unwrap();
        assert!(!collapsed);
        let Some(Shape::MultiLineString(lines)) = output else {
            panic!("both original lines survive one common pixel routing")
        };
        assert_eq!(
            lines
                .iter()
                .map(|line| line
                    .iter()
                    .map(|point| [point.x, point.y])
                    .collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            [vec![[0.0, 3.0], [2.0, 3.0], [4.0, 3.0]], vec![
                [2.0, 3.0],
                [2.0, 1.0]
            ]]
        );
    }

    #[rstest::rstest]
    #[case::line(
        "POLYGON Z((0 0 7,1 0 7,1 1 7,0 0 7))",
        crate::geometry::GeometryKind::LineString
    )]
    #[case::point(
        "POLYGON Z((0 0 7,1 0 7,0 1 7,0 0 7))",
        crate::geometry::GeometryKind::Point
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn retained_polygon_window_residuals_keep_their_own_original_fields(
        #[case] input: &str,
        #[case] expected: crate::geometry::GeometryKind,
    ) {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation = super::super::SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(input).unwrap();
        let source = operation.retain_source(&input).unwrap();
        let window = Bounds::new_raw(1.0, 0.0, 2.0, 1.0);
        let grid = TileGrid::custom([1.0, 0.0, 2.0, 1.0], 64).unwrap();
        let tile = operation.for_tile_grid(
            &grid,
            super::super::RequestedImage::Bounded(vec![window].into_boxed_slice()),
        );
        let image = tile
            .transform_retained_with_budget(
                &input,
                &source,
                Some(&[window]),
                source.invocation_budget(),
            )
            .unwrap()
            .into_upward_shape()
            .unwrap();
        assert_eq!(crate::geometry::GeometryKind::of(&image), expected);
        assert!(!image.is_empty());
        image.for_each_point(|point| {
            assert_eq!(
                point.x, 0.0,
                "the genuine boundary contact lies on the tile's left edge"
            );
            assert_eq!(
                point.z(),
                Some(7.0),
                "residual geometry retains the polygon's source-scoped field input"
            );
        });
    }

    #[rstest::rstest]
    #[case::identity("EPSG:3857", "EPSG:3857", 1.0)]
    #[case::fixed_units(
        "+proj=eqc +R=6371000 +units=ft +type=crs",
        "+proj=eqc +R=6371000 +units=m +type=crs",
        0.3048
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn source_positioning_bounds_condition_before_absolute_narrowing(
        #[case] source_crs: &'static str,
        #[case] target_crs: &'static str,
        #[case] factor: f64,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static(source_crs)));
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let origin = 1e15;
        operation
            .with_request(|coordinates| {
                let prepared = PreparedCoordinateSampling::new(
                    coordinates,
                    Some(Bounds::new_raw(origin, -1.0, origin + 1.0, 1.0)),
                )?;
                assert_eq!(
                    matches!(prepared, PreparedCoordinateSampling::Affine(_)),
                    !coordinates.is_coordinate_identity(),
                );
                let native = coordinates.map_sample_xy(Point::new_raw_xy(origin, 0.0))?;
                let grid = TileGrid::custom([native.x, -1.0, native.x + 1.0, 1.0], 256)?;
                let sampling = prepared.tile(&grid);
                let center = ExactRational::from_f64(origin).try_add(
                    &ExactRational::from_f64(2.0).try_quotient(&ExactRational::from_f64(3.0))?,
                )?;
                let radius = ExactRational::from_f64(1.0 / 65536.0);
                let lower = [center.try_subtract(&radius)?, ExactRational::zero()];
                let upper = [center.try_add(&radius)?, ExactRational::zero()];
                assert_eq!(lower[0].round()?, upper[0].round()?);
                let observed =
                    sampling.sample_geometry_position(&[center, ExactRational::zero()])?;
                let error = sampling
                    .positioning_error_squared(observed.tile_coordinates(), &lower, &upper)?
                    .expect("identity and the actual whole unit map preserve exact bounds");
                let tile_radius = radius
                    .try_product(&ExactRational::from_f64(factor))?
                    .try_product(&ExactRational::from_f64(256.0))?;
                assert_eq!(error, tile_radius.try_product(&tile_radius)?);
                assert!(
                    !super::super::positioning::PositioningQuality::Enclosed(error)
                        .position_limited(0.1)?,
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn literal_chart_point_placement_does_not_certify_a_chart_range() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let target = Space::planar(frame);
        let operation =
            SpaceCoordinateTransform::new(&source, target.clone(), TransformOptions::default())
                .unwrap();
        let grid = TileGrid::custom([-180.0, -90.0, 180.0, 90.0], 256).unwrap();
        operation
            .with_request(|coordinates| {
                assert!(coordinates.is_coordinate_identity());
                let sampling = TileSampling::new(coordinates, &grid);
                let point = [ExactRational::from_f64(190.0), ExactRational::zero()];
                let observed = sampling.sample_geometry_position(&point)?;
                assert_eq!(
                    observed.tile_coordinates(),
                    &grid.position_exact(&point[0], &point[1])?
                );
                let alias = [ExactRational::from_f64(-170.0), ExactRational::zero()];
                let alias = sampling.sample_geometry_position(&alias)?;
                assert_ne!(observed.tile_coordinates(), alias.tile_coordinates());
                // An actual point observation is not a complete Chart range or
                // authority to choose a bank for its source enclosure.
                assert!(
                    sampling
                        .positioning_error_squared(observed.tile_coordinates(), &point, &point)?
                        .is_none()
                );
                for (low, high) in [
                    ([0.0, 0.0], [10.0, 10.0]),
                    ([170.0, 0.0], [190.0, 10.0]),
                    ([190.0, 0.0], [200.0, 10.0]),
                ] {
                    assert!(
                        sampling
                            .exact_box_image(
                                &low.map(ExactRational::from_f64),
                                &high.map(ExactRational::from_f64)
                            )?
                            .is_none()
                    );
                }
                Ok(())
            })
            .unwrap();

        // The complete point path used by tile publication executes and routes
        // the original record, independently of optional curve certificates.
        let transform = super::super::SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        for (longitude, expected_x) in [(190.0, 263.0), (-170.0, 7.0)] {
            let image = transform
                .complete_point_image(&Shape::Point(Point::new_raw_xy(longitude, 0.0)))
                .unwrap();
            let (output, collapsed) = image
                .tile_image(&grid)
                .unwrap()
                .prepare(&ExactRational::zero(), false, false)
                .unwrap();
            assert!(!collapsed);
            let Some(Shape::Point(point)) = output else {
                panic!("the point survives tile publication")
            };
            assert_eq!([point.x, point.y], [expected_x, 128.0]);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn geographic_web_mercator_does_not_lend_a_literal_identity_range() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|coordinates| {
                assert!(!coordinates.is_coordinate_identity());
                assert!(coordinates.is_raw_web_mercator_forward());
                assert!(matches!(
                    coordinates.source_coordinate_sheet(),
                    crate::crs::SourceCoordinateSheet::Geographic(_)
                ));
                let grid = TileGrid::custom(
                    [-20_000_000.0, -20_000_000.0, 20_000_000.0, 20_000_000.0],
                    256,
                )?;
                let sampling = TileSampling::new(coordinates, &grid);
                let source = [ExactRational::from_f64(190.0), ExactRational::zero()];
                assert!(sampling.exact_box_image(&source, &source)?.is_none());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn prepared_whole_affine_reaches_tile_before_absolute_publication() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=ft +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let origin = 1e15;
        operation
            .with_request(|coordinates| {
                assert!(!coordinates.is_coordinate_identity());
                let native = coordinates.map_sample_xy(Point::new_raw_xy(origin, 0.0))?;
                let grid = TileGrid::custom([native.x, -1.0, native.x + 4.0, 1.0], 256)?;
                let affine = coordinates
                    .fixed_affine_coordinates(Bounds::new_raw(origin, 0.0, origin + 1.0, 1.0))?
                    .expect("the whole actual operation changes projected units");
                let sampling = TileSampling::from_affine(&affine, &grid);
                let fraction =
                    ExactRational::from_f64(2.0).try_quotient(&ExactRational::from_f64(3.0))?;
                let first = [ExactRational::from_f64(origin), ExactRational::zero()];
                let last = [first[0].try_add(&fraction)?, first[1].clone()];
                let a = sampling.sample_exact(&first, ZOrdinate(None))?;
                let b = sampling.sample_exact(&last, ZOrdinate(None))?;
                // Four international feet cover256pixels: recover metres from
                // the small tile displacement, independently of the origin.
                let metres = b[0].try_subtract(&a[0])?.round()? / 64.0 * 0.3048;
                approx::assert_abs_diff_eq!(metres, 2.0 / 3.0, epsilon = 16.0 * f64::EPSILON);
                let direct = TileSampling::new(coordinates, &grid);
                let a = direct.sample_exact(&first, ZOrdinate(None))?;
                let b = direct.sample_exact(&last, ZOrdinate(None))?;
                let premature = b[0].try_subtract(&a[0])?.round()? / 64.0 * 0.3048;
                assert!((premature - 2.0 / 3.0).abs() > 0.01);
                let outside = Point::new_raw_xy(origin + 2.0, 0.0);
                assert_eq!(sampling.sample(outside)?, direct.sample(outside)?);
                assert_eq!(sampling.sample_z(outside, 7.0)?, 7.0);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn rational_estimator_reaches_target_clipping_before_scalar_tile_coordinates() {
        use crate::geometry::segments::interpolation::interpolate_rational_segment;

        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=km +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let grid = TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap();
        operation
            .with_request(|held| {
                let prepared = PreparedCoordinateSampling::new(
                    held,
                    Some(Bounds::new_raw(-1.0, 0.0, 1.0, 0.0)),
                )?;
                let sampling = prepared.tile(&grid);
                let source = [[ExactRational::from_f64(-1.0), ExactRational::zero()], [
                    ExactRational::one(),
                    ExactRational::zero(),
                ]];
                let image = approximate_tile_interval([0.0, 1.0], 0.1, 64, |parameter| {
                    let source =
                        interpolate_rational_segment(&source, &ExactRational::from_f64(parameter))?;
                    sampling.sample_position(&source, ZOrdinate(None))
                })?;
                assert!(!image.image.plateau);
                assert!(!image.narrowed_source);
                assert!(!image.resolution_limited);
                for endpoint in [
                    image.image.samples.first().unwrap(),
                    image.image.samples.last().unwrap(),
                ] {
                    endpoint.point.xy[0].round().unwrap_err();
                }
                let paths = image
                    .image
                    .samples
                    .into_iter()
                    .map(|sample| sample.point.xy)
                    .collect();
                let routed =
                    grid.prepare_line_paths(vec![paths], &ExactRational::zero(), true, true)?;
                let (Some(Shape::LineString(line)), collapsed) = &routed.rows[0] else {
                    panic!("the rational source image has finite clipped line support");
                };
                assert!(!collapsed);
                assert_eq!(
                    line.iter()
                        .map(|point| [point.x, point.y])
                        .collect::<Vec<_>>(),
                    [[0.0, 128.0], [256.0, 128.0]],
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn complete_point_index_and_tile_use_the_same_affine_image() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=ft +type=crs",
        )));
        let prepared = super::super::SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let origin = 1e15;
        let points = [
            Point::new_raw_xy(origin, 0.0),
            Point::new_raw_xy(origin + 0.25, 0.0),
        ];
        let input =
            Shape::narrow_points(crate::geometry::CoordinateAxes::XY, points.to_vec()).unwrap();
        let image = prepared.complete_point_image(&input).unwrap();
        let mut bounds = Vec::new();
        image
            .visit_bounds(|value| bounds.push(value.expect("this image is finite")))
            .unwrap();
        assert_eq!(bounds.len(), 2);
        prepared
            .coordinates
            .with_request(|coordinates| {
                let base = coordinates.map_sample_xy(Point::new_raw_xy(origin, 0.0))?;
                let grid = TileGrid::custom([base.x, -1.0, base.x + 4.0, 1.0], 256)?;
                let affine = coordinates
                    .fixed_affine_coordinates(Bounds::new_raw(origin, 0.0, origin + 1.0, 1.0))?
                    .unwrap();
                let Shape::MultiPoint(actual) = image.tile_image(&grid)?.into_upward_shape()?
                else {
                    panic!("the complete point image retains both target points");
                };
                let mut largest_early_error = 0.0_f64;
                for ((point, bounds), actual) in points.iter().zip(&bounds).zip(actual.iter()) {
                    let target = affine
                        .sample_exact(
                            &[ExactRational::from_f64(point.x), ExactRational::zero()],
                            ZOrdinate(None),
                        )?
                        .unwrap();
                    assert!(
                        target[0]
                            .try_cmp(&ExactRational::from_f64(bounds.minx()))?
                            .is_ge()
                    );
                    assert!(
                        target[0]
                            .try_cmp(&ExactRational::from_f64(bounds.maxx()))?
                            .is_le()
                    );
                    let expected = grid.position_exact(&target[0], &target[1])?;
                    assert_eq!(actual.x, expected[0].round()?);
                    assert_eq!(actual.y, -expected[1].round()?);
                    let early = TileSampling::new(coordinates, &grid).sample(*point)?;
                    largest_early_error =
                        largest_early_error.max((actual.x - early[0].round()?).abs());
                }
                // Quarter-metre separation is not a multiple of the native
                // half-foot spacing here, so both early coordinates cannot fit.
                assert!(largest_early_error > 1.0);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS admission through PROJ FFI")]
    fn completed_multipoint_clips_rationals_before_scalar_tile_publication() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=km +type=crs",
        )));
        let prepared = super::super::SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("MULTIPOINT ZM((1 0 3 30),(0 0 7 70))").unwrap();
        let image = prepared.complete_point_image(&input).unwrap();
        let grid = TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap();
        // The zero point keeps this whole logical row in a point-image index.
        // Its off-screen sibling must not force scalar tile publication first.
        let (shape, collapsed) = image
            .tile_image(&grid)
            .unwrap()
            .prepare(&ExactRational::zero(), true, true)
            .unwrap();
        let Some(Shape::Point(point)) = shape else {
            panic!("the completed point image retains its visible original point");
        };
        assert_eq!([point.x, point.y], [0.0, 128.0]);
        assert!(!collapsed);
        assert_eq!(point.axes, crate::geometry::CoordinateAxes::XY);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS admission through PROJ FFI")]
    fn geographic_tile_frame_controls_error_in_grid_coordinates() {
        let frame = Frame::Crs(crs_arc_static("EPSG:4326"));
        let source = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let grid = TileGrid::custom([-16.0, -4.0, 16.0, 4.0], 16).unwrap();
        let prepared = super::super::SpaceShapeTransform::new(
            &source,
            Space::planar(frame),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let transform = prepared.for_tile_grid(&grid, super::super::RequestedImage::Whole);
        let precision = transform.owner.precision().unwrap();
        assert_eq!(precision.tolerance(), 0.1);
        transform
            .owner
            .coordinates
            .with_request(|coordinates| {
                let sampling = TileSampling::new(coordinates, &grid);
                assert_eq!(
                    precision.distance(
                        sampling.publication_point(Point::new_raw_xy(0.0, 0.0))?,
                        sampling.publication_point(Point::new_raw_xy(0.0, 1.0))?,
                    ),
                    2.0,
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn typed_retained_window_image_applies_the_affine_once() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let prepared = super::super::SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "LINESTRING ZM(1000000000000000 -2000000000000000 0 0,\
             1000000000000001 1000000000000000 3 30)",
        )
        .unwrap();
        let retained = prepared.retain_source(&input).unwrap();
        let origin = 1e15;
        let grid = TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 256).unwrap();
        let transform = prepared.for_tile_grid(&grid, super::super::RequestedImage::Whole);
        let image = transform
            .transform_retained(
                &input,
                &retained,
                Some(&[crate::geometry::Bounds::new_raw(
                    origin,
                    0.0,
                    origin + 1.0,
                    1.0,
                )]),
            )
            .unwrap();
        let (pixels, collapsed) = image
            .force_2d()
            .unwrap()
            .prepare(&ExactRational::zero(), true, true)
            .unwrap();
        assert!(!collapsed);
        let Some(Shape::LineString(line)) = pixels else {
            panic!("the original source interval survives in the typed tile image");
        };
        assert!(
            line.iter()
                .all(|point| crate::geometry::same_topological_coordinate(point.x, 171.0))
        );
        let ends = [
            line.as_coords().point_at(0),
            line.as_coords().point_at(line.len().wrapping_sub(1)),
        ];
        let mut y = ends.map(|point| point.y);
        y.sort_unstable_by(f64::total_cmp);
        assert_eq!(y, [0.0, 128.0]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn nonlinear_raw_finalization_reaches_tile_before_false_origin_narrowing() {
        let source = Space::planar(Frame::Crs(crs_arc_static("+proj=longlat +R=1 +type=crs")));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +lat_0=0 +lon_0=0 +R=1 +x_0=1e20 +units=m +type=crs",
        )));
        let operation = super::super::SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let origin = 1e20_f64;
        // One binary64 step here is 16,384 metres; 2^16 pixels give four
        // pixels per metre. The equatorial raw abscissa is tan(45°) = 1.
        let grid = TileGrid::custom([origin, -2.0, origin.next_up(), 2.0], 1 << 16).unwrap();
        let snapshot = operation
            .complete_point_image(&Shape::Point(Point::new_raw_xy(45.0, 0.0)))
            .unwrap();
        let Shape::Point(captured) = snapshot
            .tile_image(&grid)
            .unwrap()
            .into_upward_shape()
            .unwrap()
        else {
            panic!("the completed raw point image retains one point");
        };
        approx::assert_abs_diff_eq!(captured.x, 4.0, epsilon = 0.1);
        assert_eq!(captured.y, -32768.0);
        let mut bounds = Vec::new();
        snapshot
            .visit_bounds(|value| bounds.push(value.unwrap()))
            .unwrap();
        assert_eq!(bounds.len(), 1);
        assert!(bounds[0].maxx() > origin);
        operation
            .coordinates
            .with_request(|coordinates| {
                let point = Point::new_raw_xy(45.0, 0.0);
                let ordinary = coordinates.map_sample_xy(point)?;
                assert_eq!(ordinary.x, origin);
                let early = grid.position_exact(
                    &ExactRational::from_f64(ordinary.x),
                    &ExactRational::from_f64(ordinary.y),
                )?;
                assert!(early[0].is_zero());
                let sampling = TileSampling::new(coordinates, &grid);
                let image = sampling.sample(point)?;
                // This bound distinguishes a lost four-pixel offset; it is
                // the tile's positional allowance, not a raw-kernel certificate.
                approx::assert_abs_diff_eq!(image[0].round()?, 4.0, epsilon = 0.1);
                assert_eq!(image[1].round()?, 32768.0);
                let inexact = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                let estimate = approximate_tile_interval([0.0, 1.0], 0.1, 64, |_| {
                    sampling
                        .sample_position(&[inexact.clone(), ExactRational::zero()], ZOrdinate(None))
                })?;
                assert!(estimate.narrowed_source);
                assert!(estimate.image.samples.iter().all(|sample| matches!(
                    &sample.point.evaluation,
                    CartesianEvaluation::Native {
                        narrowed_source: true,
                        ..
                    },
                )));
                let error = sampling.sample(Point::new_raw_xy(180.0, 0.0)).unwrap_err();
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
                ));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn nonlinear_tile_sampling_keeps_actual_execution_and_domain_errors() {
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let grid = TileGrid::custom([0.0, 0.0, 200_000.0, 200_000.0], 256).unwrap();
        operation
            .with_request(|coordinates| {
                assert!(!coordinates.is_coordinate_identity());
                let sampling = TileSampling::new(coordinates, &grid);
                let point = sampling.sample_exact(
                    &[ExactRational::one(), ExactRational::one()],
                    ZOrdinate(None),
                )?;
                // One geographic degree projects to roughly111km. Directly
                // feeding degree coordinates to this metre grid fails both.
                assert!((140.0..145.0).contains(&point[0].round()?));
                assert!((110.0..115.0).contains(&point[1].round()?));
                assert_eq!(point, sampling.sample(Point::new_raw_xy(1.0, 1.0))?);
                let error = sampling
                    .sample_exact(
                        &[ExactRational::one(), ExactRational::from_f64(90.0)],
                        ZOrdinate(None),
                    )
                    .unwrap_err();
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
                ));
                Ok(())
            })
            .unwrap();
    }
}
