//! Immutable original geometry and canonical support for repeated tile requests.
//!
//! Rows retain their admitted storage and source Space. Canonical construction
//! runs once per original continuum scope. Tile requests borrow those sources,
//! keeping target approximation, query scratch and field evaluation local.

use std::borrow::Cow;
use std::cell::OnceCell;

use pyo3::PyResult;

use crate::Space;
use crate::crs::TransformOptions;
use crate::crs::frame::optional_crs_labels_operationally_equal;
use crate::error::BatchError;
use crate::geometry::space::GeometryModel;
use crate::geometry::storage::{ArrayRows, LogicalRow};
use crate::geometry::{
    Bounds, Component, Dimension, ExactDyadic, ExactRational, ExpansionBudget, GeometryKind,
    RetainedShapeSource, Shape, SourceEnvelope, SpaceShapeTransform, TileGrid, ceil_exact,
    floor_exact,
};
use crate::py::crs::drain_accuracy_warning;

/// Preserve global logical-row identity across independently framed batches.
pub(crate) fn source_row_offset(offset: usize, additional: usize) -> crate::error::Result<usize> {
    offset
        .checked_add(additional)
        .ok_or_else(|| crate::error::ResourceError::SizeOverflow.into())
}

const XYZ_HALF_WORLD: f64 = std::f64::consts::PI * crate::crs::WEB_MERCATOR_RADIUS;

/// The projected index is periodic only for complete XYZ-compatible target spaces.
fn projected_half_period(target: &Space) -> crate::error::Result<Option<f64>> {
    let compatible = target.epoch().is_none()
        && optional_crs_labels_operationally_equal(target.crs_str(), Some("EPSG:3857"))?;
    Ok(compatible.then_some(XYZ_HALF_WORLD))
}

/// Candidate-query coordinates of the actual source-to-target operation.
enum IndexKind {
    Literal,
    RawMercator { geographic: bool },
    Target,
}

/// One original row and its reusable conservative coordinate enclosure.
struct OriginalRow {
    /// Unchanged row sharing its admitted coordinate owners.
    shape: Shape,
    source: RetainedShapeSource,
    /// Source-coordinate bounds for known preimage windows. Target-only
    /// nominations leave these absent; empty support never enters the index.
    bounds: Option<Vec<Bounds>>,
}

/// Original continuum support and complete prepared images have distinct
/// lifetimes. A point image is the same immutable value indexed and rendered;
/// empty support needs no coordinate execution under any resource configuration.
enum SnapshotRow {
    Original(OriginalRow),
    Image(crate::geometry::CompletePointImage),
}

/// Native row snapshot, independent of Python properties and tile policy.
pub(super) struct SourceSnapshot {
    /// Logical-row alignment, including actual missing rows. Original point
    /// storage is released after a complete mapped point image replaces it.
    rows: Vec<Option<SnapshotRow>>,
    geometry: SpaceShapeTransform,
    index_kind: IndexKind,
    index: super::index::SourceIndex,
    unbounded: Vec<usize>,
}

impl SourceSnapshot {
    /// Capture original storage and construct its source support exactly once.
    ///
    /// Continuum support is not globally projected, so selected spherical
    /// poles do not prevent later bounded Mercator requests. Complete point
    /// support can be mapped directly when its target index needs an image.
    /// `row_offset` labels capture errors in the enclosing input stream; index
    /// entries remain local to this reusable snapshot.
    pub(super) fn new(
        rows: &ArrayRows,
        frame: &Space,
        target: Space,
        row_offset: usize,
    ) -> PyResult<Self> {
        source_row_offset(row_offset, rows.len())?;
        let source =
            SpaceShapeTransform::new(frame, target, TransformOptions::default(), None, false)
                .map_err(BatchError::Batch)?;
        let index_kind = if source.has_literal_source_window() {
            IndexKind::Literal
        } else if source.has_mercator_window() {
            IndexKind::RawMercator {
                geographic: frame.model() != GeometryModel::Planar,
            }
        } else {
            IndexKind::Target
        };
        let half_period = match index_kind {
            IndexKind::RawMercator { .. } => Some(180.0),
            IndexKind::Literal | IndexKind::Target => projected_half_period(source.target())?,
        };
        let mut captured = Vec::with_capacity(rows.len());
        let mut entries = Vec::new();
        let mut unbounded = Vec::new();
        for row in rows.logical_rows() {
            captured.push(match row {
                LogicalRow::Missing { .. } => None,
                LogicalRow::Present { logical, row } => {
                    crate::check_detached_python_signals(logical)?;
                    Some(
                        row.with_shape(|shape| {
                            if shape.is_empty() {
                                return Ok(SnapshotRow::Image(
                                    crate::geometry::CompletePointImage::empty(GeometryKind::of(
                                        shape,
                                    )),
                                ));
                            }
                            if !matches!(index_kind, IndexKind::RawMercator { .. })
                                && matches!(shape, Shape::Point(_) | Shape::MultiPoint(_))
                            {
                                // Points have complete scale-independent support.
                                // Execute physical XYZ first, then retain only the
                                // permitted XY image for both index and rendering.
                                // Literal windows already use these same target
                                // units; preserve exact tile placement rather than
                                // narrowing a huge tile coordinate before wrapping.
                                let image = source.complete_point_image(shape)?;
                                let first_entry = entries.len();
                                let mut bounded = true;
                                image.visit_bounds(|bounds| match bounds {
                                    Some(bounds) => {
                                        entries.push((logical, rectangle_array(bounds)));
                                    },
                                    None => bounded = false,
                                })?;
                                if !bounded {
                                    entries.truncate(first_entry);
                                    unbounded.push(logical);
                                }
                                return Ok(SnapshotRow::Image(image));
                            }
                            let original = source.retain_source(shape)?;
                            let mut bounds = Vec::new();
                            if matches!(index_kind, IndexKind::Target) {
                                let mut target_bounds = Vec::new();
                                let mut bounded = true;
                                for envelope in original.candidate_envelopes(shape)? {
                                    let SourceEnvelope::Coordinates(bounds) = envelope else {
                                        bounded = false;
                                        break;
                                    };
                                    let Some(rectangles) = source.candidate_forward_bounds(bounds)
                                    else {
                                        bounded = false;
                                        break;
                                    };
                                    target_bounds.extend(rectangles);
                                }
                                if bounded {
                                    entries.extend(
                                        target_bounds
                                            .into_iter()
                                            .map(|rectangle| (logical, rectangle_array(rectangle))),
                                    );
                                } else {
                                    unbounded.push(logical);
                                }
                            } else {
                                let first_entry = entries.len();
                                for envelope in original.candidate_envelopes(shape)? {
                                    let rectangles = match envelope {
                                        SourceEnvelope::Unbounded => {
                                            unbounded.push(logical);
                                            entries.truncate(first_entry);
                                            bounds.clear();
                                            break;
                                        },
                                        SourceEnvelope::Coordinates(bounds) => vec![bounds],
                                        SourceEnvelope::NormalSphere(radians) => {
                                            angular_rectangles(radians)?
                                        },
                                    };
                                    for rectangle in rectangles {
                                        bounds.push(rectangle);
                                        entries.push((logical, rectangle_array(rectangle)));
                                    }
                                }
                            }
                            let bounds = if matches!(index_kind, IndexKind::Target)
                                || unbounded.last() == Some(&logical)
                            {
                                None
                            } else {
                                Some(bounds)
                            };
                            Ok::<_, crate::error::Error>(SnapshotRow::Original(OriginalRow {
                                shape: shape.clone(),
                                source: original,
                                bounds,
                            }))
                        })
                        .and_then(std::convert::identity)
                        .map_err(|error| BatchError::Row {
                            row: row_offset.wrapping_add(logical),
                            error,
                        })?,
                    )
                },
            });
        }
        Ok(Self {
            rows: captured,
            geometry: source,
            index_kind,
            index: super::index::SourceIndex::new(entries, half_period)?,
            unbounded,
        })
    }

    /// Original row count, including missing rows.
    pub(super) const fn len(&self) -> usize {
        self.rows.len()
    }

    /// Exact destination interpretation selected when the source was admitted.
    pub(super) const fn target(&self) -> &Space {
        self.geometry.target()
    }

    /// Construction-time diagnostics from exact point-image indexing.
    pub(super) fn execution(&self) -> Option<crate::crs::TransformExecution> {
        self.geometry.execution()
    }

    /// Conservative source nominations for target-plane work regions.
    pub(super) fn candidates(&self, regions: &[[f64; 4]], periodic: bool) -> PyResult<Vec<usize>> {
        let regions = regions.iter().copied();
        let selected = match self.index_kind {
            IndexKind::RawMercator { geographic } => self.index.candidates(
                regions.map(|bounds| {
                    rectangle_array(
                        self.geometry
                            .mercator_source_bounds(array_rectangle(bounds)),
                    )
                }),
                periodic || geographic,
                &self.unbounded,
            ),
            IndexKind::Literal | IndexKind::Target => {
                self.index.candidates(regions, periodic, &self.unbounded)
            },
        }?;
        Ok(selected)
    }

    /// Convert original rows with this tile's continuous grid-unit objective.
    ///
    /// The source-window producer supplies a restriction in the actual source
    /// sheet. It precedes coordinate execution and shares one per-row account
    /// across original members; no source constructor runs during this visit.
    /// `logical_rows` is the admitted global range for this complete snapshot;
    /// both publication and row errors use that identity. Callers admit Z/M
    /// removal before capture; it occurs after physical coordinate conversion.
    pub(super) fn visit_projected<'grid>(
        &self,
        logical_rows: std::ops::Range<usize>,
        grid: &'grid TileGrid,
        buffer: &ExactRational,
        periodic: bool,
        clip: bool,
        mut visit: impl FnMut(usize, crate::geometry::TileShapeImage<'grid>) -> PyResult<()>,
    ) -> PyResult<()> {
        debug_assert_eq!(logical_rows.len(), self.len());
        // A point-only snapshot can render even when its original operation's
        // resources have changed or disappeared since preparation.
        let transform = OnceCell::new();
        let target_windows = if clip {
            projection_regions(grid, buffer, periodic)?
        } else {
            Vec::new()
        };
        let (selected, base_windows): (_, Option<Cow<'_, [Bounds]>>) = if clip {
            match self.index_kind {
                IndexKind::RawMercator { geographic } => {
                    let windows = raw_mercator_windows(&self.geometry, &target_windows);
                    // Nominate on the original sheet first; the physical clip
                    // then restricts this same cover to its canonical bank.
                    let rows = self.index.candidates(
                        windows.iter().copied().map(rectangle_array),
                        periodic || geographic,
                        &self.unbounded,
                    )?;
                    (
                        Some(rows),
                        Some(Cow::Owned(merge_mercator_windows(windows, geographic))),
                    )
                },
                IndexKind::Literal | IndexKind::Target => {
                    let rows = self.index.candidates(
                        target_windows.iter().copied().map(rectangle_array),
                        periodic,
                        &self.unbounded,
                    )?;
                    let windows = matches!(self.index_kind, IndexKind::Literal)
                        .then(|| Cow::Borrowed(target_windows.as_slice()));
                    (Some(rows), windows)
                },
            }
        } else {
            (None, None)
        };
        // As in the CRS facade, completed execution warnings precede output
        // assembly failures. Coordinate-execution errors still return directly.
        let all_rows = selected.is_none().then_some(self.rows.as_slice());
        let nominated_rows = selected.into_iter().flatten().map(|logical| {
            let row = self
                .rows
                .get(logical)
                .expect("source nominations originate in this snapshot's rows");
            (logical, row)
        });
        let published = 'publish: {
            for (logical, row) in all_rows
                .into_iter()
                .flatten()
                .enumerate()
                .chain(nominated_rows)
            {
                let global = logical_rows.start.wrapping_add(logical);
                let Some(row) = row else {
                    continue;
                };
                crate::check_detached_python_signals(logical)?;
                let source = match row {
                    SnapshotRow::Image(image) => {
                        let image = image
                            .tile_image(grid)
                            .map_err(|error| BatchError::Row { row: global, error })?;
                        if let Err(error) = visit(global, image) {
                            break 'publish Err(error);
                        }
                        continue;
                    },
                    SnapshotRow::Original(source) => source,
                };
                let mut budget = source.source.invocation_budget();
                let transform = transform.get_or_init(|| {
                    let requested_image = if clip {
                        crate::geometry::RequestedImage::Bounded(
                            target_windows.clone().into_boxed_slice(),
                        )
                    } else {
                        crate::geometry::RequestedImage::Whole
                    };
                    self.geometry.for_tile_grid(grid, requested_image)
                });
                let windows = base_windows
                    .as_ref()
                    .map(|windows| {
                        if periodic
                            && !matches!(self.index_kind, IndexKind::RawMercator {
                                geographic: true
                            })
                        {
                            let period = match self.index_kind {
                                IndexKind::RawMercator { .. } => 360.0,
                                IndexKind::Literal => 2.0 * XYZ_HALF_WORLD,
                                IndexKind::Target => {
                                    unreachable!("no bounded preimage was supplied")
                                },
                            };
                            periodic_preimages(
                                windows,
                                &source.shape,
                                &source.source,
                                source.bounds.as_deref(),
                                period,
                                &mut budget,
                            )
                            .map(Cow::Owned)
                        } else {
                            Ok(Cow::Borrowed(windows.as_ref()))
                        }
                    })
                    .transpose()
                    .map_err(|error| BatchError::Row { row: global, error })?;
                let shape = transform
                    .transform_retained_with_budget(
                        &source.shape,
                        &source.source,
                        windows.as_deref(),
                        budget,
                    )
                    .and_then(crate::geometry::TileShapeImage::force_2d)
                    .and_then(|image| {
                        if windows.is_some() {
                            image.map_upward(|shape| {
                                window_primitive(shape, GeometryKind::of(&source.shape))
                            })
                        } else {
                            Ok(image)
                        }
                    })
                    .map_err(|error| BatchError::Row { row: global, error })?;
                if let Err(error) = visit(global, shape) {
                    break 'publish Err(error);
                }
            }
            Ok(())
        };
        if let Some(transform) = transform.get()
            && let Some(execution) = transform.execution()
        {
            pyo3::Python::attach(|py| drain_accuracy_warning(py, &execution))?;
        }
        published
    }
}

/// One original-global coverage and a group index over its own support bounds.
///
/// Index entries nominate groups, never independently rebuilt feature sources.
/// Unknown groups remain eligible, and every render delegates to the same
/// retained coverage's joint source, field and grid owners.
pub(super) struct CoverageSnapshot {
    source: crate::geometry::TileCoverageSource,
    index: super::index::SourceIndex,
    groups: Vec<Vec<usize>>,
    unbounded: Vec<usize>,
}

impl CoverageSnapshot {
    /// Admit complete originals before building geometry-only nomination.
    ///
    /// Actual direct-comparison diagnostics survive index construction failures.
    pub(super) fn new(
        batches: Vec<(ArrayRows, Space)>,
        target: Space,
    ) -> crate::geometry::CoverageRun<Self, BatchError> {
        let run = crate::geometry::TileCoverageSource::capture(batches, target);
        crate::geometry::CoverageRun {
            result: run.result.and_then(|source| {
                let candidates = source.candidate_bounds().map_err(BatchError::Batch)?;
                let mut groups = Vec::with_capacity(candidates.len());
                let mut entries = Vec::new();
                let mut unbounded = Vec::new();
                for (group, candidate) in candidates.into_iter().enumerate() {
                    groups.push(candidate.rows);
                    match candidate.bounds {
                        crate::geometry::CoverageBounds::Enclosed(bounds) => entries.extend(
                            bounds
                                .into_iter()
                                .map(|bounds| (group, rectangle_array(bounds))),
                        ),
                        crate::geometry::CoverageBounds::Unknown => unbounded.push(group),
                    }
                }
                let half_period = projected_half_period(source.target())?;
                Ok(Self {
                    source,
                    index: super::index::SourceIndex::new(entries, half_period)
                        .map_err(BatchError::Batch)?,
                    groups,
                    unbounded,
                })
            }),
            executions: run.executions,
        }
    }

    /// Original logical row count, including missing and typed-empty slots.
    pub(super) fn len(&self) -> usize {
        self.source.len()
    }

    /// Exact target interpretation captured for nomination and rendering.
    pub(super) fn target(&self) -> &Space {
        self.source.target()
    }

    /// Nominate original recipients without admitting their geometry or fields.
    pub(super) fn candidates(
        &self,
        regions: &[[f64; 4]],
        periodic: bool,
    ) -> crate::error::Result<Vec<usize>> {
        let selected = self
            .index
            .candidates(regions.iter().copied(), periodic, &self.unbounded)?;
        let mut rows = selected
            .into_iter()
            .flat_map(|group| {
                self.groups
                    .get(group)
                    .expect("coverage nominations originate in this snapshot's groups")
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        rows.sort_unstable();
        Ok(rows)
    }

    /// Complete one held common grid and retain its actual execution diagnostics.
    pub(super) fn prepare(
        &self,
        grid: &TileGrid,
        requested: &crate::geometry::RequestedImage,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> crate::geometry::CoverageRun<Vec<(Option<Shape>, bool)>> {
        self.source
            .prepare(grid, requested, buffer, clip, track_collapse)
    }
}

/// Keep the MVT primitive family when closed window contact loses dimension.
///
/// A polygon touching a work boundary can contribute a residual line, and a
/// clipped line can contribute a point. They are spatial exclusions for that
/// primitive, not grid collapses or replacement feature types. Other retained
/// components must still reach the joint grid stage.
fn window_primitive(image: Shape, original: GeometryKind) -> Shape {
    let dimension = original.topological_dimension();
    if !matches!(image, Shape::GeometryCollection(_))
        && GeometryKind::of(&image).topological_dimension() == dimension
    {
        return image;
    }
    match dimension {
        Dimension::Point => image,
        Dimension::Curve => {
            let mut lines = Vec::new();
            image.for_each_component(&mut |component| {
                if let Component::LineString(line) = component {
                    lines.push(line.clone());
                }
            });
            Shape::narrow_lines(image.axes(), lines)
        },
        Dimension::Surface => {
            let mut polygons = Vec::new();
            image.for_each_component(&mut |component| {
                if let Component::Polygon(polygon) = component {
                    polygons.push(polygon.clone());
                }
            });
            Shape::narrow_polygons(image.axes(), polygons)
        },
    }
}

const fn rectangle_array(bounds: Bounds) -> [f64; 4] {
    [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
}

const fn array_rectangle([minx, miny, maxx, maxy]: [f64; 4]) -> Bounds {
    Bounds::new_raw(minx, miny, maxx, maxy)
}

/// Convert only the copied native candidate enclosure, rounding outward.
fn angular_rectangles([west, south, east, north]: [f64; 4]) -> crate::error::Result<Vec<Bounds>> {
    let degrees = |radians| {
        ExactRational::from_f64(radians)
            .try_quotient(&ExactRational::from_f64(std::f64::consts::PI / 180.0))?
            .outward_bounds()
    };
    let minx = degrees(west)?.0;
    let maxx = degrees(east)?.1;
    let miny = degrees(south)?.0.max(-90.0);
    let maxy = degrees(north)?.1.min(90.0);
    let maxx = if west > east {
        ExactRational::from_f64(maxx)
            .try_add(&ExactRational::from_f64(360.0))?
            .outward_bounds()?
            .1
    } else {
        maxx
    };
    Ok(super::index::canonical_intervals(minx, maxx, 180.0)?
        .into_iter()
        .map(|[minx, maxx]| Bounds::new_raw(minx, miny, maxx, maxy))
        .collect())
}

/// Buffered work regions in the declared target sheet, including XYZ wrap.
pub(super) fn projection_regions(
    grid: &TileGrid,
    buffer: &ExactRational,
    periodic: bool,
) -> crate::error::Result<Vec<Bounds>> {
    let bounds = grid.projection_bounds(buffer)?;
    if !periodic {
        return Ok(vec![bounds]);
    }
    let half_period = XYZ_HALF_WORLD;
    Ok(
        super::index::canonical_intervals(bounds.minx(), bounds.maxx(), half_period)?
            .into_iter()
            .filter(|[minimum, maximum]| minimum < maximum)
            .map(|[minimum, maximum]| {
                Bounds::new_raw(minimum, bounds.miny(), maximum, bounds.maxy())
            })
            .collect(),
    )
}

/// One actual source window and its unioned periodic copy ranges.
struct PeriodicCopyPlan {
    /// The admitted window before translating it by a periodic turn.
    window: Bounds,
    /// Unioned inclusive turns; `None` retains the window for unknown support.
    ranges: Option<Vec<[ExactDyadic; 2]>>,
    /// One translated hull represents each range when the window spans a period.
    complete_period: bool,
}

/// Literal source intervals whose known periodic images meet this viewport.
///
/// The exact original support is queried in each window's own closed Y band.
/// Integer turns are unioned before counting or emitting translated windows,
/// and that count is charged to the row account before output allocation.
fn periodic_preimages(
    windows: &[Bounds],
    shape: &Shape,
    source: &RetainedShapeSource,
    source_bounds: Option<&[Bounds]>,
    period: f64,
    budget: &mut ExpansionBudget,
) -> crate::error::Result<Vec<Bounds>> {
    let period = ExactRational::from_f64(period);
    let mut plans = Vec::with_capacity(windows.len());
    for window in windows {
        let minimum = ExactRational::from_f64(window.minx());
        let maximum = ExactRational::from_f64(window.maxx());
        let complete_period = maximum.try_subtract(&minimum)?.try_cmp(&period)?.is_ge();
        let intervals = source
            .candidate_band_intervals(shape, [window.miny(), window.maxy()])?
            .or_else(|| {
                source_bounds.map(|bounds| {
                    bounds
                        .iter()
                        .filter(|bounds| {
                            bounds.maxy() >= window.miny() && bounds.miny() <= window.maxy()
                        })
                        .map(|bounds| {
                            [
                                ExactRational::from_f64(bounds.minx()),
                                ExactRational::from_f64(bounds.maxx()),
                            ]
                        })
                        .collect()
                })
            });
        let Some(intervals) = intervals else {
            // Unknown support keeps this candidate rather than pretending the
            // closed-band query proved the row empty.
            plans.push(PeriodicCopyPlan {
                window: *window,
                ranges: None,
                complete_period,
            });
            continue;
        };
        let mut ranges = Vec::with_capacity(intervals.len());
        for [low, high] in intervals {
            let first = ceil_exact(&low.try_subtract(&maximum)?.try_quotient(&period)?)?;
            let last = floor_exact(&high.try_subtract(&minimum)?.try_quotient(&period)?)?;
            if first.cmp(&last).is_le() {
                ranges.push([first, last]);
            }
        }
        ranges.sort_unstable_by(|a, b| a[0].cmp(&b[0]));
        let mut union: Vec<[ExactDyadic; 2]> = Vec::with_capacity(ranges.len());
        for [first, last] in ranges {
            if let Some(previous) = union.last_mut()
                && first
                    .cmp(&previous[1].clone().try_add(ExactDyadic::one())?)
                    .is_le()
            {
                if last.cmp(&previous[1]).is_gt() {
                    previous[1] = last;
                }
            } else {
                union.push([first, last]);
            }
        }
        plans.push(PeriodicCopyPlan {
            window: *window,
            ranges: Some(union),
            complete_period,
        });
    }

    let mut required = ExactDyadic::zero();
    for plan in &plans {
        let Some(ranges) = &plan.ranges else {
            required = required.try_add(ExactDyadic::one())?;
            continue;
        };
        for [first, last] in ranges {
            let count = if plan.complete_period {
                ExactDyadic::one()
            } else {
                last.try_subtract_ref(first)?.try_add(ExactDyadic::one())?
            };
            required = required.try_add(count)?;
        }
    }
    let remaining = budget.remaining();
    let allowance = ExactDyadic::try_from_u128(
        false,
        u128::try_from(remaining).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
        0,
    )?;
    if required.cmp(&allowance).is_gt() {
        let next = remaining
            .checked_add(1)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        return Err(budget
            .check_additional(next)
            .expect_err("the exact copy count exceeds the remaining row allowance"));
    }
    let required = required
        .to_f64_exact_scaled(0)
        .expect("the admitted copy count fits the generated-work budget");
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the exact count was proven no greater than the usize row allowance and is exactly representable in binary64"
    )]
    #[expect(
        clippy::cast_sign_loss,
        reason = "the exact admitted copy count is non-negative"
    )]
    let required = required as usize;
    budget.add(required)?;

    let mut output = Vec::with_capacity(required);
    for plan in plans {
        let Some(ranges) = plan.ranges else {
            output.push(plan.window);
            continue;
        };
        for [mut first, last] in ranges {
            if plan.complete_period {
                // A complete-period range materializes one hull, regardless of
                // how many source turns it covers.
                output.push(translated_window(&plan.window, &period, &first, &last)?);
            } else {
                while first.cmp(&last).is_le() {
                    output.push(translated_window(&plan.window, &period, &first, &first)?);
                    first = first.try_add(ExactDyadic::one())?;
                }
            }
        }
    }
    Ok(merge_windows(output))
}

/// Enclose an actual translated window union within the finite source domain.
fn translated_window(
    window: &Bounds,
    period: &ExactRational,
    first: &ExactDyadic,
    last: &ExactDyadic,
) -> crate::error::Result<Bounds> {
    let left = ExactRational::from_f64(window.minx())
        .try_add(&ExactRational::from_dyadic(first.clone()).try_product(period)?)?;
    let left = if left.try_cmp(&ExactRational::from_f64(-f64::MAX))?.is_lt() {
        -f64::MAX
    } else {
        left.outward_bounds()?.0
    };
    let right = ExactRational::from_f64(window.maxx())
        .try_add(&ExactRational::from_dyadic(last.clone()).try_product(period)?)?;
    let right = if right.try_cmp(&ExactRational::from_f64(f64::MAX))?.is_gt() {
        f64::MAX
    } else {
        right.outward_bounds()?.1
    };
    Ok(Bounds::new_raw(left, window.miny(), right, window.maxy()))
}

pub(super) fn raw_mercator_windows(
    transform: &SpaceShapeTransform,
    windows: &[Bounds],
) -> Vec<Bounds> {
    windows
        .iter()
        .map(|&bounds| transform.mercator_source_bounds(bounds))
        .collect()
}

/// Conservative nominations of the small source-window overhangs at the seam.
/// The indexed Planar path tests each actual translated window exactly.
pub(super) fn wrapped_mercator_overhangs(windows: &[Bounds]) -> crate::error::Result<Vec<Bounds>> {
    let mut wrapped = Vec::new();
    for window in windows {
        for (lower, upper) in [
            (window.minx(), window.maxx().min(-180.0)),
            (window.minx().max(180.0), window.maxx()),
        ] {
            if lower < upper {
                wrapped.extend(
                    super::index::canonical_intervals(lower, upper, 180.0)?
                        .into_iter()
                        .map(|[minx, maxx]| {
                            Bounds::new_raw(minx, window.miny(), maxx, window.maxy())
                        }),
                );
            }
        }
    }
    Ok(wrapped)
}

pub(super) fn merge_mercator_windows(mut windows: Vec<Bounds>, geographic: bool) -> Vec<Bounds> {
    if geographic {
        for bounds in &mut windows {
            *bounds = Bounds::new_raw(
                bounds.minx().max(-180.0),
                bounds.miny(),
                bounds.maxx().min(180.0),
                bounds.maxy(),
            );
        }
    }
    merge_windows(windows)
}

/// Coalesce source windows before the single source drawing is restricted.
fn merge_windows(mut windows: Vec<Bounds>) -> Vec<Bounds> {
    windows.retain(|bounds| bounds.minx() < bounds.maxx() && bounds.miny() < bounds.maxy());
    windows.sort_unstable_by(|a, b| a.minx().total_cmp(&b.minx()));
    let mut retained = 0_usize;
    for read in 0..windows.len() {
        let bounds = windows
            .get(read)
            .copied()
            .expect("the read index belongs to the sorted windows");
        let mut merged = false;
        if let Some(previous) = retained.checked_sub(1) {
            let previous = windows
                .get_mut(previous)
                .expect("the retained prefix has its final window");
            if bounds.minx() <= previous.maxx() {
                *previous = Bounds::new_raw(
                    previous.minx(),
                    previous.miny(),
                    previous.maxx().max(bounds.maxx()),
                    previous.maxy(),
                );
                merged = true;
            }
        }
        if !merged {
            *windows
                .get_mut(retained)
                .expect("the unretained suffix has a window to publish") = bounds;
            retained = retained.wrapping_add(1);
        }
    }
    windows.truncate(retained);
    windows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::storage::{GeometryArrayStorage, StorageLayout};

    fn retain_literal_shape(shape: Shape) -> (Shape, RetainedShapeSource) {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let retained = transform.retain_source(&shape).unwrap();
        (shape, retained)
    }

    fn retained_literal_shape(wkt: &str) -> (Shape, RetainedShapeSource) {
        retain_literal_shape(crate::io::parse_wkt(wkt).unwrap())
    }

    fn utm_mercator_spaces() -> (Space, Space, SpaceShapeTransform) {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:32632")));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform = SpaceShapeTransform::new(
            &source,
            target.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        (source, target, transform)
    }

    fn shared_nested_point(point: crate::geometry::Point, depth: usize) -> Shape {
        let mut shared = Shape::geometry_collection(vec![Shape::Point(point)]).unwrap();
        for _ in 0..depth {
            shared = Shape::geometry_collection(vec![shared.clone(), shared]).unwrap();
        }
        shared
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS metadata")]
    fn spherical_coverage_candidates_retain_curved_edges_but_prune_remote_windows() {
        let shape = crate::io::parse_wkt("POLYGON((1 10,2 10,2 11,1 11,1 10))").unwrap();
        let rows = ArrayRows::admit(
            std::sync::Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
        .with_directed_regions();
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let snapshot = CoverageSnapshot::new(vec![(rows, source)], target)
            .result
            .unwrap();
        assert_eq!(
            snapshot
                .candidates(&[[160_000.0, 1_150_000.0, 170_000.0, 1_160_000.0]], false)
                .unwrap(),
            vec![0]
        );
        for window in [[155_000.0, 1_250_000.0, 180_000.0, 1_260_000.0], [
            155_000.0,
            1_070_000.0,
            180_000.0,
            1_080_000.0,
        ]] {
            assert!(snapshot.candidates(&[window], false).unwrap().is_empty());
        }
        let source_longitude = 1.5_f64.to_radians();
        let source_latitude = (11.0_f64.to_radians().tan() / 0.5_f64.to_radians().cos()).atan();
        let x = 6_378_137.0 * source_longitude;
        let y = 6_378_137.0 * source_latitude.tan().asinh();
        assert_eq!(
            snapshot
                .candidates(&[[x - 1.0, y - 1.0, x + 1.0, y + 1.0]], false)
                .unwrap(),
            vec![0]
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS metadata")]
    fn target_index_prunes_fixed_projection_rows_and_retains_unknown_boxes() {
        crate::test_support::initialize_python();
        let shapes = [
            "POLYGON((450000 5000000,550000 5000000,550000 5100000,\
              450000 5100000,450000 5000000))",
            "POLYGON((-1000000000 5000000,1000000000 5000000,\
              1000000000 5100000,-1000000000 5100000,-1000000000 5000000))",
        ]
        .map(|text| crate::io::parse_wkt(text).unwrap());
        let rows = ArrayRows::admit(
            std::sync::Arc::new(GeometryArrayStorage::Mixed(shapes.into())),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        let snapshot = SourceSnapshot::new(
            &rows,
            &Space::planar(Frame::Crs(crs_arc_static("EPSG:32632"))),
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            0,
        )
        .unwrap();
        // Zone 32's central meridian is 9°E. The regional row lies around
        // 45–46°N, well away from the equatorial query at Greenwich.
        assert_eq!(
            snapshot
                .candidates(&[[-100_000.0, -100_000.0, 100_000.0, 100_000.0]], false)
                .unwrap(),
            vec![1],
        );
        assert_eq!(
            snapshot
                .candidates(&[[900_000.0, 5_500_000.0, 1_100_000.0, 5_900_000.0]], false)
                .unwrap(),
            vec![0, 1],
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn target_index_keeps_nested_point_and_multipoint_collection_rows() {
        crate::test_support::initialize_python();
        let (source, target, transform) = utm_mercator_spaces();
        // The point's target image is hundreds of kilometres east of the
        // mixed row's line and polygon boxes.
        let point = crate::geometry::Point::new_raw_xy(700_000.0, 5_500_000.0);
        let point_shape = Shape::Point(point);
        let Shape::Point(mapped_point) = transform.transform(&point_shape).unwrap() else {
            panic!("the direct point transform preserves point kind");
        };
        let point_only = Shape::geometry_collection(vec![
            Shape::geometry_collection(vec![
                crate::io::parse_wkt("MULTIPOINT ((700000 5500000), (710000 5510000))").unwrap(),
            ])
            .unwrap(),
        ])
        .unwrap();
        let line = crate::io::parse_wkt("LINESTRING (450000 5500000, 451000 5501000)").unwrap();
        let polygon = crate::io::parse_wkt(
            "POLYGON ((460000 5500000, 461000 5500000, 461000 5501000, 460000 5501000, 460000 5500000))",
        )
        .unwrap();
        let mixed = Shape::geometry_collection(vec![
            Shape::geometry_collection(vec![line.clone(), Shape::Point(point)]).unwrap(),
            Shape::geometry_collection(vec![polygon.clone()]).unwrap(),
        ])
        .unwrap();
        let curves_only = Shape::geometry_collection(vec![
            Shape::geometry_collection(vec![line]).unwrap(),
            Shape::geometry_collection(vec![polygon]).unwrap(),
        ])
        .unwrap();
        let rows = ArrayRows::admit(
            std::sync::Arc::new(GeometryArrayStorage::Mixed(vec![
                point_only,
                mixed,
                curves_only,
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        let snapshot = SourceSnapshot::new(&rows, &source, target, 0).unwrap();
        assert!(matches!(&snapshot.index_kind, IndexKind::Target));

        let query = [
            mapped_point.x - 1_000.0,
            mapped_point.y - 1_000.0,
            mapped_point.x + 1_000.0,
            mapped_point.y + 1_000.0,
        ];
        assert_eq!(snapshot.candidates(&[query], false).unwrap(), vec![0, 1]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn nested_shared_point_envelopes_follow_collection_owners() {
        let (_, _, transform) = utm_mercator_spaces();
        let point = crate::geometry::Point::new_raw_xy(700_000.0, 5_500_000.0);
        let shape = shared_nested_point(point, 16);
        let retained = transform.retain_source(&shape).unwrap();

        let envelopes = retained.candidate_envelopes(&shape).unwrap();
        assert_eq!(envelopes.len(), 1);
        let SourceEnvelope::Coordinates(bounds) = envelopes.first().unwrap() else {
            panic!("a Cartesian point has a finite coordinate envelope");
        };
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            [point.x, point.y, point.x, point.y]
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn periodic_preimages_use_each_original_band_instead_of_the_row_envelope() {
        let far = 360.0 * 1_000_000_000_000.0;
        let shape = format!(
            "POLYGON((0 -100,{far} -100,{far} 1,{} 1,{} 0,\
             1 0,1 1,0 1,0 -100))",
            far - 1.0,
            far - 1.0,
        );
        let (shape, retained) = retained_literal_shape(&shape);
        let window = Bounds::new_raw(-0.5, 0.25, 0.5, 0.75);
        let mut budget = retained.invocation_budget();
        let before = budget.used();
        let output =
            periodic_preimages(&[window], &shape, &retained, None, 360.0, &mut budget).unwrap();

        assert_eq!(output.len(), 2);
        assert_eq!(
            output
                .iter()
                .map(|bounds| [bounds.minx(), bounds.maxx()])
                .collect::<Vec<_>>(),
            [[-0.5, 0.5], [far - 0.5, far + 0.5]],
        );
        assert_eq!(budget.used().wrapping_sub(before), 2);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn periodic_preimages_union_duplicate_turn_nominations_per_original_row() {
        let (shape, first_retained) =
            retained_literal_shape("GEOMETRYCOLLECTION(LINESTRING(0 0,1 0),LINESTRING(2 0,3 0))");
        let (second_shape, second_retained) =
            retained_literal_shape("GEOMETRYCOLLECTION(LINESTRING(0 0,1 0),LINESTRING(2 0,3 0))");
        let window = Bounds::new_raw(-1.0, -1.0, 4.0, 1.0);
        let period = 360.0;
        let mut first_budget = first_retained.invocation_budget();
        let mut second_budget = second_retained.invocation_budget();
        let first_before = first_budget.used();
        let second_before = second_budget.used();
        let first = periodic_preimages(
            &[window],
            &shape,
            &first_retained,
            None,
            period,
            &mut first_budget,
        )
        .unwrap();
        let second = periodic_preimages(
            &[window],
            &second_shape,
            &second_retained,
            None,
            period,
            &mut second_budget,
        )
        .unwrap();

        assert_eq!(first.len(), 1);
        assert_eq!(second.len(), 1);
        assert_eq!(first_budget.used().wrapping_sub(first_before), 1);
        assert_eq!(second_budget.used().wrapping_sub(second_before), 1);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn periodic_preflight_coalesces_full_period_ranges_before_charging() {
        let turns = 10_000.0;
        let (shape, retained) =
            retained_literal_shape(&format!("LINESTRING(0 0,{} 0)", 360.0 * turns));
        let window = Bounds::new_raw(0.0, -1.0, 360.0, 1.0);
        let mut budget = retained.invocation_budget();
        let before = budget.used();
        let output =
            periodic_preimages(&[window], &shape, &retained, None, 360.0, &mut budget).unwrap();

        assert_eq!(output.len(), 1);
        assert_eq!(output[0].minx(), -360.0);
        assert_eq!(output[0].maxx(), 360.0 * (turns + 1.0));
        assert_eq!(budget.used().wrapping_sub(before), 1);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn periodic_preflight_rejects_oversized_copy_count_before_emission() {
        let end = u128::try_from(crate::geometry::GENERATED_ITEM_LIMIT)
            .unwrap()
            .wrapping_add(10)
            .wrapping_mul(360);
        let (shape, retained) = retained_literal_shape(&format!("LINESTRING(0 0,{end} 0)"));
        let window = Bounds::new_raw(-0.5, -1.0, 0.5, 1.0);
        let mut budget = retained.invocation_budget();
        let error =
            periodic_preimages(&[window], &shape, &retained, None, 360.0, &mut budget).unwrap_err();

        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge {
                    operation: "to_space",
                    parameter: "generated records",
                    ..
                }
            )
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata")]
    fn periodic_preimages_keep_unknown_candidates_and_drop_known_empty_bands() {
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform =
            SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
                .unwrap();
        let retained = transform.retain_source(&full).unwrap();
        assert!(
            retained
                .candidate_band_intervals(&full, [-1.0, 1.0])
                .unwrap()
                .is_none()
        );
        let window = Bounds::new_raw(-1.0, -1.0, 1.0, 1.0);
        let mut budget = retained.invocation_budget();
        let before = budget.used();
        let output =
            periodic_preimages(&[window], &full, &retained, None, 360.0, &mut budget).unwrap();
        assert_eq!(output.as_slice(), &[window]);
        assert_eq!(budget.used().wrapping_sub(before), 1);

        let (empty, retained) = retained_literal_shape("LINESTRING(0 5,10 5)");
        let mut budget = retained.invocation_budget();
        let before = budget.used();
        let output =
            periodic_preimages(&[window], &empty, &retained, None, 360.0, &mut budget).unwrap();
        assert!(output.is_empty());
        assert_eq!(budget.used().wrapping_sub(before), 0);
    }
}
