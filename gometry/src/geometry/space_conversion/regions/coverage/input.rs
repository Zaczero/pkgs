//! One-runtime capture of original rows before joint coverage admission.
//!
//! Capture preserves missing positions and typed-empty kind admission, then
//! constructs each complete-Space native group once. These values are pending
//! coverage validation; this module does not publish a coverage declaration.

use std::sync::Arc;

use super::interfaces::OriginalGroupGeometry;
use crate::crs::{RuntimeState, TransformOptions, runtime_state_snapshot};
use crate::error::{BatchError, BatchResult, ResourceError};
use crate::geometry::coverage::coverage_is_valid;
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::space::Space;
use crate::geometry::space_conversion::SpaceShapeTransform;
use crate::geometry::storage::{ArrayRows, LogicalRow, ShapeRow};
use crate::geometry::{CoordinateAxes, GeometryErrorKind, GeometryKind, OriginalSource, Shape};

/// One immutable batch together with its admitted original interpretation.
pub(crate) struct CoverageBatch {
    /// Logical original rows; physical storage selectors remain internal.
    pub(crate) rows: ArrayRows,
    /// Complete original model, CRS and coordinate epoch.
    pub(crate) space: Space,
}

/// Original feature state, independent of native group and generated fragments.
pub(super) enum CoverageFeature {
    /// No occupied support or field/publication account, but the global slot
    /// remains in the property/ID directory.
    Missing,
    /// A present polygonal value, including a typed polygonal Empty.
    Present {
        /// Original declared axes, never a union with neighboring rows.
        axes: CoordinateAxes,
        /// Immutable starting account; each tile continues this logical feature's
        /// own allowance across all members/windows and same-held retries.
        publication: ExpansionBudget,
    },
}

/// A single canonical original construction and its retained rendering plan.
pub(super) struct CoverageGroup {
    /// Complete original endpoint for direct group-to-group comparison plans.
    pub(super) space: Space,
    /// The sole original native cells, row support and source-record catalog.
    pub(super) source: OriginalSource,
    /// Shared original interfaces and all recipient walks on that same source.
    pub(super) geometry: OriginalGroupGeometry,
    /// Native input row to original global logical-feature index, including
    /// Missing/Empty positions. Native pieces never become feature indices.
    pub(super) rows: Vec<usize>,
    /// Prepared actual operation; tile queries fork invocation state from it.
    pub(super) render: SpaceShapeTransform,
}

/// Captured sources awaiting joint original-global coverage admission.
pub(super) struct CapturedCoverage {
    /// One provider snapshot for rendering and every direct comparison operation.
    pub(super) runtime: Arc<RuntimeState>,
    /// Exact declared preparation interpretation, including absent epoch.
    pub(super) target: Space,
    /// Native groups built once from their original rows.
    pub(super) groups: Vec<CoverageGroup>,
    /// Original logical-feature slots in input batch order.
    pub(super) features: Vec<CoverageFeature>,
}

/// Temporary shape materializations end immediately after original construction.
struct PendingGroup {
    space: Space,
    shapes: Vec<Shape>,
    rows: Vec<usize>,
}

impl CapturedCoverage {
    /// Native group issued by this captured source census.
    #[expect(
        clippy::indexing_slicing,
        reason = "qualified interfaces retain group ordinals from this capture"
    )]
    pub(super) fn group(&self, group: usize) -> &CoverageGroup {
        &self.groups[group]
    }

    /// Resolve the ordered original groups used to admit a retained pair.
    pub(super) fn pair_groups(&self, groups: [usize; 2]) -> [&CoverageGroup; 2] {
        groups.map(|group| self.group(group))
    }

    /// Declared axes of this group's present original logical rows.
    #[expect(
        clippy::indexing_slicing,
        reason = "group rows were issued while appending to this same logical feature roster"
    )]
    pub(super) fn group_axes(&self, group: &CoverageGroup) -> CoordinateAxes {
        group
            .rows
            .iter()
            .fold(CoordinateAxes::XY, |axes, &row| match &self.features[row] {
                CoverageFeature::Missing => axes,
                CoverageFeature::Present { axes: next, .. } => axes.union(*next),
            })
    }

    /// Consume batches once, retaining row identity without merging their Spaces.
    ///
    /// Polygonal kind errors precede native plan resolution. Original axes and
    /// horizontal whole-shape capability are admitted before any source index or
    /// candidate filter. Capture performs no global target projection.
    pub(super) fn capture(batches: Vec<CoverageBatch>, target: Space) -> BatchResult<Arc<Self>> {
        let count = batches.iter().try_fold(0_usize, |count, batch| {
            count
                .checked_add(batch.rows.len())
                .ok_or_else(|| BatchError::Batch(ResourceError::SizeOverflow.into()))
        })?;
        let mut features = Vec::with_capacity(count);
        let mut pending: Vec<PendingGroup> = Vec::new();
        for batch in batches {
            let group =
                if let Some(group) = pending.iter().position(|group| group.space == batch.space) {
                    group
                } else {
                    let group = pending.len();
                    pending.push(PendingGroup {
                        space: batch.space,
                        shapes: Vec::new(),
                        rows: Vec::new(),
                    });
                    group
                };
            #[expect(
                clippy::indexing_slicing,
                reason = "the group was either found above or just appended"
            )]
            let group = &mut pending[group];
            group.shapes.reserve(batch.rows.len());
            group.rows.reserve(batch.rows.len());
            for row in batch.rows.logical_rows() {
                let global = features.len();
                group.rows.push(global);
                match row {
                    LogicalRow::Missing { .. } => {
                        // An empty placeholder gives the native catalog the
                        // same logical slot without creating coordinate records.
                        group.shapes.push(Shape::typed_empty(
                            GeometryKind::Polygon,
                            CoordinateAxes::XY,
                        ));
                        features.push(CoverageFeature::Missing);
                    },
                    LogicalRow::Present { row, .. } => {
                        if !matches!(
                            row.kind(),
                            GeometryKind::Polygon | GeometryKind::MultiPolygon
                        ) {
                            return Err(BatchError::Row {
                                row: global,
                                error: GeometryErrorKind::CoveragePolygonalRequired.into(),
                            });
                        }
                        let axes = row.axes();
                        let shape = row
                            .with_shape(Clone::clone)
                            .map_err(|error| BatchError::Row { row: global, error })?;
                        group.shapes.push(shape);
                        features.push(CoverageFeature::Present {
                            axes,
                            publication: ExpansionBudget::new("to_space", "generated records"),
                        });
                    },
                }
            }
        }
        let runtime = runtime_state_snapshot().map_err(BatchError::Batch)?;
        let mut groups = Vec::with_capacity(pending.len());
        for group in pending {
            let render = SpaceShapeTransform::new_at(
                &group.space,
                target.clone(),
                TransformOptions::default(),
                None,
                false,
                Arc::clone(&runtime),
            )
            .map_err(BatchError::Batch)?;
            for (shape, &row) in group.shapes.iter().zip(&group.rows) {
                render
                    .coordinates
                    .admit_source_axes(ShapeRow::Shape(shape))
                    .map_err(|error| BatchError::Row { row, error })?;
                if !shape.is_empty() {
                    render
                        .coordinates
                        .admit_continuum()
                        .map_err(|error| BatchError::Row { row, error })?;
                }
            }
            // This is mandatory original-input construction, not a shared
            // publication budget. Temporary topology and guards do not consume
            // any feature's optional positional/generated-output allowance.
            let mut construction = ExpansionBudget::for_input("coverage", "source construction");
            let source = OriginalSource::build_rows_with_chart_admission(
                render.coordinates.source_domain(),
                &group.shapes,
                &mut construction,
                Some("MVTSource"),
            )
            .map_err(BatchError::Batch)?;
            // Inspect the ORIGINAL rows and the same native construction.
            // Derived contacts may subdivide borders, but cannot repair raw
            // stored T-junctions or a polygon-local validity failure.
            let valid = match &source {
                OriginalSource::Planar(_) => {
                    // Cartesian validation uses raw segment/point predicates,
                    // not a second constructive graph or original catalog.
                    coverage_is_valid(&group.shapes, 0.0)
                },
                OriginalSource::Chart(_) | OriginalSource::Spherical(_) => Ok(true),
            }
            .map_err(BatchError::Batch)?;
            if !valid {
                return Err(BatchError::Batch(
                    GeometryErrorKind::InvalidCoverage {
                        operation: "MVTSource",
                    }
                    .into(),
                ));
            }
            let geometry = OriginalGroupGeometry::build(&source);
            groups.push(CoverageGroup {
                space: group.space,
                source,
                geometry,
                rows: group.rows,
                render,
            });
        }
        Ok(Arc::new(Self {
            runtime,
            target,
            groups,
            features,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::graph::ArealLayout;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::storage::{GeometryArrayStorage, StorageLayout, ValidityMask};
    use crate::geometry::{ExactRational, Polygon};

    fn rows(shapes: Vec<Shape>, missing: &[usize]) -> ArrayRows {
        let mask = ValidityMask::from_sparse(shapes.len(), missing);
        ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(shapes)),
            mask,
            StorageLayout::LogicalRows,
        )
        .unwrap()
    }

    fn interface_rows(geometry: &OriginalGroupGeometry, span: usize) -> [Option<usize>; 2] {
        let forward = u32::try_from(span).unwrap().wrapping_mul(2);
        [forward, forward ^ 1].map(|dart| {
            geometry.rows.iter().position(|row| {
                let ArealLayout::Boundaries(walks) = &row.areal else {
                    return false;
                };
                walks.iter().any(|(_, walk)| walk.darts().contains(&dart))
            })
        })
    }

    #[test]
    fn capture_pools_original_rows_without_losing_missing_or_empty_positions() {
        let first = crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap();
        let second = crate::io::parse_wkt("POLYGON((1 0,2 0,2 1,1 1,1 0))").unwrap();
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(
                        vec![
                            first,
                            Shape::typed_empty(GeometryKind::Point, CoordinateAxes::XY),
                            Shape::typed_empty(GeometryKind::MultiPolygon, CoordinateAxes::XY),
                        ],
                        &[1],
                    ),
                    space: Space::default(),
                },
                CoverageBatch {
                    rows: rows(vec![second], &[]),
                    space: Space::default(),
                },
            ],
            Space::default(),
        )
        .unwrap();
        assert_eq!(captured.groups.len(), 1);
        assert_eq!(captured.groups[0].rows, [0, 1, 2, 3]);
        assert_eq!(captured.groups[0].geometry.rows.len(), 4);
        assert!(
            captured.groups[0]
                .geometry
                .interfaces
                .iter()
                .any(|interface| {
                    matches!(
                        interface_rows(&captured.groups[0].geometry, interface.span),
                        [Some(0), Some(3)] | [Some(3), Some(0)]
                    )
                })
        );
        assert_eq!(captured.groups[0].source.catalog().row_count, 4);
        assert_eq!(
            captured.groups[0]
                .source
                .catalog()
                .polygons
                .iter()
                .map(|polygon| polygon.row)
                .collect::<Vec<_>>(),
            [0, 3]
        );
        assert!(matches!(captured.features[1], CoverageFeature::Missing));
        assert!(matches!(
            captured.features[2],
            CoverageFeature::Present { .. }
        ));
    }

    #[test]
    fn capture_rejects_present_nonpolygonal_empty_before_native_preparation() {
        let result = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows(
                    vec![Shape::typed_empty(GeometryKind::Point, CoordinateAxes::XY)],
                    &[],
                ),
                space: Space::default(),
            }],
            Space::default(),
        );
        let Err(BatchError::Row { row, error }) = result else {
            panic!("a present typed Point Empty is not missing polygonal support")
        };
        assert_eq!(row, 0);
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::CoveragePolygonalRequired)
        ));
    }

    #[test]
    fn original_interface_geometry_reaches_the_exact_tile_affine() {
        let shape = crate::io::parse_wkt(
            "POLYGON((1000000000000000 -2000000000000000,\
             1000000000000001 1000000000000000,\
             1000000000000002 -2000000000000000,\
             1000000000000000 -2000000000000000))",
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows(vec![shape], &[]),
                space: Space::default(),
            }],
            Space::default(),
        )
        .unwrap();
        let group = &captured.groups[0];
        let origin = 1e15;
        let a = [origin, -2e15].map(ExactRational::from_f64);
        let b = [origin + 1.0, 1e15].map(ExactRational::from_f64);
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let third = one.try_quotient(&ExactRational::from_f64(3.0)).unwrap();
        let equal = |left: &[ExactRational; 2], right: &[ExactRational; 2]| {
            left.iter()
                .zip(right)
                .all(|(left, right)| left.try_cmp(right).unwrap().is_eq())
        };
        let mut image = None;
        for interface in &group.geometry.interfaces {
            let start = group.sample_geometry(interface.span, &zero).unwrap();
            let end = group.sample_geometry(interface.span, &one).unwrap();
            let parameter = if equal(&start, &a) && equal(&end, &b) {
                third.try_add(&third).unwrap()
            } else if equal(&start, &b) && equal(&end, &a) {
                third
            } else {
                continue;
            };
            let point = group.sample_geometry(interface.span, &parameter).unwrap();
            let located = group.project_geometry(interface.span, &point).unwrap();
            assert!(located.try_cmp(&parameter).unwrap().is_eq());
            assert!(point[1].is_zero());
            image = Some((interface.span, parameter));
            break;
        }
        let (span, parameter) = image.expect("the original sloping interface survives capture");
        let grid =
            crate::geometry::TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 256).unwrap();
        let [x, y] = group
            .render
            .coordinates
            .with_request(|coordinates| {
                crate::geometry::space_conversion::TileSampling::new(coordinates, &grid)
                    .sample_exact(
                        &group.sample_geometry(span, &parameter)?,
                        crate::geometry::ZOrdinate(None),
                    )
            })
            .unwrap();
        let expected = ExactRational::from_f64(512.0)
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        assert!(x.try_cmp(&expected).unwrap().is_eq());
        assert!(y.try_cmp(&ExactRational::from_f64(128.0)).unwrap().is_eq());
    }

    #[rstest::rstest]
    #[case::planar(GeometryModel::Planar)]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and spherical construction"
    )]
    fn capture_rejects_original_stored_t_junctions(#[case] model: GeometryModel) {
        let space = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), model).unwrap();
        let matching = [
            "POLYGON((0 0,2 0,2 1,0 1,0 0))",
            "POLYGON((2 0,3 0,3 1,2 1,2 0))",
        ]
        .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let matching = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: if model == GeometryModel::Planar {
                    rows(matching.into(), &[])
                } else {
                    rows(matching.into(), &[]).with_directed_regions()
                },
                space: space.clone(),
            }],
            space.clone(),
        )
        .unwrap();
        let geometry = &matching.groups[0].geometry;
        let mut shared = 0_usize;
        for interface in &geometry.interfaces {
            if let [Some(left), Some(right)] = interface_rows(geometry, interface.span) {
                assert_ne!(left, right);
                shared = shared.wrapping_add(1);
                let forward = u32::try_from(interface.span).unwrap().wrapping_mul(2);
                for (row, dart) in [(left, forward), (right, forward ^ 1)] {
                    let ArealLayout::Boundaries(walks) = &geometry.rows[row].areal else {
                        panic!("an incident recipient retains its original boundary walk");
                    };
                    assert!(walks.iter().any(|(_, walk)| walk.darts().contains(&dart)));
                    assert!(
                        !walks
                            .iter()
                            .any(|(_, walk)| walk.darts().contains(&(dart ^ 1)))
                    );
                }
            }
        }
        assert!(
            shared > 0,
            "occupied-union selection must not erase the shared interface"
        );
        // Both rows are valid and their interiors are disjoint. Only the second
        // row stores the midpoint of the common meridian; joint noding must not
        // turn that raw mismatch into an admitted coverage.
        let shapes = [
            "POLYGON((0 0,2 0,2 1,0 1,0 0))",
            "POLYGON((2 0,3 0,3 1,2 1,2 0.5,2 0))",
        ]
        .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let result = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: if model == GeometryModel::Planar {
                    rows(shapes.into(), &[])
                } else {
                    rows(shapes.into(), &[]).with_directed_regions()
                },
                space: space.clone(),
            }],
            space,
        );
        let Err(BatchError::Batch(error)) = result else {
            panic!("native subdivision must preserve the original interface mismatch");
        };
        assert!(
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ),
            "the original stored-node mismatch must remain a coverage error: {error:?}"
        );
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and spherical construction"
    )]
    fn capture_checks_full_occupancy_without_boundary_records(#[case] model: GeometryModel) {
        let space = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), model).unwrap();
        let batch = |count| CoverageBatch {
            rows: rows(vec![Shape::Polygon(Polygon::full()); count], &[]),
            space: space.clone(),
        };
        let single = CapturedCoverage::capture(vec![batch(1)], space.clone()).unwrap();
        assert_eq!(single.groups[0].source.catalog().edge_count(), 0);
        assert!(single.groups[0].geometry.interfaces.is_empty());
        assert!(matches!(
            single.groups[0].geometry.rows[0].areal,
            ArealLayout::Full
        ));
        let Err(BatchError::Batch(error)) =
            CapturedCoverage::capture(vec![batch(2)], space.clone())
        else {
            panic!("two original Full rows overlap despite having no boundary records");
        };
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
        ));
    }

    #[rstest::rstest]
    #[case::planar(GeometryModel::Planar)]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS and spherical construction"
    )]
    fn capture_rejects_intrinsic_ring_crossing_in_a_single_row(#[case] model: GeometryModel) {
        let space = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), model).unwrap();
        let shape = crate::io::parse_wkt("POLYGON((0 0,2 2,0 2,2 0,0 0))").unwrap();
        let result = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: if model == GeometryModel::Planar {
                    rows(vec![shape], &[])
                } else {
                    rows(vec![shape], &[]).with_directed_regions()
                },
                space: space.clone(),
            }],
            space,
        );
        let Err(BatchError::Batch(error)) = result else {
            panic!("one occupied row is not proof of polygon-local validity");
        };
        assert!(
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage { .. })
            ),
            "the self-crossing original must remain a coverage error: {error:?}"
        );
    }
}
