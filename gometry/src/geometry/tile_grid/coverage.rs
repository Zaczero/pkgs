//! Shared-grid geometry with original-path eligibility at surviving final sites.
//!
//! The input is continuous tile geometry, not serialized Shapes. Anchor insertion,
//! joint hot-pixel routing and polygonization share the ordinary grid owner.
//! Returned geometry stays provisional until its source owner completes native
//! original-field work; rectangle guards and erased sites have no field requests.

use super::{ExactPoint, GridCoordinate, GridPoint, TileGrid};
use crate::error::Result;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::{ExactRational, ExpansionBudget, Shape};

/// One source-established polygon component in continuous tile coordinates.
///
/// The first ring is its shell; following rings are its holes. Different rows may
/// share the same canonical image sequence, traversed in opposite directions.
pub(in crate::geometry) struct CoveragePolygonPaths {
    /// Original logical feature slot, never a generated polygon index.
    pub(in crate::geometry) row: usize,
    /// Original polygon-member scope within that row. Disconnected restricted
    /// components and periodic copies retain this SAME owner-issued identity.
    pub(in crate::geometry) member: usize,
    /// Closed source-established walks, before anchor insertion and pixel routing.
    pub(in crate::geometry) rings: Vec<Vec<[ExactRational; 2]>>,
}

/// Original-member linework eligible at surviving sites but absent from fill.
///
/// Cancelled incident pieces and nonvisible neighboring linework share the same
/// hot-pixel pass. They add no occupied face or original member of their own.
pub(in crate::geometry) struct CoverageEligibilityPath {
    pub(in crate::geometry) row: usize,
    pub(in crate::geometry) member: usize,
    pub(in crate::geometry) points: Vec<[ExactRational; 2]>,
}

/// Original input edge and its exact interval behind an anchored edge.
pub(in crate::geometry) struct GridSourceEdge {
    /// Edge ordinal in the corresponding original input path.
    pub(in crate::geometry) input_edge: usize,
    /// Increasing input-edge fractions; these are geometric seeds, not qualified
    /// original-record parameters or literal endpoint credit.
    pub(in crate::geometry) parameters: [ExactRational; 2],
}

/// One actual incident path edge at a surviving final output site.
///
/// Consecutive edges may address the same output vertex. Their eligibility is
/// retained independently; contributor deduplication belongs to original records.
pub(in crate::geometry) struct GridSourceVisit {
    /// Original input path: line order, or flattened polygon/ring order followed
    /// by independent eligibility-path order. Periodic copies retain this ID.
    pub(in crate::geometry) path: usize,
    /// Anchored edge; resolve through `RoutedGridGeometry::origins`.
    pub(in crate::geometry) edge: usize,
    /// Exact shared integer site, usable across rebuilt output rings.
    pub(in crate::geometry) point: GridPoint,
    /// Geometric fraction on the original input edge, before clipping/anchors.
    ///
    /// This is a source-sampling seed, not a qualified original field parameter.
    /// An endpoint value grants no literal endpoint credit on its own.
    pub(in crate::geometry) parameter: ExactRational,
    /// Actual pixel images of the anchored edge's start/end.
    ///
    /// These flags do not grant original endpoint credit: an anchor or generated
    /// subpath endpoint still requires its original binding and parameter tag.
    pub(in crate::geometry) endpoints: [bool; 2],
}

/// A routed candidate whose parameter is evaluated only if its recipient survives.
pub(super) struct GridSourceCandidate<'a> {
    /// Original input path in this invocation's source directory.
    pub(super) path: usize,
    /// Anchor interval in that path's origin directory.
    pub(super) edge: usize,
    /// Routed pixel awaiting recipient/member liveness.
    pub(super) point: GridPoint,
    /// This anchor interval's actual endpoint pixel images.
    pub(super) endpoints: [bool; 2],
    /// Actual translated anchor geometry, before pixel rounding.
    pub(super) carrier: [&'a ExactPoint; 2],
    /// Exact interval on the original, untranslated input edge.
    pub(super) origin: &'a GridSourceEdge,
}

impl GridSourceCandidate<'_> {
    /// Recover this surviving pixel's geometric seed on the unclipped input edge.
    pub(super) fn finish(&self) -> Result<GridSourceVisit> {
        let local = project_rational_segment(
            &self.carrier.map(|point| point.0.clone()),
            &self.point.each_ref().map(GridCoordinate::rational),
        )?;
        let [start, end] = &self.origin.parameters;
        let parameter = start.try_add(&end.try_subtract(start)?.try_product(&local)?)?;
        Ok(GridSourceVisit {
            path: self.path,
            edge: self.edge,
            point: self.point.clone(),
            parameter,
            endpoints: self.endpoints,
        })
    }
}

/// Final row sites and surviving input polygon scopes for field eligibility.
#[derive(Default)]
pub(super) struct GridRecipientSupport {
    pub(super) sites: Vec<GridPoint>,
    /// Sorted live original-member identities, not one flag per generated piece.
    pub(super) members: Vec<usize>,
}

/// Published grid shape (or missing slot) and its collapse diagnostic.
pub(in crate::geometry) type GridCoverageRow = (Option<Shape>, bool);

/// Provisional grid geometry and source candidates for its final recipients.
///
/// This carries no claim about coordinate-operation or coverage admission.
/// Completed point images need no late source metadata. Polygon source visits
/// retain eligible original-Z work which must finish before row publication.
pub(in crate::geometry) struct RoutedGridGeometry {
    /// Final logical-row geometry and grid-collapse diagnostics, in row order.
    pub(in crate::geometry) rows: Vec<GridCoverageRow>,
    /// Per-input-path bindings, indexed by anchored edge.
    pub(in crate::geometry) origins: Vec<Vec<GridSourceEdge>>,
    /// Actual source candidates only from surviving input polygon scopes and at
    /// final row sites. Source-free rectangle edges and erased members are excluded.
    pub(in crate::geometry) visits: Vec<GridSourceVisit>,
    /// Open exclusions and required surviving visit counts by input path/edge.
    /// None means the router did not prove this relation (including periodic copies).
    pub(in crate::geometry) no_open_links: Option<Vec<Vec<Option<GridOpenExclusion>>>>,
}

impl RoutedGridGeometry {
    /// Original input edge and anchor interval for a visit issued by this route.
    #[expect(
        clippy::indexing_slicing,
        reason = "the router only publishes path and anchored-edge IDs from its origin rows"
    )]
    pub(in crate::geometry) fn visit_origin(&self, visit: &GridSourceVisit) -> &GridSourceEdge {
        &self.origins[visit.path][visit.edge]
    }
}

/// Proof about one actual routed input edge, independent of its field uses.
#[derive(Clone, Copy, Debug)]
pub(in crate::geometry) struct GridOpenExclusion {
    pub(in crate::geometry) surviving_visits: usize,
    /// Actual endpoint images strictly outside the routed clip enclosure.
    pub(in crate::geometry) excluded_ends: [bool; 2],
}

impl TileGrid {
    /// Round complete tile point images without scalar coordinate staging.
    ///
    /// Out-of-viewport points are clipped before format publication; their
    /// eligible fields have already completed at the source image owner.
    /// Input records receive baseline credit; extra periodic images spend the
    /// supplied feature's cumulative allowance before they are materialized.
    pub(in crate::geometry) fn prepare_point_paths(
        &self,
        points: &[[ExactRational; 2]],
        buffer: &ExactRational,
        clip: bool,
        budget: &mut ExpansionBudget,
    ) -> Result<RoutedGridGeometry> {
        let shape = self.prepare_point_pixels(
            points
                .iter()
                .cloned()
                .map(|point| ExactPoint(point).pixel()),
            buffer,
            clip,
            budget,
        )?;
        Ok(RoutedGridGeometry {
            rows: vec![(shape, false)],
            origins: Vec::new(),
            visits: Vec::new(),
            no_open_links: None,
        })
    }

    /// Route one recipient's continuous line paths with original-edge bindings.
    ///
    /// Coordinates are already downward-positive tile rationals. Target clipping
    /// precedes scalar publication, including off-screen endpoints beyond f64.
    /// Input-path and edge fractions remain geometric seeds; their original
    /// source owner resolves final eligible fields before publishing this result.
    /// Independent completed images begin one feature account here; a retained
    /// source continues its existing account through `prepare_line_members`.
    #[cfg(test)]
    pub(in crate::geometry) fn prepare_line_paths(
        &self,
        paths: Vec<Vec<[ExactRational; 2]>>,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<RoutedGridGeometry> {
        self.prepare_line_members::<true>(
            paths.into_iter().enumerate(),
            buffer,
            clip,
            track_collapse,
            &mut ExpansionBudget::new("MVT", "buffer"),
        )
    }

    /// Route all pieces with their actual original line-member identity.
    ///
    /// A member can have several bank or periodic pieces. It survives once in
    /// the common clipped publication; its pieces cannot borrow another member's
    /// field sites. Input-path indices still name the returned origin directory.
    /// Buffer-driven periodic copies spend `budget` before materialization.
    pub(in crate::geometry) fn prepare_line_members<const SOURCES: bool>(
        &self,
        paths: impl ExactSizeIterator<Item = (usize, Vec<[ExactRational; 2]>)>,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
        budget: &mut ExpansionBudget,
    ) -> Result<RoutedGridGeometry> {
        let mut members = Vec::with_capacity(paths.len());
        let mut points = Vec::with_capacity(paths.len());
        for (member, path) in paths {
            members.push(member);
            points.push(path.into_iter().map(ExactPoint).collect::<Vec<_>>());
        }
        let paths = points;
        #[expect(
            clippy::indexing_slicing,
            reason = "input paths and original members are collected in the same order"
        )]
        let member = |path: usize| members[path];
        let image = if self.world_span.is_none() || !clip {
            super::grid_lines_with::<SOURCES>(
                &paths,
                &self.extent,
                buffer,
                clip,
                track_collapse,
                member,
            )?
        } else {
            let mut translated = Vec::new();
            let mut path_inputs = Vec::new();
            for (input, path) in paths.iter().enumerate() {
                let Some(bounds) = super::exact_path_bounds(path.iter())? else {
                    continue;
                };
                let baseline = self.image_range(&bounds, &ExactRational::zero(), clip)?;
                self.visit_image_shifts(
                    &bounds,
                    buffer,
                    clip,
                    |first, last| {
                        super::work::charge_image_growth(
                            first,
                            last,
                            baseline.as_ref(),
                            path.len(),
                            budget,
                        )
                        .map(|_| ())
                    },
                    |shift| {
                        translated.push(translate_path(path, &shift)?);
                        path_inputs.push(input);
                        Ok(())
                    },
                )?;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "each translated path records its original input when it is emitted"
            )]
            let visit_member = |image: usize| member(path_inputs[image]);
            let mut image = super::grid_lines_with::<SOURCES>(
                &translated,
                &self.extent,
                buffer,
                clip,
                track_collapse,
                visit_member,
            )?;
            if SOURCES {
                image.origins = remap_periodic_sources(
                    image.origins,
                    &mut image.visits,
                    &path_inputs,
                    paths.len(),
                );
            }
            image
        };
        Ok(RoutedGridGeometry {
            rows: vec![(super::finish_grid_lines(image.paths)?, image.collapsed)],
            origins: image.origins,
            visits: image.visits,
            no_open_links: None,
        })
    }

    /// Jointly route source-bound continuous tile paths for all logical rows.
    ///
    /// Ring/path indices follow input polygon/ring order, then `eligibility`
    /// input order. Extra paths add hot pixels and field candidates but no
    /// occupied support; their original member must survive independently.
    /// Input rows have already been admitted by the coverage owner. The same
    /// arithmetic and polygonizer serve ordinary and retained coverage paths.
    /// Additional buffer-driven images, including field-only nominations, spend
    /// their original feature's supplied cumulative account before copying.
    #[cfg(test)]
    pub(in crate::geometry) fn prepare_coverage_paths(
        &self,
        polygons: Vec<CoveragePolygonPaths>,
        eligibility: Vec<CoverageEligibilityPath>,
        row_count: usize,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
        budgets: super::GridFeatureBudgets<'_>,
    ) -> Result<RoutedGridGeometry> {
        self.prepare_coverage_paths_proving_open(
            polygons,
            eligibility,
            row_count,
            buffer,
            clip,
            track_collapse,
            false,
            budgets,
        )
    }

    pub(in crate::geometry) fn prepare_coverage_paths_proving_open(
        &self,
        polygons: Vec<CoveragePolygonPaths>,
        eligibility: Vec<CoverageEligibilityPath>,
        row_count: usize,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
        prove_open: bool,
        mut budgets: super::GridFeatureBudgets<'_>,
    ) -> Result<RoutedGridGeometry> {
        let mut groups = Vec::with_capacity(polygons.len());
        let mut paths = Vec::new();
        let periodic = self.world_span.is_some() && clip;
        let mut path_inputs = Vec::new();
        let mut input_count = 0_usize;
        for polygon in polygons {
            let rings = polygon
                .rings
                .into_iter()
                .map(|ring| ring.into_iter().map(ExactPoint).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            let first_input = input_count;
            input_count = input_count.wrapping_add(rings.len());
            if !periodic {
                groups.push(super::PolygonPathGroup {
                    row: polygon.row,
                    member: polygon.member,
                    rings: rings.len(),
                });
                paths.reserve(rings.len());
                paths.extend(rings);
                continue;
            }
            let Some(bounds) = super::exact_path_bounds(rings.iter().flatten())? else {
                continue;
            };
            let points = rings.iter().try_fold(0_usize, |count, ring| {
                count
                    .checked_add(ring.len())
                    .ok_or(crate::error::ResourceError::SizeOverflow)
            })?;
            let baseline = self.image_range(&bounds, &ExactRational::zero(), clip)?;
            self.visit_image_shifts(
                &bounds,
                buffer,
                clip,
                |first, last| {
                    super::work::charge_image_growth(
                        first,
                        last,
                        baseline.as_ref(),
                        points,
                        budgets.feature(polygon.row),
                    )
                    .map(|_| ())
                },
                |shift| {
                    groups.push(super::PolygonPathGroup {
                        row: polygon.row,
                        member: polygon.member,
                        rings: rings.len(),
                    });
                    paths.reserve(rings.len());
                    path_inputs.reserve(rings.len());
                    for (ring, input) in rings.iter().zip(first_input..input_count) {
                        paths.push(translate_path(ring, &shift)?);
                        path_inputs.push(input);
                    }
                    Ok(())
                },
            )?;
        }
        let mut extra = Vec::with_capacity(eligibility.len());
        for field in eligibility {
            let points = field.points.into_iter().map(ExactPoint).collect::<Vec<_>>();
            let input = input_count;
            input_count = input_count.wrapping_add(1);
            if !periodic {
                extra.push((field.row, field.member, points));
                continue;
            }
            let Some(bounds) = super::exact_path_bounds(points.iter())? else {
                continue;
            };
            let baseline = self.image_range(&bounds, &ExactRational::zero(), clip)?;
            self.visit_image_shifts(
                &bounds,
                buffer,
                clip,
                |first, last| {
                    super::work::charge_image_growth(
                        first,
                        last,
                        baseline.as_ref(),
                        points.len(),
                        budgets.feature(field.row),
                    )
                    .map(|_| ())
                },
                |shift| {
                    extra.push((field.row, field.member, translate_path(&points, &shift)?));
                    path_inputs.push(input);
                    Ok(())
                },
            )?;
        }
        let mut image = self.prepare_polygon_paths::<true>(
            super::PolygonPathInput {
                groups,
                paths,
                eligibility: extra,
            },
            row_count,
            buffer,
            clip,
            track_collapse,
            prove_open,
        )?;
        if periodic {
            image.origins =
                remap_periodic_sources(image.origins, &mut image.visits, &path_inputs, input_count);
        }
        Ok(image)
    }
}

/// Restore original input paths after periodic images share one grid pass.
fn remap_periodic_sources(
    images: Vec<Vec<GridSourceEdge>>,
    visits: &mut [GridSourceVisit],
    path_inputs: &[usize],
    input_count: usize,
) -> Vec<Vec<GridSourceEdge>> {
    debug_assert_eq!(images.len(), path_inputs.len());
    let mut origins = std::iter::repeat_with(Vec::new)
        .take(input_count)
        .collect::<Vec<Vec<_>>>();
    let mut offsets = Vec::with_capacity(path_inputs.len());
    for (&input, edges) in path_inputs.iter().zip(images) {
        #[expect(
            clippy::indexing_slicing,
            reason = "an emitted image retains the input path that owns its returned origin row"
        )]
        let original = &mut origins[input];
        offsets.push(original.len());
        original.extend(edges);
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "visits name routed images, aligned with their input paths and origin offsets"
    )]
    let image_origin = |image: usize| (path_inputs[image], offsets[image]);
    for visit in visits {
        let (input, offset) = image_origin(visit.path);
        visit.path = input;
        visit.edge = visit.edge.wrapping_add(offset);
    }
    origins
}

/// Translate represented tile paths without changing their source fractions.
fn translate_path(path: &[ExactPoint], shift: &ExactRational) -> Result<Vec<ExactPoint>> {
    path.iter()
        .map(|point| {
            if shift.is_zero() {
                Ok(point.clone())
            } else {
                Ok(ExactPoint([point.0[0].try_add(shift)?, point.0[1].clone()]))
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn same_grid_position(actual: [f64; 2], requested: [f64; 2]) -> bool {
        actual
            .into_iter()
            .zip(requested)
            .all(|(a, b)| crate::geometry::same_topological_coordinate(a, b))
    }

    fn rounded_at(visit: &GridSourceVisit, point: [f64; 2]) -> bool {
        same_grid_position(
            visit.point.each_ref().map(|axis| axis.rounded().unwrap()),
            point,
        )
    }

    fn feature_budgets(rows: usize) -> Vec<Option<ExpansionBudget>> {
        vec![Some(ExpansionBudget::new("MVT", "buffer")); rows]
    }

    #[test]
    fn clipped_tail_lends_no_open_link_but_keeps_its_own_endpoint_visit() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let ring = [
            [2.0, 1.0],
            [2.0, 4.125],
            [2.0, 7.0],
            [3.0, 7.0],
            [3.0, 1.0],
            [2.0, 1.0],
        ];
        let mut rows = feature_budgets(1);
        let image = grid
            .prepare_coverage_paths_proving_open(
                vec![polygon(0, 0, &ring)],
                Vec::new(),
                1,
                &ExactRational::zero(),
                true,
                true,
                true,
                super::super::GridFeatureBudgets::Rows(&mut rows),
            )
            .unwrap();
        let proof = &image.no_open_links.as_ref().unwrap()[0];
        assert!(
            proof[0].is_none(),
            "the adjacent extracted link keeps its open duty"
        );
        assert_eq!(
            proof[1].map(|receipt| receipt.surviving_visits),
            Some(1),
            "the tail is only an endpoint in the clipped row"
        );
        assert_eq!(proof[1].unwrap().excluded_ends, [false, true]);
        let endpoint = image
            .visits
            .iter()
            .find(|v| image.visit_origin(v).input_edge == 1)
            .unwrap();
        assert!(endpoint.endpoints[0]);
        assert!(!endpoint.endpoints[1]);
    }

    #[test]
    fn periodic_polygon_copy_accounts_follow_actual_logical_rows() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let ring = [[0.25, 1.0], [3.75, 1.0], [3.75, 3.0], [0.25, 3.0], [
            0.25, 1.0,
        ]];
        let mut first = ExpansionBudget::new("MVT", "buffer");
        first
            .add(first.remaining().checked_sub(10).unwrap())
            .unwrap();
        let mut shared = first.clone();
        let mut rows = [Some(first.clone()), None, Some(first)];
        let image = grid
            .prepare_coverage_paths(
                vec![polygon(0, 0, &ring), polygon(2, 0, &ring)],
                Vec::new(),
                3,
                &ExactRational::from_f64(4.0),
                true,
                false,
                super::super::GridFeatureBudgets::Rows(&mut rows),
            )
            .unwrap();
        assert!(image.rows[0].0.is_some());
        assert!(image.rows[1].0.is_none());
        assert!(image.rows[2].0.is_some());
        assert_eq!(rows[0].as_ref().unwrap().remaining(), 0);
        assert!(rows[1].is_none());
        assert_eq!(rows[2].as_ref().unwrap().remaining(), 0);
        let result = grid.prepare_coverage_paths(
            vec![polygon(0, 0, &ring), polygon(2, 0, &ring)],
            Vec::new(),
            3,
            &ExactRational::from_f64(4.0),
            true,
            false,
            super::super::GridFeatureBudgets::Feature(&mut shared),
        );
        let error = result
            .err()
            .expect("native subrows cannot reset one feature's account");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
            )
        ));
        assert_eq!(shared.remaining(), 0);
    }

    #[test]
    fn field_only_periodic_copies_continue_their_original_rows_account() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let mut budget = ExpansionBudget::new("MVT", "buffer");
        budget
            .add(budget.remaining().checked_sub(14).unwrap())
            .unwrap();
        let mut repeated = budget.clone();
        for fields in [1, 2] {
            let work = if fields == 1 {
                &mut budget
            } else {
                &mut repeated
            };
            let result = grid.prepare_coverage_paths(
                vec![polygon(0, 0, &[
                    [0.25, 1.0],
                    [3.75, 1.0],
                    [3.75, 3.0],
                    [0.25, 3.0],
                    [0.25, 1.0],
                ])],
                std::iter::repeat_with(|| CoverageEligibilityPath {
                    row: 0,
                    member: 0,
                    points: [[0.25, 1.0], [3.75, 1.0]]
                        .map(|point| point.map(ExactRational::from_f64))
                        .to_vec(),
                })
                .take(fields)
                .collect(),
                1,
                &ExactRational::from_f64(4.0),
                true,
                false,
                super::super::GridFeatureBudgets::Feature(&mut *work),
            );
            if fields == 1 {
                assert!(result.unwrap().rows[0].0.is_some());
            } else {
                let error = result
                    .err()
                    .expect("another nomination cannot reset row work");
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    )
                ));
            }
            assert_eq!(work.remaining(), 0);
        }
    }

    #[test]
    fn literal_multiline_preparation_uses_the_same_joint_router() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let shape = crate::io::parse_wkt("MULTILINESTRING((0.25 1,3.75 1),(2 1.4,2 3))").unwrap();
        let (Some(Shape::MultiLineString(lines)), collapsed) = grid
            .prepare_shape(&shape, &ExactRational::zero(), true, true)
            .unwrap()
        else {
            panic!("both original line members survive literal grid preparation");
        };
        assert!(!collapsed);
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

    #[test]
    fn periodic_line_members_share_buffer_copy_allowance() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let path = [[0.25, 2.0], [3.75, 2.0]]
            .map(|point| point.map(ExactRational::from_f64))
            .to_vec();
        let mut budget = ExpansionBudget::new("MVT", "buffer");
        budget
            .add(budget.remaining().checked_sub(4).unwrap())
            .unwrap();
        let mut together = budget.clone();
        let image = grid
            .prepare_line_members::<true>(
                vec![(0, path.clone())].into_iter(),
                &ExactRational::from_f64(4.0),
                true,
                false,
                &mut budget,
            )
            .unwrap();
        assert!(image.rows[0].0.is_some());
        assert_eq!(
            budget.remaining(),
            0,
            "two extra copies each contain two points"
        );
        let error = grid
            .prepare_line_members::<true>(
                vec![(0, path.clone()), (1, path.clone())].into_iter(),
                &ExactRational::from_f64(4.0),
                true,
                false,
                &mut together,
            )
            .err()
            .expect("two members must not reset the same feature allowance");
        assert_eq!(together.remaining(), 0);
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
            ),
        ));
        assert!(
            grid.prepare_line_members::<true>(
                vec![(0, path)].into_iter(),
                &ExactRational::from_f64(4.0),
                true,
                false,
                &mut budget,
            )
            .is_err(),
            "a later grid phase must continue the same spent allowance"
        );
    }

    #[test]
    fn mandatory_line_halo_copies_need_no_optional_allowance() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let path = [[0.25, 2.0], [3.75, 2.0]]
            .map(|point| point.map(ExactRational::from_f64))
            .to_vec();
        let mut budget = ExpansionBudget::new("MVT", "buffer");
        budget.add(budget.remaining()).unwrap();
        let image = grid
            .prepare_line_members::<true>(
                vec![(0, path)].into_iter(),
                &ExactRational::zero(),
                true,
                false,
                &mut budget,
            )
            .unwrap();
        assert!(image.rows[0].0.is_some());
        assert_eq!(budget.remaining(), 0);
    }

    #[rstest::rstest]
    #[case::literal(false)]
    #[case::periodic(true)]
    fn line_paths_share_hot_pixel_nominations_before_routing(#[case] periodic: bool) {
        let grid = if periodic {
            TileGrid::xyz(0, 0, 0, 4).unwrap()
        } else {
            TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap()
        };
        let paths = [[[0.25, 3.0], [3.75, 3.0]], [[2.0, 2.6], [2.0, 1.0]]]
            .map(|path| {
                path.map(|point| point.map(ExactRational::from_f64))
                    .to_vec()
            })
            .to_vec();
        let image = grid
            .prepare_line_paths(paths, &ExactRational::zero(), true, true)
            .unwrap();
        let Some(Shape::MultiLineString(lines)) = &image.rows[0].0 else {
            panic!("both original lines survive");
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
            ]],
        );
        let center = image
            .visits
            .iter()
            .find(|visit| visit.path == 0 && rounded_at(visit, [2.0, 3.0]))
            .unwrap();
        assert_eq!(center.parameter.round().unwrap(), 0.5);
        assert_eq!(center.endpoints, [false; 2]);
        assert!(
            image
                .visits
                .iter()
                .any(|visit| visit.path == 1 && visit.endpoints[0])
        );
        assert!(!image.rows[0].1);
    }

    #[test]
    fn line_piece_fields_follow_common_original_member_liveness() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let paths = [
            (7, [[0.25, 1.0], [3.75, 1.0]]),
            (7, [[2.0, 1.0], [2.25, 1.0]]),
            (8, [[2.0, 1.0], [2.25, 1.0]]),
        ]
        .into_iter()
        .map(|(member, points)| {
            (
                member,
                points
                    .map(|point| point.map(ExactRational::from_f64))
                    .to_vec(),
            )
        });
        let image = grid
            .prepare_line_members::<true>(
                paths,
                &ExactRational::zero(),
                true,
                true,
                &mut ExpansionBudget::new("MVT", "buffer"),
            )
            .unwrap();
        assert!(image.rows[0].0.is_some());
        assert!(
            image.rows[0].1,
            "the independent member8 loses its line dimension"
        );
        assert!(
            image.visits.iter().any(|visit| visit.path == 1),
            "member7's collapsed piece retains incidents on its own final line"
        );
        assert!(
            image.visits.iter().all(|visit| visit.path != 2),
            "member8 cannot borrow member7's final sites"
        );
    }

    #[test]
    fn periodic_line_endpoint_fields_share_the_originals_final_publication() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let paths = vec![
            [[0.0, 2.0], [4.0, 2.0]]
                .map(|point| point.map(ExactRational::from_f64))
                .to_vec(),
        ];
        let image = grid
            .prepare_line_paths(paths, &ExactRational::zero(), true, true)
            .unwrap();
        assert!(
            image
                .visits
                .iter()
                .any(|visit| { rounded_at(visit, [0.0, 2.0]) && visit.parameter.is_zero() })
        );
        assert!(
            image
                .visits
                .iter()
                .any(|visit| rounded_at(visit, [0.0, 2.0]) && visit.parameter.is_one()),
            "the endpoint-only periodic copy keeps its own original field use"
        );
        assert_eq!(image.origins.len(), 1);
        assert!(image.visits.iter().all(|visit| visit.path == 0));
        assert!(!image.rows[0].1);
    }

    #[test]
    fn completed_rational_points_clip_before_scalar_publication() {
        let grid = TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap();
        let points = [
            grid.position_exact(&ExactRational::from_f64(0.001), &ExactRational::zero())
                .unwrap(),
            grid.position_exact(&ExactRational::zero(), &ExactRational::zero())
                .unwrap(),
        ];
        points[0][0].round().unwrap_err();
        let image = grid
            .prepare_point_paths(
                &points,
                &ExactRational::zero(),
                true,
                &mut ExpansionBudget::new("MVT", "buffer"),
            )
            .unwrap();
        let (Some(Shape::Point(point)), collapsed) = &image.rows[0] else {
            panic!("the boundary point survives without publishing the off-screen point");
        };
        assert_eq!([point.x, point.y], [0.0, 128.0]);
        assert!(!collapsed);
        assert!(image.visits.is_empty());
        assert!(image.origins.is_empty());
    }

    #[test]
    fn rational_line_clipping_retains_source_fractions_beyond_scalar_tile_range() {
        let grid = TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap();
        let points = [
            grid.position_exact(&ExactRational::from_f64(-0.001), &ExactRational::zero())
                .unwrap(),
            grid.position_exact(&ExactRational::from_f64(0.001), &ExactRational::zero())
                .unwrap(),
        ];
        assert!(points.iter().all(|point| point[0].round().is_err()));
        let image = grid
            .prepare_line_paths(vec![points.into()], &ExactRational::zero(), true, true)
            .unwrap();
        let (Some(Shape::LineString(line)), collapsed) = &image.rows[0] else {
            panic!("the finite clipped interval survives its off-screen endpoints");
        };
        assert!(!collapsed);
        assert_eq!(
            line.iter()
                .map(|point| [point.x, point.y])
                .collect::<Vec<_>>(),
            [[0.0, 128.0], [256.0, 128.0]],
        );
        assert!(!image.visits.is_empty());
        for visit in &image.visits {
            assert_eq!(visit.path, 0);
            let origin = image.visit_origin(visit);
            assert_eq!(origin.input_edge, 0);
            let [start, end] = &origin.parameters;
            assert!(start.try_cmp(&ExactRational::zero()).unwrap().is_gt());
            assert!(end.try_cmp(&ExactRational::one()).unwrap().is_lt());
            assert!(start.try_cmp(end).unwrap().is_lt());
            assert_eq!(start.round().unwrap(), 0.5);
            assert_eq!(end.round().unwrap(), 0.5);
        }
    }

    #[test]
    fn line_source_visits_preserve_clipped_and_visible_returns() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        for (label, points) in [
            ("visible return", [[0.0, 0.0], [2.0, 0.0], [0.0, 0.0], [
                0.0, 2.0,
            ]]),
            ("clipped return", [[0.0, 0.0], [-2.0, -2.0], [0.0, 0.0], [
                2.0, 0.0,
            ]]),
        ] {
            let image = grid
                .prepare_line_paths(
                    vec![
                        points
                            .into_iter()
                            .map(|point| point.map(ExactRational::from_f64))
                            .collect(),
                    ],
                    &ExactRational::zero(),
                    true,
                    false,
                )
                .unwrap();
            let at_origin = image
                .visits
                .iter()
                .filter(|visit| {
                    visit.point.each_ref().map(|value| value.rounded().unwrap()) == [0.0, 0.0]
                })
                .collect::<Vec<_>>();
            assert_eq!(at_origin.len(), 3, "{label}");
            let input_edges = at_origin
                .iter()
                .map(|visit| image.visit_origin(visit).input_edge)
                .collect::<Vec<_>>();
            assert_eq!(input_edges, [0, 1, 2], "{label}");
            assert!(at_origin[0].endpoints[0], "{label}");
            assert!(at_origin[1].endpoints[1], "{label}");
            assert!(at_origin[2].endpoints[0], "{label}");
        }
    }

    #[test]
    fn rational_areal_clipping_keeps_finite_faces_behind_unrepresentable_endpoints() {
        let grid = TileGrid::custom([0.0, -1.0, f64::from_bits(1), 1.0], 256).unwrap();
        let corners = [
            [-0.001, 1.0],
            [0.001, 1.0],
            [0.001, -1.0],
            [-0.001, -1.0],
            [-0.001, 1.0],
        ];
        let ring = corners
            .into_iter()
            .map(|[x, y]| {
                grid.position_exact(&ExactRational::from_f64(x), &ExactRational::from_f64(y))
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(ring.iter().all(|point| point[0].round().is_err()));
        let image = grid
            .prepare_coverage_paths(
                vec![CoveragePolygonPaths {
                    row: 0,
                    member: 0,
                    rings: vec![ring],
                }],
                Vec::new(),
                1,
                &ExactRational::zero(),
                true,
                true,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        let (Some(shape), collapsed) = &image.rows[0] else {
            panic!("the original bounded region covers this finite tile");
        };
        assert!(!collapsed);
        let bounds = shape.bounds().unwrap();
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            [0.0, 0.0, 256.0, 256.0],
        );
        assert!(!image.visits.is_empty());
        assert!(
            image
                .visits
                .iter()
                .all(|visit| { [0, 2].contains(&image.visit_origin(visit).input_edge) })
        );
    }

    #[test]
    fn periodic_point_images_spend_the_same_allowance_across_input_records_and_calls() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let point = [ExactRational::one(), ExactRational::from_f64(2.0)];
        let buffer = ExactRational::from_f64(2.0);
        for batch in [false, true] {
            let mut budget = ExpansionBudget::new("MVT", "buffer");
            budget
                .add(budget.remaining().checked_sub(1).unwrap())
                .unwrap();
            let result = if batch {
                grid.prepare_point_paths(
                    &[point.clone(), point.clone()],
                    &buffer,
                    true,
                    &mut budget,
                )
            } else {
                let image = grid
                    .prepare_point_paths(std::slice::from_ref(&point), &buffer, true, &mut budget)
                    .unwrap();
                let Some(Shape::MultiPoint(points)) = &image.rows[0].0 else {
                    panic!("one original point has two visible periodic images");
                };
                assert_eq!(points.len(), 2);
                assert_eq!(budget.remaining(), 0);
                grid.prepare_point_paths(std::slice::from_ref(&point), &buffer, true, &mut budget)
            };
            let Err(error) = result else {
                panic!("batch={batch}: another input/call cannot reset the feature allowance");
            };
            assert!(
                matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    ),
                ),
                "batch={batch}: another input/call cannot reset the feature allowance"
            );
            assert_eq!(budget.remaining(), 0);
        }
    }

    #[test]
    fn whole_period_endpoint_images_remain_input_proportional_without_extra_allowance() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let mut budget = ExpansionBudget::new("MVT", "buffer");
        budget.add(budget.remaining()).unwrap();
        let image = grid
            .prepare_point_paths(
                &[[ExactRational::zero(), ExactRational::from_f64(2.0)]],
                &ExactRational::zero(),
                true,
                &mut budget,
            )
            .unwrap();
        let Some(Shape::MultiPoint(points)) = &image.rows[0].0 else {
            panic!("both closed periodic endpoint images retain the original point");
        };
        assert_eq!(
            points
                .iter()
                .map(|point| [point.x, point.y])
                .collect::<Vec<_>>(),
            [[0.0, 2.0], [4.0, 2.0]],
        );
        assert_eq!(budget.remaining(), 0);
    }

    #[test]
    fn periodic_point_copy_preflight_precedes_unrepresentable_publication() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let buffer = ExactRational::from_dyadic(
            crate::geometry::ExactDyadic::try_from_u128(false, 1, 2000).unwrap(),
        );
        let mut budget = ExpansionBudget::new("MVT", "buffer");
        let before = budget.remaining();
        let result = grid.prepare_point_paths(
            &[[ExactRational::one(), ExactRational::from_f64(2.0)]],
            &buffer,
            true,
            &mut budget,
        );
        let Err(error) = result else {
            panic!("the exact copy count must be rejected before visiting any image");
        };
        assert!(
            matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
                ),
            ),
            "trying to publish the first enormous integer is already too late"
        );
        assert_eq!(budget.remaining(), before);
    }

    #[test]
    fn collapsed_line_member_does_not_borrow_another_members_final_site() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let paths = [[[0.0, 0.0], [1.0, 1.0]], [[1.1, 1.1], [1.2, 1.2]]]
            .map(|path| {
                path.map(|point| point.map(ExactRational::from_f64))
                    .to_vec()
            })
            .to_vec();
        let image = grid
            .prepare_line_paths(paths, &ExactRational::zero(), false, true)
            .unwrap();
        assert!(image.rows[0].0.is_some());
        assert!(image.rows[0].1);
        assert!(!image.visits.is_empty());
        assert!(image.visits.iter().all(|visit| visit.path == 0));
    }

    #[test]
    fn periodic_line_images_keep_original_edge_parameters() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let image = grid
            .prepare_line_paths(
                vec![vec![
                    [ExactRational::from_f64(4.5), ExactRational::from_f64(2.0)],
                    [ExactRational::from_f64(5.5), ExactRational::from_f64(2.0)],
                ]],
                &ExactRational::zero(),
                true,
                true,
            )
            .unwrap();
        let (Some(Shape::LineString(line)), collapsed) = &image.rows[0] else {
            panic!("the translated original line has visible support");
        };
        assert!(!collapsed);
        assert_eq!(
            line.iter()
                .map(|point| [point.x, point.y])
                .collect::<Vec<_>>(),
            [[1.0, 2.0], [2.0, 2.0]],
        );
        let start = image
            .visits
            .iter()
            .find(|visit| rounded_at(visit, [1.0, 2.0]))
            .unwrap();
        assert_eq!(start.path, 0);
        assert_eq!(image.visit_origin(start).input_edge, 0);
        assert_eq!(start.parameter, ExactRational::from_f64(0.5));
        assert_eq!(start.endpoints, [true, false]);
    }

    #[test]
    fn periodic_polygon_images_keep_original_ring_parameters() {
        let grid = TileGrid::xyz(0, 0, 0, 4).unwrap();
        let image = grid
            .prepare_coverage_paths(
                vec![polygon(0, 17, &[
                    [4.5, 1.0],
                    [5.5, 1.0],
                    [5.5, 2.0],
                    [4.5, 2.0],
                    [4.5, 1.0],
                ])],
                Vec::new(),
                1,
                &ExactRational::zero(),
                true,
                false,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        assert!(image.rows[0].0.is_some());
        let start = image
            .visits
            .iter()
            .find(|visit| {
                image.visit_origin(visit).input_edge == 0 && rounded_at(visit, [1.0, 1.0])
            })
            .unwrap();
        assert_eq!(start.path, 0);
        assert_eq!(start.parameter, ExactRational::from_f64(0.5));
        assert_eq!(start.endpoints, [true, false]);
    }

    fn polygon(row: usize, member: usize, ring: &[[f64; 2]]) -> CoveragePolygonPaths {
        CoveragePolygonPaths {
            row,
            member,
            rings: vec![
                ring.iter()
                    .map(|point| point.map(ExactRational::from_f64))
                    .collect(),
            ],
        }
    }

    #[test]
    fn clip_created_boundary_has_no_unrelated_original_source_candidates() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let geometry = grid
            .prepare_coverage_paths(
                vec![polygon(0, 0, &[
                    [-10.0, -10.0],
                    [10.0, -10.0],
                    [10.0, 10.0],
                    [-10.0, 10.0],
                    [-10.0, -10.0],
                ])],
                Vec::new(),
                1,
                &ExactRational::zero(),
                true,
                true,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        let (Some(shape), collapsed) = &geometry.rows[0] else {
            panic!("the enclosing source occupies the complete clipped tile");
        };
        assert!(!collapsed);
        let bounds = shape.bounds().unwrap();
        assert_eq!(
            (bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()),
            (0.0, 0.0, 4.0, 4.0)
        );
        assert!(!geometry.origins[0].is_empty());
        assert!(
            geometry.visits.is_empty(),
            "clip-only corners must not transform fields on a distant source boundary"
        );
    }

    #[test]
    fn collapsed_row_does_not_borrow_another_recipients_surviving_site() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let geometry = grid
            .prepare_coverage_paths(
                vec![
                    polygon(0, 0, &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [
                        0.0, 0.0,
                    ]]),
                    polygon(1, 0, &[[1.1, 1.1], [1.2, 1.1], [1.2, 1.2], [1.1, 1.2], [
                        1.1, 1.1,
                    ]]),
                ],
                Vec::new(),
                2,
                &ExactRational::zero(),
                false,
                true,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(2)),
            )
            .unwrap();
        assert!(geometry.rows[0].0.is_some());
        assert!(!geometry.rows[0].1);
        assert!(geometry.rows[1].0.is_none());
        assert!(geometry.rows[1].1);
        // Row one's entire image rounds to (1,1), which is a genuine final site
        // of row zero. Global site liveness would leak row one's contributors.
        assert!(!geometry.visits.is_empty());
        assert!(geometry.visits.iter().all(|visit| visit.path == 0));
        for visit in &geometry.visits {
            let origin = geometry.visit_origin(visit);
            assert!(origin.input_edge < 4);
            assert!(
                origin.parameters[0]
                    .try_cmp(&origin.parameters[1])
                    .unwrap()
                    .is_lt()
            );
        }
    }

    #[rstest::rstest]
    #[case::with_collapse_diagnostics(true)]
    #[case::without_collapse_diagnostics(false)]
    fn collapsed_member_does_not_borrow_its_own_rows_surviving_site(#[case] track_collapse: bool) {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let geometry = grid
            .prepare_coverage_paths(
                vec![
                    polygon(0, 0, &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [
                        0.0, 0.0,
                    ]]),
                    polygon(0, 1, &[[1.1, 1.1], [1.2, 1.1], [1.2, 1.2], [1.1, 1.2], [
                        1.1, 1.1,
                    ]]),
                ],
                Vec::new(),
                1,
                &ExactRational::zero(),
                false,
                track_collapse,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        assert!(geometry.rows[0].0.is_some());
        assert_eq!(geometry.rows[0].1, track_collapse);
        assert!(!geometry.visits.is_empty());
        assert!(
            geometry.visits.iter().all(|visit| visit.path == 0),
            "the erased member cannot contribute fields at its sibling's (1,1)"
        );
    }

    #[test]
    fn restricted_pieces_keep_their_original_member_eligibility_scope() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let image = grid
            .prepare_coverage_paths(
                vec![
                    polygon(0, 42, &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [
                        0.0, 0.0,
                    ]]),
                    polygon(0, 42, &[[1.1, 1.1], [1.2, 1.1], [1.2, 1.2], [1.1, 1.2], [
                        1.1, 1.1,
                    ]]),
                ],
                Vec::new(),
                1,
                &ExactRational::zero(),
                false,
                false,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        assert!(image.rows[0].0.is_some());
        assert!(
            image.visits.iter().any(|visit| visit.path == 1),
            "a cancelled restricted piece retains its surviving ORIGINAL member's scope",
        );
    }

    #[rstest::rstest]
    #[case::literal(false)]
    #[case::periodic(true)]
    fn field_only_paths_keep_original_member_liveness_and_input_bindings(#[case] periodic: bool) {
        let grid = if periodic {
            TileGrid::xyz(0, 0, 0, 4).unwrap()
        } else {
            TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap()
        };
        let shift = if periodic { 4.0 } else { 0.0 };
        let field = |member| CoverageEligibilityPath {
            row: 0,
            member,
            points: [[shift, 0.0], [shift - 1.0, 0.0]]
                .map(|point| point.map(ExactRational::from_f64))
                .to_vec(),
        };
        let image = grid
            .prepare_coverage_paths(
                vec![polygon(0, 42, &[
                    [shift, 0.0],
                    [shift + 1.0, 0.0],
                    [shift + 1.0, 1.0],
                    [shift, 1.0],
                    [shift, 0.0],
                ])],
                vec![field(42), field(43)],
                1,
                &ExactRational::zero(),
                true,
                false,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        let shape = image.rows[0]
            .0
            .as_ref()
            .expect("the real original member occupies a square");
        let bounds = shape.bounds().unwrap();
        assert_eq!(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()],
            [0.0, 0.0, 1.0, 1.0],
        );
        let use_at_origin = image
            .visits
            .iter()
            .find(|visit| {
                visit.path == 1
                    && visit.point.each_ref().map(|axis| axis.rounded().unwrap()) == [0.0, 0.0]
            })
            .expect("cancelled incident linework keeps its surviving original-member scope");
        assert_eq!(image.origins[1][use_at_origin.edge].input_edge, 0);
        assert_eq!(use_at_origin.parameter, ExactRational::zero());
        assert!(use_at_origin.endpoints[0]);
        assert!(
            image.visits.iter().all(|visit| visit.path != 2),
            "field-only linework cannot create a surviving member or borrow a sibling's site"
        );
    }

    #[test]
    fn cancelled_member_shell_and_hole_do_not_become_field_recipients() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let shell = polygon(0, 1, &[[1.1, 1.1], [1.9, 1.1], [1.9, 1.9], [1.1, 1.9], [
            1.1, 1.1,
        ]]);
        let hole = polygon(0, 1, &[[1.2, 1.2], [1.8, 1.2], [1.8, 1.8], [1.2, 1.8], [
            1.2, 1.2,
        ]]);
        let geometry = grid
            .prepare_coverage_paths(
                vec![
                    polygon(0, 0, &[[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [
                        0.0, 0.0,
                    ]]),
                    CoveragePolygonPaths {
                        row: 0,
                        member: 1,
                        rings: shell.rings.into_iter().chain(hole.rings).collect(),
                    },
                ],
                Vec::new(),
                1,
                &ExactRational::zero(),
                false,
                true,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        assert!(geometry.rows[0].0.is_some());
        assert!(
            !geometry.visits.is_empty(),
            "the first member remains a genuine field recipient"
        );
        assert!(
            geometry.visits.iter().all(|visit| visit.path == 0),
            "positive ring windings do not preserve a shell-minus-hole cancellation"
        );
    }

    #[test]
    fn inserted_hot_pixel_keeps_generated_edge_interior_eligibility() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let geometry = grid
            .prepare_coverage_paths(
                vec![
                    polygon(0, 0, &[[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [0.0, 2.0], [
                        0.0, 0.0,
                    ]]),
                    polygon(1, 0, &[[1.0, -1.0], [2.0, -1.0], [2.0, 0.0], [1.0, 0.0], [
                        1.0, -1.0,
                    ]]),
                ],
                Vec::new(),
                2,
                &ExactRational::zero(),
                false,
                false,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(2)),
            )
            .unwrap();
        let mut interior = false;
        let mut endpoints = [false; 2];
        for visit in &geometry.visits {
            if visit.path != 0 || geometry.visit_origin(visit).input_edge != 0 {
                continue;
            }
            let point = visit.point.each_ref().map(|axis| axis.rounded().unwrap());
            if same_grid_position(point, [0.0, 0.0]) {
                assert_eq!(visit.endpoints, [true, false]);
                endpoints[0] = true;
            } else if same_grid_position(point, [1.0, 0.0]) {
                assert_eq!(visit.endpoints, [false, false]);
                interior = true;
            } else {
                assert_eq!(point, [2.0, 0.0]);
                assert_eq!(visit.endpoints, [false, true]);
                endpoints[1] = true;
            }
        }
        assert!(interior);
        assert_eq!(endpoints, [true; 2]);
    }

    #[test]
    fn coalesced_edge_endpoints_keep_both_input_images_in_a_live_member() {
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let geometry = grid
            .prepare_coverage_paths(
                vec![polygon(0, 0, &[
                    [0.1, 0.1],
                    [0.2, 0.1],
                    [2.0, 0.1],
                    [2.0, 2.0],
                    [0.1, 2.0],
                    [0.1, 0.1],
                ])],
                Vec::new(),
                1,
                &ExactRational::zero(),
                false,
                false,
                super::super::GridFeatureBudgets::Rows(&mut feature_budgets(1)),
            )
            .unwrap();
        assert!(geometry.rows[0].0.is_some());
        assert!(
            geometry.visits.iter().any(|visit| {
                visit.path == 0
                    && geometry.visit_origin(visit).input_edge == 0
                    && visit.endpoints == [true, true]
            }),
            "deduplication must retain both endpoint images of the erased short edge"
        );
    }
}
