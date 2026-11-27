use crate::error::Result;
use crate::geometry::coverage::{
    HashMap, coverage_rows, valid_coverage_rows, validate_polygonal_rows, visit_invalid_segments,
};
use crate::geometry::embedding_search::account::{EvaluationBudget, EvaluationOnly};
use crate::geometry::overlay::{ExactSourceInventory, overlay_declared_axes};
use crate::geometry::publication::{
    FinishedGeometry, ProducerReceipt, PublicationCall, PublicationOutcome, PublicationRejection,
    StorageTarget, finish_geographic,
};
use crate::geometry::storage::{GeometryArrayStorage, ValidityMask};
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::{
    CoordSeq, GeometryErrorKind, OverlayOp, Shape, SourceArcContext, carry_overlay_ordinates,
    polygon_parts_to_shape,
};

// --- Cleaning ----------------------------------------------------------------

crate::tokens::token_enum! {
    /// How `coverage_clean` assigns a region covered by more than one row:
    /// to the candidate sharing the longest border with it, the largest or
    /// smallest candidate by area, or the lowest row index.
    pub(crate) enum CoverageOverlapRule("coverage_clean overlaps", token = none, param = "overlap_rule") {
        LongestBorder = "longest_border",
        MaxArea = "max_area",
        MinArea = "min_area",
        MinIndex = "min_index",
    }
}

crate::tokens::token_from_pyobject!(CoverageOverlapRule);

pub(crate) enum CoverageCleanOutput {
    Shapes(Vec<Shape>),
    Finished(Box<FinishedGeometry>),
}

/// Clean a near-coverage and retain its final geographic storage receipt.
pub(crate) fn coverage_clean_output<S: std::borrow::Borrow<Shape>>(
    rows: &[S],
    grid_size: f64,
    gap_width: f64,
    overlaps: CoverageOverlapRule,
    context: &SourceArcContext<'_, '_>,
    output_frame: crate::Frame,
) -> Result<CoverageCleanOutput> {
    if !(grid_size.is_finite() && grid_size >= 0.0) {
        return Err(GeometryErrorKind::NonNegativeFinite("grid_size", grid_size).into());
    }
    #[cfg(test)]
    let admission_phase =
        crate::test_support::allocation_phase(crate::test_support::AllocationPhase::Admission);
    let mut snapped = Vec::with_capacity(rows.len());
    if grid_size > 0.0 {
        for row in rows {
            snapped.push(row.borrow().snap_to_grid_repaired(
                (grid_size, grid_size),
                (0.0, 0.0),
                crate::geometry::TopologyDomain::Cartesian,
                context,
            )?);
        }
    } else {
        snapped.extend(rows.iter().map(|row| row.borrow().clone()));
    }
    let declared_axes = snapped
        .iter()
        .fold(crate::geometry::CoordinateAxes::XY, |axes, shape| {
            axes.union(shape.axes())
        });

    match context.domain() {
        crate::geometry::TopologyDomain::Geographic(frame) => {
            validate_polygonal_rows(&snapped)?;
            let mut budget = EvaluationBudget::new("coverage_clean", 0)?;
            let mut work = EvaluationOnly::new(&mut budget);
            let analysis = crate::geometry::analyze_geographic_coverage_with_work(
                &snapped,
                frame,
                gap_width,
                "coverage_clean",
                &mut work,
            )?;
            let has_overlaps = analysis.has_overlapping_faces();
            let needs_area_ranks = has_overlaps
                && matches!(
                    overlaps,
                    CoverageOverlapRule::MaxArea | CoverageOverlapRule::MinArea
                );
            let needs_metric = needs_area_ranks
                || gap_width > 0.0
                || (has_overlaps && matches!(overlaps, CoverageOverlapRule::LongestBorder));
            let metric = if needs_metric {
                let metric_access = context.metric_access().ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "geographic coverage ranking requires the operation's CRS metric".into(),
                    )
                })?;
                Some(metric_access()?)
            } else {
                None
            };
            let row_surface_areas = if needs_area_ranks {
                let metric = metric.ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "geographic area ranking is missing the operation's CRS metric".into(),
                    )
                })?;
                Some(
                    snapped
                        .iter()
                        .map(|shape| crate::crs::chart_shape_area(metric, shape, frame))
                        .collect::<Result<Vec<_>>>()?,
                )
            } else {
                None
            };
            let selection = analysis.assign_cleaning_faces(
                row_surface_areas.as_deref(),
                gap_width,
                overlaps,
                metric,
                &mut work,
            )?;
            drop(row_surface_areas);
            let labels_preserve_sources =
                analysis.face_rows.iter().zip(&selection.owners).all(
                    |(source_rows, selected_row)| match source_rows.as_slice() {
                        [] => selected_row.is_none(),
                        [source_row] => selected_row == &Some(*source_row),
                        _ => false,
                    },
                ) && selection.gap_assignments.iter().all(|&assigned| !assigned);

            // Cleaning an already-valid coverage is an identity operation.
            // Preserve its original coordinate bits and ring presentation.
            if analysis.is_valid() && labels_preserve_sources {
                return Ok(CoverageCleanOutput::Shapes(snapped));
            }

            #[cfg(test)]
            drop(admission_phase);
            let receipt = analysis.coverage_drawing_receipt(
                &selection,
                &rows
                    .iter()
                    .map(|row| row.borrow().axes())
                    .collect::<Vec<_>>(),
                context,
                StorageTarget::Array,
                &mut work,
            )?;
            drop((analysis, selection));
            match finish_geographic(
                PublicationCall::new(
                    ProducerReceipt::ProducerDrawing(receipt),
                    output_frame,
                    &mut budget,
                ),
                StorageTarget::Array,
            )? {
                PublicationOutcome::Pass(finished) => {
                    Ok(CoverageCleanOutput::Finished(Box::new(finished)))
                },
                PublicationOutcome::Reject(PublicationRejection::ProducerDrawing(images)) => {
                    Err(GeometryErrorKind::Invalid(
                        format!(
                            "final coverage-clean storage changed {} producer literal images",
                            images.len()
                        )
                        .into(),
                    )
                    .into())
                },
                PublicationOutcome::Reject(_) => Err(GeometryErrorKind::Invalid(
                    "coverage-clean finisher returned a different producer rejection family".into(),
                )
                .into()),
            }
        },
        crate::geometry::TopologyDomain::Cartesian => {
            let prepared = coverage_rows(&snapped, gap_width)?;
            if !visit_invalid_segments(&prepared, gap_width, |_, _| true)? {
                return Ok(CoverageCleanOutput::Shapes(snapped));
            }
            drop(prepared);
            let row_areas: Vec<_> = snapped.iter().map(Shape::area).collect();
            #[cfg(test)]
            drop(admission_phase);
            #[cfg(test)]
            let source_staging_phase = crate::test_support::allocation_phase(
                crate::test_support::AllocationPhase::SourceStaging,
            );
            let inventory = ExactSourceInventory::from_shapes(&snapped)?;
            let mut budget =
                crate::geometry::ExpansionBudget::new("coverage_clean", "exact partition");
            let mut partition = inventory.partition(&mut budget)?;
            #[cfg(test)]
            drop(source_staging_phase);
            Ok(CoverageCleanOutput::Shapes(inventory.coverage_clean_rows(
                &mut partition,
                &row_areas,
                gap_width,
                overlaps,
                declared_axes,
                context,
            )?))
        },
    }
}

/// Clean a near-coverage into shapes for native callers.
///
/// Geographic public output consumes the `FinishedGeometry` directly so its
/// checked storage remains the object handed to Python.
#[cfg(test)]
pub(crate) fn coverage_clean<S: std::borrow::Borrow<Shape>>(
    rows: &[S],
    grid_size: f64,
    gap_width: f64,
    overlaps: CoverageOverlapRule,
    context: &SourceArcContext<'_, '_>,
) -> Result<Vec<Shape>> {
    match coverage_clean_output(
        rows,
        grid_size,
        gap_width,
        overlaps,
        context,
        crate::Frame::None,
    )? {
        CoverageCleanOutput::Shapes(shapes) => Ok(shapes),
        CoverageCleanOutput::Finished(finished) => {
            let (rows, _) = (*finished).into_array()?;
            rows.logical_rows()
                .map(|row| match row {
                    crate::geometry::storage::LogicalRow::Present { row, .. } => row.to_shape(),
                    crate::geometry::storage::LogicalRow::Missing { .. } => {
                        Err(GeometryErrorKind::Invalid(
                            "coverage-clean result unexpectedly contains a missing row".into(),
                        )
                        .into())
                    },
                })
                .collect()
        },
    }
}

/// Fast zero-`Shape` Cartesian 2D coverage union directly over identity-mapped
/// packed polygon storage (`PackedStorage::Polygons` with no missing rows and
/// no Z/M ordinates).
///
/// Validates the exact same coverage invariants as [`coverage_union_topo`] —
/// coincident-row rejection, unmatched-edge midpoint location and proper
/// crossing checks, and output validity — while keeping all boundary segments
/// in one flat `Vec<Segment>` and materializing `PreparedPlan` only for the
/// sparse candidate rows bordering unmatched edges. Returns `Ok(None)` to
/// defer to the general `Shape` path for singletons, completely disjoint rows,
/// pinch vertices, or non-identity/nullable/3D storage.
#[expect(
    clippy::iter_over_hash_type,
    reason = "order-independent boolean validity check and edge survivor extraction"
)]
pub(crate) fn coverage_union_packed_polygons_cartesian(
    storage: &GeometryArrayStorage,
    missing: Option<&ValidityMask>,
) -> Result<Option<Shape>> {
    use crate::collections::{try_hash_map, try_hash_map_with_capacity};
    #[cfg(test)]
    use crate::geometry::coverage::validate::record_row_candidate_work;
    use crate::geometry::coverage::validate::{
        CoverageRowIndex, exact_segment_midpoint, segment_crosses_any,
    };
    use crate::geometry::storage::PackedStorage;
    use crate::geometry::{
        Bounds, Loc, PointKey, PreparedPlan, Segment, ShapeData, XY, canonical_f64_bits,
        same_point, undirected_segment_edge_key, xy_bounds_columns,
    };

    if missing.is_some() {
        return Ok(None);
    }
    let GeometryArrayStorage::Packed(PackedStorage::Polygons {
        coords,
        ring_offsets,
        polygon_offsets,
        row_map,
    }) = storage
    else {
        return Ok(None);
    };
    if !row_map.is_identity() || coords.axes().has_z() || coords.axes().has_m() {
        return Ok(None);
    }
    let poly_offs = polygon_offsets.as_slice();
    let row_count = poly_offs.len().saturating_sub(1);
    if row_count < 2 || u32::try_from(row_count).is_err() {
        return Ok(None);
    }
    let xs = coords.xs();
    let ys = coords.ys();
    let rings = ring_offsets.as_slice();

    let mut all_segments: Vec<Segment> = Vec::with_capacity(xs.len());
    let mut seg_ranges: Vec<(usize, usize)> = Vec::with_capacity(row_count);
    let mut row_bounds: Vec<Option<Bounds>> = Vec::with_capacity(row_count);
    let mut incidences: HashMap<(PointKey, PointKey), (Segment, u32, u32)> =
        try_hash_map_with_capacity((xs.len() / 2).max(64))?;
    let mut non_empty_rows = 0_usize;
    let mut any_shared = false;

    for (row_idx, pair) in poly_offs.windows(2).enumerate() {
        let [p_start, p_end] = pair else {
            unreachable!("two-offset windows contain two values");
        };
        let r_start = *p_start as usize;
        let r_end = *p_end as usize;
        let seg_start = all_segments.len();
        if r_start == r_end {
            seg_ranges.push((seg_start, seg_start));
            row_bounds.push(None);
            continue;
        }
        let c_start = *rings.get(r_start).expect("admitted ring start") as usize;
        let c_end = *rings.get(r_end).expect("admitted ring end") as usize;
        if c_start == c_end {
            seg_ranges.push((seg_start, seg_start));
            row_bounds.push(None);
            continue;
        }
        non_empty_rows = non_empty_rows.wrapping_add(1);
        let [minx, miny, maxx, maxy] = xy_bounds_columns(
            xs.get(c_start..c_end).expect("admitted polygon xs"),
            ys.get(c_start..c_end).expect("admitted polygon ys"),
        );
        row_bounds.push(Some(Bounds::new_raw(minx, miny, maxx, maxy)));
        let row_u32 = row_idx as u32;
        for ring_pair in rings
            .get(r_start..=r_end)
            .expect("admitted polygon ring slice")
            .windows(2)
        {
            let [rs, re] = ring_pair else {
                unreachable!("two-offset windows contain two values");
            };
            let rs = *rs as usize;
            let re = *re as usize;
            if re.saturating_sub(rs) < 2 {
                continue;
            }
            let rxs = xs.get(rs..re).expect("admitted ring xs");
            let rys = ys.get(rs..re).expect("admitted ring ys");
            let mut prev = XY::new(
                *rxs.first().expect("ring x0"),
                *rys.first().expect("ring y0"),
            );
            for (&x, &y) in rxs.iter().skip(1).zip(rys.iter().skip(1)) {
                let next = XY::new(x, y);
                if same_point(prev, next) {
                    prev = next;
                    continue;
                }
                let segment = Segment {
                    start: prev,
                    end: next,
                };
                all_segments.push(segment);
                let key = undirected_segment_edge_key(segment);
                incidences
                    .entry(key)
                    .and_modify(|entry| {
                        entry.1 = entry.1.saturating_add(1);
                        any_shared = true;
                    })
                    .or_insert((segment, 1, row_u32));
                prev = next;
            }
        }
        let seg_end = all_segments.len();
        seg_ranges.push((seg_start, seg_end));
    }

    if non_empty_rows < 2 || !any_shared {
        return Ok(None);
    }

    // Coincident-row check (exact same canonical bounds + edge-multiset check).
    {
        let mut by_bounds = try_hash_map_with_capacity(row_count)?;
        let mut duplicate_bounds = try_hash_map()?;
        for (index, &bounds) in row_bounds.iter().enumerate() {
            let Some(bounds) = bounds else { continue };
            let key = [
                canonical_f64_bits(bounds.minx()),
                canonical_f64_bits(bounds.miny()),
                canonical_f64_bits(bounds.maxx()),
                canonical_f64_bits(bounds.maxy()),
            ];
            match by_bounds.entry(key) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(index);
                },
                std::collections::hash_map::Entry::Occupied(slot) => {
                    let existing = *slot.get();
                    match duplicate_bounds.entry(key) {
                        std::collections::hash_map::Entry::Vacant(dup) => {
                            dup.insert(vec![existing, index]);
                        },
                        std::collections::hash_map::Entry::Occupied(mut dup) => {
                            dup.get_mut().push(index);
                        },
                    }
                },
            }
        }
        drop(by_bounds);
        for group in duplicate_bounds.into_values() {
            let mut by_edges = try_hash_map_with_capacity(group.len())?;
            for index in group {
                let &(s0, s1) = seg_ranges.get(index).expect("row seg range");
                let mut edges: Vec<_> = all_segments
                    .get(s0..s1)
                    .expect("row seg slice")
                    .iter()
                    .copied()
                    .map(undirected_segment_edge_key)
                    .collect();
                edges.sort_unstable();
                if by_edges.insert(edges, index).is_some() {
                    return Err(GeometryErrorKind::InvalidCoverage {
                        operation: "coverage_union_all",
                    }
                    .into());
                }
            }
        }
    }

    // Build flat STR index over non-empty row bounds and validate unmatched edges.
    let row_index = (row_count >= 65).then(|| {
        CoverageRowIndex::build(
            row_bounds
                .iter()
                .enumerate()
                .filter_map(|(idx, bounds)| bounds.map(|b| (idx, b))),
            non_empty_rows,
        )
    });

    // Sparse cache of PreparedPlans materialized only for boundary candidate rows.
    let mut plan_cache: HashMap<usize, PreparedPlan> = try_hash_map()?;
    let check_candidate = |segment: Segment,
                           midpoint: &[ExactDyadic; 3],
                           candidate_row: usize,
                           plan_cache: &mut HashMap<usize, PreparedPlan>|
     -> Result<bool> {
        let plan = match plan_cache.entry(candidate_row) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let shape = storage.row(candidate_row).to_shape()?;
                let data = ShapeData::new(shape);
                data.seed_bounds(row_bounds.get(candidate_row).copied().flatten());
                entry.insert(PreparedPlan::new(data))
            },
        };
        if plan.locate_exact(midpoint)?.location != Loc::Exterior {
            return Ok(true);
        }
        let &(s0, s1) = seg_ranges.get(candidate_row).expect("candidate seg range");
        let other_segs = all_segments
            .get(s0..s1)
            .expect("candidate seg slice");
        Ok(segment_crosses_any(segment, other_segs))
    };

    let mut survivors = Vec::new();
    let mut has_high_multiplicity = false;
    for &(segment, count, owner_row) in incidences.values() {
        if count == 2 {
            continue;
        }
        if count == 1 {
            survivors.push(segment);
        } else {
            has_high_multiplicity = true;
        }
        let owner = owner_row as usize;
        let query = Bounds::new_raw(
            segment.start.x.min(segment.end.x),
            segment.start.y.min(segment.end.y),
            segment.start.x.max(segment.end.x),
            segment.start.y.max(segment.end.y),
        );
        let mut midpoint_cache = None;
        let offending = if let Some(index) = &row_index {
            let flow = index.for_each_intersecting(query, |candidate_row, _bounds| {
                #[cfg(test)]
                record_row_candidate_work();
                if candidate_row != owner {
                    let midpoint = match &midpoint_cache {
                        Some(mid) => mid,
                        None => midpoint_cache.insert(exact_segment_midpoint(segment)?),
                    };
                    if check_candidate(segment, midpoint, candidate_row, &mut plan_cache)? {
                        return Ok(std::ops::ControlFlow::Break(()));
                    }
                }
                Ok::<_, crate::error::Error>(std::ops::ControlFlow::Continue(()))
            })?;
            flow.is_break()
        } else {
            let mut found = false;
            for (candidate_row, &bounds) in row_bounds.iter().enumerate() {
                #[cfg(test)]
                record_row_candidate_work();
                if candidate_row != owner && bounds.is_some_and(|b| b.intersects(query)) {
                    let midpoint = match &midpoint_cache {
                        Some(mid) => mid,
                        None => midpoint_cache.insert(exact_segment_midpoint(segment)?),
                    };
                    if check_candidate(segment, midpoint, candidate_row, &mut plan_cache)? {
                        found = true;
                        break;
                    }
                }
            }
            found
        };
        if offending {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "coverage_union_all",
            }
            .into());
        }
    }

    if survivors.is_empty() {
        return Ok(Some(Shape::empty_polygon()));
    }
    if !has_high_multiplicity
        && let Some(shape) = fast_dissolve_survivors(&survivors)?
    {
        return Ok(Some(shape));
    }
    Ok(None)
}

/// Dissolve a valid geographic coverage from its original Q source roots when
/// raw bounds cross the longitude seam.
pub(crate) fn coverage_union_topo<S: std::borrow::Borrow<Shape>>(
    coverage: &[S],
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    let domain = context.domain();
    let crate::geometry::TopologyDomain::Geographic(frame) = domain else {
        return coverage_union_inner(coverage, context);
    };
    if coverage.iter().all(|row| {
        let shape = row.borrow();
        shape.bounds().is_some_and(|bounds| {
            crate::geometry::raw_coordinate_bounds_are_sound_in_frame(Some(shape), bounds, frame)
        })
    }) {
        return coverage_union_inner(coverage, context);
    }
    coverage_union_geographic(coverage, frame, context)
}

fn coverage_union_inner<S: std::borrow::Borrow<Shape>>(
    coverage: &[S],
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    // The fast dissolve is correct only for valid coverages. Validate at the
    // public kernel boundary instead of exposing an unchecked footgun.
    let prepared = valid_coverage_rows(coverage, "coverage_union_all")?;
    let source_refs: Vec<_> = coverage.iter().map(std::borrow::Borrow::borrow).collect();
    // Preserve the singleton identity path: one polygon is already the union
    // (bit-identical presentation of the input).
    let mut sole: Option<&crate::geometry::Polygon> = None;
    let mut multi = false;
    for row in &prepared.rows {
        match row.shape {
            Shape::Polygon(polygon) => {
                if sole.is_some() {
                    multi = true;
                    break;
                }
                sole = Some(polygon);
            },
            Shape::MultiPolygon(polygons) => {
                let Some(polygon) = polygons.first() else {
                    continue;
                };
                if polygons.len() > 1 || sole.is_some() {
                    multi = true;
                    break;
                }
                sole = Some(polygon);
            },
            // Empties contribute no regions; non-polygonal rows are rejected by
            // coverage_rows before we get here.
            Shape::Empty(..) => {},
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::GeometryCollection(_) => {
                unreachable!("coverage rows admit only polygonal shapes")
            },
        }
    }
    if !multi {
        let shape = sole.map_or_else(Shape::empty_polygon, |polygon| {
            Shape::Polygon(polygon.clone())
        });
        if context.domain().is_geographic() && !shape.is_empty() {
            return Ok(shape);
        }
        if context.domain().is_geographic() {
            return Ok(empty_coverage_union(&source_refs));
        }
        return carry_overlay_ordinates(shape, &source_refs, OverlayOp::Union, false, context);
    }
    // If validation found no repeated edge, rows are pairwise disjoint except
    // for legal point touches. Their input polygon parts already are the
    // union, so skip sorting and rebuilding an arrangement for this common
    // sparse-coverage case.
    if prepared
        .edge_incidences
        .values()
        .all(|&(_, count, _)| count == 1)
        && prepared.rows.iter().try_fold(true, |ok, row| {
            Ok::<_, crate::error::Error>(ok && row.shape.validate()?.is_none())
        })?
    {
        let mut parts = Vec::with_capacity(prepared.rows.len());
        for row in &prepared.rows {
            match row.shape {
                Shape::Polygon(polygon) => parts.push(polygon.clone()),
                Shape::MultiPolygon(polygons) => {
                    parts.extend(polygons.iter().cloned());
                },
                Shape::Empty(..) => {},
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::GeometryCollection(_) => {
                    unreachable!("coverage rows admit only polygonal shapes")
                },
            }
        }
        if context.domain().is_geographic() {
            let Some(first) = parts.first() else {
                return Ok(empty_coverage_union(&source_refs));
            };
            if !first.axes().has_z()
                && !first.axes().has_m()
                && parts.iter().all(|polygon| polygon.axes() == first.axes())
            {
                return Ok(Shape::narrow_polygons(first.axes(), parts));
            }
            return coverage_union_geographic_ordinary(&source_refs, context);
        }
        // The direct path already proves these parts are the complete union.
        // Make only its temporary payload homogeneous; keep source_refs intact
        // so carry_overlay_ordinates remains the owner of ordinate retention.
        let parts = if parts.first().is_some_and(|first| {
            let axes = first.axes();
            parts.iter().any(|polygon| polygon.axes() != axes)
        }) {
            let mut homogeneous = Vec::with_capacity(parts.len());
            for polygon in parts {
                homogeneous.push(polygon.map_ring_seqs(CoordSeq::force_2d)?);
            }
            homogeneous
        } else {
            parts
        };
        return carry_overlay_ordinates(
            polygon_parts_to_shape(parts),
            &source_refs,
            OverlayOp::Union,
            false,
            context,
        );
    }
    if context.domain().is_geographic() {
        if !source_refs
            .iter()
            .any(|shape| shape.has_z() || shape.has_m())
        {
            return dissolve_edge_incidences(prepared.edge_incidences);
        }
        return coverage_union_geographic_ordinary(&source_refs, context);
    }
    carry_overlay_ordinates(
        dissolve_edge_incidences(prepared.edge_incidences)?,
        &source_refs,
        OverlayOp::Union,
        false,
        context,
    )
}

fn empty_coverage_union(source_refs: &[&Shape]) -> Shape {
    Shape::typed_empty(
        crate::geometry::GeometryKind::Polygon,
        overlay_declared_axes(source_refs, OverlayOp::Union),
    )
}

fn coverage_union_geographic_ordinary(
    source_refs: &[&Shape],
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    let crate::geometry::TopologyDomain::Geographic(_) = context.domain() else {
        unreachable!("the ordinary geographic dissolve requires its source frame")
    };
    let inventory = ExactSourceInventory::from_shapes(source_refs)?;
    let mut budget = crate::geometry::ExpansionBudget::new("coverage_union_all", "exact partition");
    let partition = inventory.partition(&mut budget)?;
    let declared_axes = source_refs
        .iter()
        .fold(crate::geometry::CoordinateAxes::XY, |axes, shape| {
            axes.union(shape.axes())
        });
    inventory.overlay_shape(&partition, OverlayOp::Union, declared_axes, false, context)
}

fn coverage_union_geographic<S: std::borrow::Borrow<Shape>>(
    coverage: &[S],
    frame: crate::geographic::GeographicFrame,
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    let mut budget = EvaluationBudget::new("coverage_union_all", 0)?;
    let mut work = EvaluationOnly::new(&mut budget);
    let analysis = crate::geometry::analyze_geographic_coverage_with_work(
        coverage,
        frame,
        0.0,
        "coverage_union_all",
        &mut work,
    )?;
    if !analysis.is_valid() {
        return Err(GeometryErrorKind::InvalidCoverage {
            operation: "coverage_union_all",
        }
        .into());
    }
    let mut assignment = analysis.assign_cleaning_faces(
        None,
        0.0,
        CoverageOverlapRule::MinIndex,
        None::<&crate::crs::GeodesicMetric>,
        &mut work,
    )?;
    // Valid coverage faces have at most one source owner. Assign all occupied
    // faces to the scalar result so Q cancels shared boundaries before writing.
    for owner in &mut assignment.owners {
        if owner.is_some() {
            *owner = Some(0);
        }
    }
    let receipt = analysis.coverage_drawing_receipt(
        &assignment,
        &coverage
            .iter()
            .map(|row| row.borrow().axes())
            .collect::<Vec<_>>(),
        context,
        StorageTarget::Scalar,
        &mut work,
    )?;
    drop((assignment, analysis));
    match finish_geographic(
        PublicationCall::new(
            ProducerReceipt::ProducerDrawing(receipt),
            crate::Frame::None,
            &mut budget,
        ),
        StorageTarget::Scalar,
    )? {
        PublicationOutcome::Pass(finished) => finished.into_scalar().map(|(shape, _)| shape),
        PublicationOutcome::Reject(PublicationRejection::ProducerDrawing(images)) => {
            Err(GeometryErrorKind::Invalid(
                format!(
                    "final coverage-union storage changed {} producer literal images",
                    images.len()
                )
                .into(),
            )
            .into())
        },
        PublicationOutcome::Reject(_) => Err(GeometryErrorKind::Invalid(
            "coverage-union finisher returned a different producer rejection family".into(),
        )
        .into()),
    }
}

/// O(E_survivors) ring reconstruction directly from the surviving exterior
/// edges (`count == 1`) already extracted in `incidences`, without re-walking
/// the input polygons. Any pinch vertex (degree != 2), higher-multiplicity
/// edge (`count > 2`), degenerate ring, or unexpected invalidity falls back to
/// `ExactSourceInventory`.
fn fast_dissolve_survivors(survivors: &[crate::geometry::Segment]) -> Result<Option<Shape>> {
    use crate::collections::try_hash_map_with_capacity;
    use crate::geometry::{
        Bounds, CoordSeqBuilder, CoordinateAxes, Coordinates as _, Loc, Point, PointKey, Polygon,
        Ring, RingWinding, XY, cartesian_polygon_point_location, ring_winding,
    };

    if survivors.is_empty() {
        return Ok(Some(Shape::empty_polygon()));
    }

    // Build undirected adjacency over surviving edges only (e.g. 400 exterior
    // edges for a 10,000-parcel grid instead of re-walking 40,000 edges).
    let mut adj: HashMap<PointKey, [usize; 2]> = try_hash_map_with_capacity(survivors.len())?;
    let mut edge_keys: Vec<(PointKey, PointKey)> = Vec::with_capacity(survivors.len());
    for (edge_idx, &segment) in survivors.iter().enumerate() {
        let a = PointKey::new(segment.start);
        let b = PointKey::new(segment.end);
        if a == b {
            return Ok(None);
        }
        edge_keys.push((a, b));
        for key in [a, b] {
            match adj.entry(key) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert([edge_idx, usize::MAX]);
                },
                std::collections::hash_map::Entry::Occupied(mut slot) => {
                    let pair = slot.get_mut();
                    if pair[1] != usize::MAX {
                        // Degree >= 3 (pinch vertex): defer to exact partition.
                        return Ok(None);
                    }
                    pair[1] = edge_idx;
                },
            }
        }
    }
    if adj.values().any(|pair| pair[1] == usize::MAX) {
        // Dangling vertex (degree 1): defer to exact partition.
        return Ok(None);
    }

    let mut visited = vec![false; survivors.len()];
    let mut rings: Vec<Ring> = Vec::new();
    let mut cycle_points: Vec<XY> = Vec::new();

    for start_edge in 0..survivors.len() {
        if *visited.get(start_edge).expect("edge index within visited") {
            continue;
        }
        cycle_points.clear();
        let start_seg = *survivors.get(start_edge).expect("edge index in survivors");
        let &(first_key, mut curr_key) = edge_keys
            .get(start_edge)
            .expect("edge index within edge_keys");
        cycle_points.push(start_seg.start);
        let mut curr_edge = start_edge;
        *visited.get_mut(start_edge).expect("edge index in visited") = true;
        loop {
            if curr_key == first_key {
                break;
            }
            let &(_, eb) = edge_keys.get(curr_edge).expect("edge key in bounds");
            let seg = *survivors.get(curr_edge).expect("edge in survivors");
            let curr_xy = if curr_key == eb { seg.end } else { seg.start };
            cycle_points.push(curr_xy);

            let Some(&[e0, e1]) = adj.get(&curr_key) else {
                return Ok(None);
            };
            let next_edge = if e0 == curr_edge { e1 } else { e0 };
            let seen = visited.get_mut(next_edge).expect("next_edge in visited");
            if std::mem::replace(seen, true) {
                return Ok(None);
            }
            let &(na, nb) = edge_keys.get(next_edge).expect("next_edge in edge_keys");
            curr_key = if na == curr_key { nb } else { na };
            curr_edge = next_edge;
        }
        cycle_points.push(start_seg.start);
        if cycle_points.len() < Ring::MIN_VERTICES_CLOSED {
            return Ok(None);
        }
        let mut builder = CoordSeqBuilder::with_capacity(CoordinateAxes::XY, cycle_points.len());
        for &xy in &cycle_points {
            builder.push(Point::new_raw_xy(xy.x, xy.y));
        }
        let Some(ring) = Ring::from_closed(builder.finish()?) else {
            return Ok(None);
        };
        rings.push(ring);
    }

    if rings.is_empty() {
        return Ok(Some(Shape::empty_polygon()));
    }

    let orient_ring = |ring: Ring, want_ccw: bool| -> Result<Option<Ring>> {
        match (ring_winding(&ring), want_ccw) {
            (RingWinding::Degenerate, _) => Ok(None),
            (RingWinding::CounterClockwise, true) | (RingWinding::Clockwise, false) => {
                Ok(Some(ring))
            },
            (RingWinding::Clockwise, true) | (RingWinding::CounterClockwise, false) => {
                let count = ring.coord_count();
                let mut builder = CoordSeqBuilder::with_capacity(CoordinateAxes::XY, count);
                for index in (0..count).rev() {
                    builder.push(ring.nth_coord(index));
                }
                Ok(Ring::from_closed(builder.finish()?))
            },
        }
    };

    let mut polygons: Vec<Polygon> = if rings.len() == 1 {
        let ring = rings.into_iter().next().expect("single ring");
        let Some(shell) = orient_ring(ring, true)? else {
            return Ok(None);
        };
        vec![Polygon::new(shell, Vec::new())]
    } else {
        // Multiple simple rings: classify outer shells (even nesting depth) vs
        // holes (odd nesting depth) by descending area and point-in-polygon.
        let mut entries: Vec<(Ring, Bounds, f64)> = Vec::with_capacity(rings.len());
        for ring in rings {
            let Some(bounds) = Bounds::from_coords(ring.coords()) else {
                return Ok(None);
            };
            let Some(ccw) = orient_ring(ring, true)? else {
                return Ok(None);
            };
            let area = Polygon::new(ccw.clone(), Vec::new()).area();
            entries.push((ccw, bounds, area));
        }
        entries.sort_unstable_by(|a, b| b.2.total_cmp(&a.2));

        let mut shells: Vec<(Polygon, Vec<Ring>)> = Vec::new();
        let mut parents: Vec<Option<usize>> = vec![None; entries.len()];
        let mut depths: Vec<usize> = vec![0; entries.len()];
        let entry_polys: Vec<Polygon> = entries
            .iter()
            .map(|(ring, _, _)| Polygon::new(ring.clone(), Vec::new()))
            .collect();

        for i in 0..entries.len() {
            let (ring_i, bounds_i, area_i) = entries.get(i).expect("ring entry in bounds");
            let probe = ring_i.nth_coord(0);
            let mut parent: Option<usize> = None;
            let mut depth = 0_usize;
            for j in (0..i).rev() {
                let (_, bounds_j, area_j) = entries.get(j).expect("outer ring entry in bounds");
                if *area_j <= *area_i
                    || bounds_i.minx() < bounds_j.minx()
                    || bounds_i.maxx() > bounds_j.maxx()
                    || bounds_i.miny() < bounds_j.miny()
                    || bounds_i.maxy() > bounds_j.maxy()
                {
                    continue;
                }
                let poly_j = entry_polys.get(j).expect("outer polygon in bounds");
                if cartesian_polygon_point_location(poly_j, probe) == Loc::Interior {
                    if parent.is_none() {
                        parent = Some(j);
                    }
                    depth = depth.wrapping_add(1);
                }
            }
            *parents.get_mut(i).expect("parent slot in bounds") = parent;
            *depths.get_mut(i).expect("depth slot in bounds") = depth;
        }

        let mut entry_to_shell: Vec<Option<usize>> = vec![None; entries.len()];
        for (i, ((ring, _, _), (&depth, &parent))) in entries
            .into_iter()
            .zip(depths.iter().zip(parents.iter()))
            .enumerate()
        {
            if depth.is_multiple_of(2) {
                let shell_idx = shells.len();
                *entry_to_shell
                    .get_mut(i)
                    .expect("shell index slot in bounds") = Some(shell_idx);
                shells.push((Polygon::new(ring, Vec::new()), Vec::new()));
            } else {
                let Some(parent_idx) = parent else {
                    return Ok(None);
                };
                let Some(shell_idx) = entry_to_shell
                    .get(parent_idx)
                    .copied()
                    .flatten()
                else {
                    return Ok(None);
                };
                let Some(hole) = orient_ring(ring, false)? else {
                    return Ok(None);
                };
                shells
                    .get_mut(shell_idx)
                    .expect("owner shell index in bounds")
                    .1
                    .push(hole);
            }
        }
        shells
            .into_iter()
            .map(|(poly, assigned_holes)| Polygon::new(poly.shell, assigned_holes))
            .collect()
    };

    if polygons.len() > 1 {
        polygons.sort_unstable_by(crate::geometry::compare_polygons);
    }
    let candidate = polygon_parts_to_shape(polygons);
    if candidate.validate()?.is_some() {
        return Ok(None);
    }
    Ok(Some(candidate))
}

/// Dissolve the validation product's exterior incidences: fast O(E_survivors)
/// half-edge chaining for simple non-pinched boundaries, with exact partition
/// fallback for pinch vertices or unexpected degeneracies.
fn dissolve_edge_incidences(
    incidences: HashMap<
        (crate::geometry::PointKey, crate::geometry::PointKey),
        (crate::geometry::Segment, usize, usize),
    >,
) -> Result<Shape> {
    let mut has_high_multiplicity = false;
    let mut survivors = Vec::new();
    for (segment, count, _) in incidences.into_values() {
        if count == 1 {
            survivors.push(segment);
        } else if count > 2 {
            has_high_multiplicity = true;
        }
    }
    if survivors.is_empty() {
        return Ok(Shape::empty_polygon());
    }
    if !has_high_multiplicity
        && let Some(shape) = fast_dissolve_survivors(&survivors)?
    {
        return Ok(shape);
    }
    survivors
        .sort_unstable_by_key(|segment| crate::geometry::undirected_segment_edge_key(*segment));
    let inventory = ExactSourceInventory::from_segments(&survivors)?;
    let mut budget = crate::geometry::ExpansionBudget::new("coverage_union_all", "exact partition");
    let mut partition = inventory.partition(&mut budget)?;
    let parts = inventory.linework_polygons(
        &mut partition,
        true,
        "coverage_union_all",
        crate::geometry::CoordinateAxes::XY,
        false,
        &SourceArcContext::cartesian(),
    )?;
    let polygons = parts
        .into_iter()
        .map(|part| {
            let Shape::Polygon(polygon) = part else {
                unreachable!("coverage union linework emits only polygons")
            };
            polygon
        })
        .collect();
    Ok(polygon_parts_to_shape(polygons))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{CoordinateAxes, Point, Polygon, Ring, XY, overlay};

    fn rectangle_polygon(minx: f64, miny: f64, maxx: f64, maxy: f64) -> Polygon {
        let points = [
            Point::new_raw_xy(minx, miny),
            Point::new_raw_xy(maxx, miny),
            Point::new_raw_xy(maxx, maxy),
            Point::new_raw_xy(minx, maxy),
            Point::new_raw_xy(minx, miny),
        ];
        Polygon::new(
            Ring::from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
            Vec::new(),
        )
    }

    fn rectangle(minx: f64, miny: f64, maxx: f64, maxy: f64) -> Shape {
        Shape::Polygon(rectangle_polygon(minx, miny, maxx, maxy))
    }

    fn dense_rectangle_with_subdivisions(
        minx: f64,
        miny: f64,
        maxx: f64,
        maxy: f64,
        subdivisions: usize,
    ) -> Shape {
        let point_capacity = subdivisions
            .checked_mul(4)
            .and_then(|count| count.checked_add(1))
            .expect("test rectangle point count fits usize");
        let mut points = Vec::with_capacity(point_capacity);
        for index in 0..=subdivisions {
            let fraction = index as f64 / subdivisions as f64;
            points.push(Point::new_raw_xy(minx + (maxx - minx) * fraction, miny));
        }
        for index in 1..=subdivisions {
            let fraction = index as f64 / subdivisions as f64;
            points.push(Point::new_raw_xy(maxx, miny + (maxy - miny) * fraction));
        }
        for index in 1..=subdivisions {
            let fraction = index as f64 / subdivisions as f64;
            points.push(Point::new_raw_xy(maxx - (maxx - minx) * fraction, maxy));
        }
        for index in 1..subdivisions {
            let fraction = index as f64 / subdivisions as f64;
            points.push(Point::new_raw_xy(minx, maxy - (maxy - miny) * fraction));
        }
        points.push(points[0]);
        Shape::Polygon(Polygon::new(
            Ring::from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
            Vec::new(),
        ))
    }

    #[test]
    fn coverage_clean_builds_one_partition_after_admission() {
        let rows = [rectangle(0.0, 0.0, 1.2, 1.0), rectangle(1.0, 0.0, 2.0, 1.0)];
        overlay::reset_partition_builds();
        coverage_clean(
            &rows,
            0.0,
            0.0,
            CoverageOverlapRule::LongestBorder,
            &SourceArcContext::cartesian(),
        )
        .expect("coverage clean");
        assert_eq!(overlay::partition_builds(), 1);
    }

    #[test]
    fn coverage_clean_longest_border_orders_overflowed_finite_borders() {
        let rows = [
            rectangle(-1.6e308, -1.7e308, 1.6e308, 1.7e308),
            rectangle(-1.7e308, 0.0, 1.7e308, 1.0e308),
        ];
        let output = coverage_clean(
            &rows,
            0.0,
            0.0,
            CoverageOverlapRule::LongestBorder,
            &SourceArcContext::cartesian(),
        )
        .expect("finite-coordinate overlap");
        let overlap = Point::new_raw_xy(0.0, 0.5e308);
        assert_eq!(
            crate::geometry::cartesian_point_location(&output[0], overlap),
            crate::geometry::Loc::Exterior
        );
        assert_eq!(
            crate::geometry::cartesian_point_location(&output[1], overlap),
            crate::geometry::Loc::Interior
        );
    }

    #[test]
    fn coverage_clean_keeps_one_shared_node_coordinate_for_both_rows() {
        let rows = [rectangle(0.0, 0.0, 1.2, 1.0), rectangle(1.0, 0.0, 2.0, 1.0)];
        let output = coverage_clean(
            &rows,
            0.0,
            0.0,
            CoverageOverlapRule::LongestBorder,
            &SourceArcContext::cartesian(),
        )
        .expect("coverage clean");
        let shared = XY::new(1.2, 0.0);
        let mut rows_with_shared_node = Vec::new();
        for shape in &output {
            let mut found = false;
            shape
                .try_for_each_point(|point| {
                    if crate::geometry::same_point(point.xy(), shared) {
                        assert_eq!(point.x.to_bits(), shared.x.to_bits());
                        assert_eq!(point.y.to_bits(), shared.y.to_bits());
                        found = true;
                    }
                    Ok::<_, crate::error::Error>(())
                })
                .expect("coverage output points");
            rows_with_shared_node.push(found);
        }
        assert_eq!(rows_with_shared_node, [true, true]);
    }

    #[test]
    fn coverage_clean_collinear_overlap_work_stays_below_quadratic_materialization() {
        let mut candidate_counts = Vec::new();
        for subdivisions in [8, 16] {
            let rows = [
                dense_rectangle_with_subdivisions(0.0, 0.0, 10.2, 10.0, subdivisions),
                dense_rectangle_with_subdivisions(10.0, 0.0, 20.0, 10.0, subdivisions),
            ];
            overlay::reset_partition_builds();
            let (output, allocations) = crate::test_support::allocation_count(|| {
                coverage_clean(
                    &rows,
                    0.0,
                    0.0,
                    CoverageOverlapRule::LongestBorder,
                    &SourceArcContext::cartesian(),
                )
                .expect("dense collinear coverage clean")
            });
            let metrics = overlay::partition_metrics();
            let phase_allocations = crate::test_support::allocation_phase_counts();
            assert!(phase_allocations.iter().sum::<usize>() <= allocations);
            assert_eq!(metrics.partition_builds, 1);
            assert_eq!(metrics.source_segments, 8 * subdivisions);
            assert_eq!(metrics.unique_source_segments, metrics.source_segments);
            assert_eq!(metrics.candidate_pool_items, metrics.source_segments);
            assert_eq!(
                metrics.candidate_pairs_attempted,
                metrics.candidate_pairs_distinct
            );
            assert!(metrics.overlap_contacts < 8 * metrics.source_segments);
            assert!(metrics.overlap_cuts < 32 * metrics.source_segments);
            assert!(metrics.source_cut_entries >= metrics.overlap_cuts);
            assert!(metrics.canonical_spans > 0);
            assert!(metrics.canonical_nodes > 0);
            assert!(metrics.global_faces > 0);
            assert_eq!(metrics.topology_halfedges, metrics.canonical_spans * 2);
            assert!(metrics.publication_nodes <= metrics.canonical_nodes);
            assert_eq!(metrics.published_rows, 2);
            assert_eq!(output.len(), 2);
            assert!(output.iter().all(|shape| !shape.is_empty()));
            assert!(
                (output.iter().map(Shape::area).sum::<f64>() - 200.0).abs() < 1.0e-9,
                "dense coverage area changed: {output:?}"
            );
            candidate_counts.push(metrics.candidate_pairs_attempted);
        }
        assert!(
            candidate_counts[0] > 0,
            "the fixture must exercise candidate enumeration",
        );
        assert!(
            candidate_counts[1] < 3 * candidate_counts[0],
            "doubling collinear source segments must stay below 3× candidate visits: \
             {candidate_counts:?}",
        );
    }

    #[rstest::rstest]
    #[case::polygon_0_0_0_4_4_4_4_0_0_0("POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0))")]
    #[case::polygon_0_0_2_0_4_0_4_4_0_4_0_0("POLYGON ((0 0, 2 0, 4 0, 4 4, 0 4, 0 0))")]
    #[case::polygon_0_0_4_0_4_4_0_4_0_0_2_0_0_0("POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0, -2 0, 0 0))")]
    fn coverage_clean_preserves_reversed_duplicate_and_cancelled_collinear_support(
        #[case] wkt: &'static str,
    ) {
        let other = rectangle(2.0, 0.0, 6.0, 4.0);

        let left = crate::io::parse_wkt(wkt).expect("collinear traversal fixture");
        let rows = [left, other];
        let output = coverage_clean(
            &rows,
            0.0,
            0.0,
            CoverageOverlapRule::LongestBorder,
            &SourceArcContext::cartesian(),
        )
        .expect("coverage clean");
        assert_eq!(output.len(), 2);
        assert!(
            (output.iter().map(Shape::area).sum::<f64>() - 24.0).abs() < 1.0e-9,
            "collinear traversal changed support: {output:?}"
        );
        assert!(crate::geometry::coverage_is_valid(&output, 0.0).unwrap());
        for shape in &output {
            shape
                .try_for_each_point(|point| {
                    assert!(point.x >= 0.0);
                    Ok::<_, crate::error::Error>(())
                })
                .expect("collinear support output points");
        }
    }

    // Separate roundings define the reproducible ULP jitter fixture.
    fn ulp_jitter(value: f64, seed: usize) -> f64 {
        let magnitude = value.abs().max(1.0);
        let spacing = f64::from_bits(magnitude.to_bits().wrapping_add(1)) - magnitude;
        let offset = match seed.wrapping_mul(17).wrapping_add(5) % 7 {
            0 => -3,
            1 => -2,
            2 => -1,
            3 => 0,
            4 => 1,
            5 => 2,
            _ => 3,
        };
        value + f64::from(offset) * spacing
    }

    fn jittered_grid(mode: &str) -> Vec<Shape> {
        (0_u8..3)
            .flat_map(|row| {
                (0_u8..3).map(move |column| {
                    if mode == "exact" {
                        return rectangle(
                            f64::from(column),
                            f64::from(row),
                            f64::from(column.wrapping_add(1)),
                            f64::from(row.wrapping_add(1)),
                        );
                    }
                    if mode == "coherent" {
                        let point = |vertex_row: u8, vertex_column: u8| {
                            let key = usize::from(vertex_row)
                                .wrapping_mul(4)
                                .wrapping_add(usize::from(vertex_column));
                            XY::new(
                                ulp_jitter(f64::from(vertex_column), key),
                                ulp_jitter(f64::from(vertex_row), key.wrapping_add(1)),
                            )
                        };
                        let points = [
                            point(row, column),
                            point(row, column.wrapping_add(1)),
                            point(row.wrapping_add(1), column.wrapping_add(1)),
                            point(row.wrapping_add(1), column),
                            point(row, column),
                        ];
                        return Shape::Polygon(Polygon::new(
                            Ring::from_closed(CoordSeq::try_from_xy(&points).unwrap()).unwrap(),
                            Vec::new(),
                        ));
                    }

                    let seed = usize::from(row)
                        .wrapping_mul(3)
                        .wrapping_add(usize::from(column));
                    rectangle(
                        ulp_jitter(f64::from(column), seed),
                        ulp_jitter(f64::from(row), seed.wrapping_add(1)),
                        ulp_jitter(f64::from(column.wrapping_add(1)), seed.wrapping_add(2)),
                        ulp_jitter(f64::from(row.wrapping_add(1)), seed.wrapping_add(3)),
                    )
                })
            })
            .collect()
    }

    #[test]
    fn coverage_clean_repairs_jittered_grid_without_changing_valid_controls() {
        for mode in ["exact", "coherent"] {
            let rows = jittered_grid(mode);
            assert!(
                crate::geometry::coverage_is_valid(&rows, 0.0).unwrap(),
                "{mode}"
            );
            let cleaned = coverage_clean(
                &rows,
                0.0,
                0.0,
                CoverageOverlapRule::LongestBorder,
                &SourceArcContext::cartesian(),
            )
            .unwrap();
            assert_eq!(cleaned, rows, "{mode}");
            assert!(
                crate::geometry::coverage_invalid_edges(&cleaned, 0.0)
                    .unwrap()
                    .iter()
                    .all(Shape::is_empty),
                "{mode}"
            );
        }

        let rows = jittered_grid("independent");
        assert!(!crate::geometry::coverage_is_valid(&rows, 0.0).unwrap());
        let cleaned = coverage_clean(
            &rows,
            0.0,
            0.0,
            CoverageOverlapRule::LongestBorder,
            &SourceArcContext::cartesian(),
        )
        .unwrap();
        assert_eq!(cleaned.len(), 9);
        assert!(crate::geometry::coverage_is_valid(&cleaned, 0.0).unwrap());
        assert!(
            crate::geometry::coverage_invalid_edges(&cleaned, 0.0)
                .unwrap()
                .iter()
                .all(Shape::is_empty)
        );
        crate::geometry::coverage_union_topo(&cleaned, &SourceArcContext::cartesian())
            .expect("dissolve accepts the repaired jittered coverage");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn geographic_coverage_union_keeps_ordinates_after_presplit_dissolve() -> Result<()> {
        let crs = "+proj=longlat +a=7000000 +rf=150 +type=crs";
        let first = crate::io::parse_wkt(
            "POLYGON ZM ((165 -20 1 10, -165 -10 11 110, \
             -165 30 21 210, 165 -20 1 10))",
        )?;
        let second = crate::io::parse_wkt(
            "POLYGON ZM ((165 -20 1 10, -165 30 21 210, \
             165 20 31 310, 165 -20 1 10))",
        )?;
        let rows = [first, second];
        let model = crate::crs::metric_model(Some(crs))?;
        let metric = crate::crs::GeodesicMetric::from_model(&model)?;
        let metric_access = || Ok(&metric);
        let context = SourceArcContext::new(
            crate::geometry::TopologyDomain::Geographic(crate::geographic::GeographicFrame::crs84()),
            Some(&metric_access),
        );

        let forward = coverage_union_topo(&rows, &context)?;
        let reverse = coverage_union_topo(&[rows[1].clone(), rows[0].clone()], &context)?;

        for output in [&forward, &reverse] {
            if output.axes() != CoordinateAxes::XYZM {
                return Err(GeometryErrorKind::Invalid(
                    "presplit coverage dissolve dropped resolvable XYZM axes".into(),
                )
                .into());
            }
            let mut seam_samples = Vec::new();
            output.try_for_each_point(|point| {
                if point.x.abs().to_bits() == 180.0_f64.to_bits()
                    && point.y.to_bits() == (-15.0_f64).to_bits()
                {
                    seam_samples.push((point.z(), point.m()));
                }
                Ok::<_, crate::error::Error>(())
            })?;
            if seam_samples.is_empty() {
                return Err(GeometryErrorKind::Invalid(
                    "presplit coverage dissolve lost its original seam-root sample".into(),
                )
                .into());
            }
            if seam_samples.iter().any(|(z, m)| z.is_none() || m.is_none()) {
                return Err(GeometryErrorKind::Invalid(
                    "presplit coverage dissolve emitted an unmeasured seam sample".into(),
                )
                .into());
            }
            let Some(first) = seam_samples.first() else {
                return Err(GeometryErrorKind::Invalid(
                    "presplit coverage dissolve has no seam sample".into(),
                )
                .into());
            };
            if seam_samples.iter().any(|sample| sample != first) {
                return Err(GeometryErrorKind::Invalid(
                    "reversed coverage owners disagree at the seam sample".into(),
                )
                .into());
            }
        }
        Ok(())
    }

    #[test]
    fn fast_dissolve_handles_ring_with_hole_multi_islands_and_pinch_fallback() {
        // 1. Four tiles surrounding a central courtyard -> single polygon with 1 hole.
        let courtyard = [
            crate::io::parse_wkt("POLYGON ((0 0, 3 0, 3 1, 2 1, 1 1, 0 1, 0 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((0 2, 1 2, 2 2, 3 2, 3 3, 0 3, 0 2))").unwrap(),
            crate::io::parse_wkt("POLYGON ((0 1, 1 1, 1 2, 0 2, 0 1))").unwrap(),
            crate::io::parse_wkt("POLYGON ((2 1, 3 1, 3 2, 2 2, 2 1))").unwrap(),
        ];
        let dissolved = coverage_union_topo(&courtyard, &SourceArcContext::cartesian()).unwrap();
        assert!(dissolved.validate().unwrap().is_none());
        assert!((dissolved.area() - 8.0).abs() < 1e-12);

        // 2. Two disconnected polygons touching at a single pinch vertex -> falls back cleanly.
        let pinch = [
            crate::io::parse_wkt("POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))").unwrap(),
            crate::io::parse_wkt("POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))").unwrap(),
        ];
        let dissolved_pinch = coverage_union_topo(&pinch, &SourceArcContext::cartesian()).unwrap();
        assert!(dissolved_pinch.validate().unwrap().is_none());
        assert!((dissolved_pinch.area() - 2.0).abs() < 1e-12);
    }
}
