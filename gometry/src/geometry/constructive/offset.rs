//! Native plane offset walks and original-record carry.
//!
//! Structural corner grouping preserves stored occurrences for attribute
//! resolution; walk geometry and emitted chord fractions do not replace them.

use crate::geometry::constructive::{Result, WalkJoinRule, WalkPlan, WalkSink as _, source_vector};
use crate::geometry::{
    BufferJoinStyle, Coordinates, ExpansionBudget, MOrdinate, Point, Segment, Shape, XY, ZOrdinate,
    axis_pow2_scale, interpolate_f64, ordinates, same_point, same_topological_coordinate,
    scaled_residual,
};
use crate::{Finite, Positive};

mod clean;
mod fields;
mod footprint;
pub(super) mod row;

/// The finite source vertex run, with only exact zero-length edges removed,
/// with original corner and closing occurrences. This is structural edge admission, not a
/// tolerance-based simplification; offset curves and sided-buffer walks share
/// the same source order.
pub(crate) struct OffsetSource {
    vertices: Vec<Point>,
    records: OffsetRecords,
}

/// Original occurrence groups shared by geometric planning and field binding.
#[derive(Clone)]
struct OffsetRecords {
    /// Ordinary stored occurrences belonging to each distinct source corner.
    corner_records: Vec<std::ops::Range<usize>>,
    /// Distinct closing occurrences belong to the first geometric corner.
    closure: OffsetClosure,
}

/// Closing occurrences exist precisely when the original walk is cyclic.
#[derive(Clone)]
enum OffsetClosure {
    Open,
    Closed(std::ops::Range<usize>),
}

impl OffsetSource {
    /// End attribute ownership before an XY-only buffer walk is materialized.
    pub(in crate::geometry::constructive) fn into_geometry(self) -> (Vec<Point>, bool) {
        (self.vertices, self.records.closed())
    }
}

impl OffsetRecords {
    const fn closed(&self) -> bool {
        matches!(self.closure, OffsetClosure::Closed(_))
    }

    fn records_at_corner(&self, corner: usize) -> impl Iterator<Item = usize> + '_ {
        self.corner_records
            .get(corner)
            .expect("corner belongs to the original walk")
            .clone()
            .chain(
                match (&self.closure, corner) {
                    (OffsetClosure::Closed(records), 0) => Some(records.clone()),
                    (OffsetClosure::Open | OffsetClosure::Closed(_), _) => None,
                }
                .into_iter()
                .flatten(),
            )
    }
}

pub(crate) fn offset_source<C: Coordinates + ?Sized>(points: &C) -> Result<Option<OffsetSource>> {
    let records = points
        .iter_coords()
        .enumerate()
        .map(|record @ (_, point)| {
            if point.x.is_finite() && point.y.is_finite() {
                Ok(record)
            } else {
                Err(crate::geometry::GeometryErrorKind::NonFiniteCoordinate.into())
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let groups: Vec<_> = records
        .chunk_by(|(_, left), (_, right)| same_point(*left, *right))
        .collect();
    let Some((_, first)) = records.first() else {
        return Ok(None);
    };
    let closed = records
        .last()
        .is_some_and(|(_, last)| same_point(*first, *last));
    let count = groups.len().saturating_sub(usize::from(closed));
    if count < 2 {
        return Ok(None);
    }
    let mut vertices = Vec::with_capacity(count);
    let mut corner_records = Vec::with_capacity(count);
    let closing_records = closed.then(|| {
        let closing = groups.last().expect("a closed source has closing records");
        closing.first().expect("a group is nonempty").0
            ..closing
                .last()
                .expect("a group is nonempty")
                .0
                .wrapping_add(1)
    });
    for (group, records_at_vertex) in groups.iter().take(count).enumerate() {
        let (record, corner) = records_at_vertex
            .first()
            .expect("coordinate groups are nonempty");
        corner_records.push(
            *record
                ..records_at_vertex
                    .last()
                    .expect("a group is nonempty")
                    .0
                    .wrapping_add(1),
        );
        let extra = (closed && group == 0).then(|| {
            *groups
                .last()
                .expect("a closed source has a final endpoint group")
        });
        if (!first.axes().has_z() && !first.axes().has_m())
            || (records_at_vertex.len() == 1 && extra.is_none())
        {
            vertices.push(*corner);
            continue;
        }
        let ordinary = records_at_vertex.iter().copied();
        let closure = extra
            .into_iter()
            .flat_map(|records_at_vertex| records_at_vertex.iter().copied());
        let mut values = ordinary
            .chain(closure)
            .map(|(record, point)| ordinates::SourceValue::vertex(0, record, point))
            .collect();
        let (z, m) = ordinates::resolve_original_values(&mut values, first.axes(), |_| None)?;
        vertices.push(Point::new_raw_axes(corner.x, corner.y, z, m));
    }
    Ok(Some(OffsetSource {
        vertices,
        records: OffsetRecords {
            corner_records,
            closure: closing_records.map_or(OffsetClosure::Open, OffsetClosure::Closed),
        },
    }))
}

/// One original path and its source-labelled native offset image.
///
/// Cleaning consumes these receipts before raw field publication, preserving
/// the untrimmed carrier and genuine corner-image distinction through noding.
struct PreparedOffset<'source, C: Coordinates + ?Sized> {
    original: &'source C,
    records: OffsetRecords,
    walk: Vec<Point>,
    xs: Vec<f64>,
    ys: Vec<f64>,
    sources: super::walk::WalkSources,
    reversed: bool,
}

/// An original offset whose geometric plan survives mandatory row preflight.
struct OffsetConstruction<'source, C: Coordinates + ?Sized> {
    original: &'source C,
    records: OffsetRecords,
    plan: WalkPlan<'static>,
    reversed: bool,
}

impl<'source, C: Coordinates + ?Sized> OffsetConstruction<'source, C> {
    fn new(original: &'source C, distance: f64, rule: WalkJoinRule) -> Result<Option<Self>> {
        Self::with_plan(original, distance, rule, WalkPlan::from_owned)
    }

    /// The same original records with the buffer's round reversal primitive.
    fn new_stroke(original: &'source C, distance: f64, rule: WalkJoinRule) -> Result<Option<Self>> {
        Self::with_plan(original, distance, rule, WalkPlan::from_owned_stroke)
    }

    fn with_plan(
        original: &'source C,
        distance: f64,
        rule: WalkJoinRule,
        build: impl FnOnce(Vec<Point>, bool, f64, WalkJoinRule) -> Result<Option<WalkPlan<'static>>>,
    ) -> Result<Option<Self>> {
        let Some(OffsetSource {
            mut vertices,
            records,
        }) = offset_source(original)?
        else {
            return Ok(None);
        };
        let reversed = distance > 0.0;
        if reversed {
            vertices.reverse();
        }
        let Some(plan) = build(vertices, records.closed(), distance.abs(), rule)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            original,
            records,
            plan,
            reversed,
        }))
    }

    fn minimum_vertices(&self, tolerance: Option<f64>, budget: &ExpansionBudget) -> Result<usize> {
        let sites = self.plan.mandatory_vertex_count(tolerance, budget)?;
        Ok(sites.wrapping_add(usize::from(self.records.closed() && sites > 1)))
    }

    fn propose(
        self,
        tolerance: Option<f64>,
        budget: &mut ExpansionBudget,
    ) -> Result<Option<PreparedOffset<'source, C>>> {
        let Self {
            original,
            records,
            plan,
            reversed,
        } = self;
        let Some(columns) =
            super::walk::propose_walk(&plan, tolerance, budget.proposal_capacity(0))?
        else {
            return Ok(None);
        };
        // A cyclic source can have a point image, which owns no closing copy.
        // Hold that copy only after a complete proposal actually needs it.
        let columns =
            if records.closed() && columns.len() > 1 && columns.len() == budget.remaining() {
                drop(columns);
                let Some(columns) = budget.with_reserved(1, |budget| {
                    super::walk::propose_walk(&plan, tolerance, budget.proposal_capacity(0))
                })?
                else {
                    return Ok(None);
                };
                columns
            } else {
                columns
            };
        let (xs, ys, sources) = columns.into_columns();
        Ok(Some(PreparedOffset {
            original,
            records,
            walk: plan.into_source().into_owned(),
            xs,
            ys,
            sources: sources.expect("offset candidates retain construction receipts"),
            reversed,
        }))
    }
}

fn prepare_offset_walk<'source, C: Coordinates + ?Sized>(
    points: &'source C,
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<PreparedOffset<'source, C>>> {
    let Some(construction) = OffsetConstruction::new(points, distance, rule)? else {
        return Ok(None);
    };
    construction.propose(tolerance, budget)
}

impl<C: Coordinates + ?Sized> PreparedOffset<'_, C> {
    const fn original_corner(&self, corner: usize) -> usize {
        if self.reversed {
            self.records
                .corner_records
                .len()
                .wrapping_sub(1)
                .wrapping_sub(corner)
        } else {
            corner
        }
    }

    fn append_corner_requests(
        &self,
        corner: usize,
        fields: &fields::OffsetFields<'_, C>,
        requests: &mut Vec<ordinates::RootRequest>,
    ) -> Result<()> {
        for record in self.records.records_at_corner(self.original_corner(corner)) {
            let point = self.original.nth_coord(record);
            if point.x.is_finite() && point.y.is_finite() {
                requests.push(fields.corner(record)?);
            }
        }
        Ok(())
    }

    /// Bind a noded proxy contact to its unchanged original construction.
    ///
    /// `endpoint` comes only from the derived owner's genuine endpoint-image
    /// receipt. A projected proxy fraction of zero or one is not sufficient.
    /// `end` is the arriving raw site, including zero on a closing interval.
    fn append_contact_requests(
        &self,
        end: usize,
        endpoint: Option<usize>,
        point: &[crate::geometry::ExactDyadic; 3],
        distance: f64,
        requests: &mut Vec<ordinates::RootRequest>,
    ) -> Result<()> {
        let fields = fields::OffsetFields::new(self.original);
        if let Some(vertex) = endpoint {
            for corner in self.sources.corners(vertex) {
                self.append_corner_requests(corner as usize, &fields, requests)?;
            }
            return Ok(());
        }
        match self
            .sources
            .vertices
            .get(end)
            .expect("an offset interval ends at one of its sites")
            .incoming
        {
            super::walk::WalkSpanSource::Carrier(edge) => {
                let edge = edge as usize;
                let first = if self.reversed {
                    self.original_corner(crate::geometry::wrap_index(
                        edge.wrapping_add(1),
                        self.records.corner_records.len(),
                    ))
                } else {
                    self.original_corner(edge)
                };
                let record = self
                    .records
                    .corner_records
                    .get(first)
                    .expect("a carrier starts at an original corner")
                    .end
                    .wrapping_sub(1);
                requests.push(fields.carrier(record, distance, point)?);
            },
            super::walk::WalkSpanSource::Corner(corner) => {
                self.append_corner_requests(corner as usize, &fields, requests)?;
            },
        }
        Ok(())
    }
}

/// The planned offset curve with the buffer's join vocabulary: round
/// fillet arcs, limit-clipped miters, or bevels — positive
/// `distance` offsets LEFT of the line direction, negative RIGHT, and the
/// output keeps the input direction either way (the left side is the
/// right-offset of the REVERSED walk, un-reversed after emission). Closed
/// inputs offset cyclically and close the output. One returned coordinate is a
/// collapsed point; `None` means that the source has no usable segment.
#[cfg(test)]
pub(crate) fn offset_curve_points<C: Coordinates + ?Sized>(
    points: &C,
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Vec<Point>>> {
    let Some(plan) = prepare_offset_walk(points, distance, rule, tolerance, budget)? else {
        return Ok(None);
    };
    let result = materialize_offset_points(plan, budget)?;
    Ok((!result.is_empty()).then_some(result))
}

/// Publish a previously admitted walk with its original stored-record fields.
fn materialize_offset_points<C: Coordinates + ?Sized>(
    prepared: PreparedOffset<'_, C>,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Point>> {
    let PreparedOffset {
        original: points,
        records: source,
        walk,
        xs,
        ys,
        sources,
        reversed: left,
    } = prepared;
    let closed = source.closed();
    // Each output vertex inherits the ordinates of the source vertex it
    // derives from (arc and join points belong to their corner) — the same
    // per-vertex Z/M carry the miter emitter always had.
    let mut result = Vec::with_capacity(xs.len());
    for (vertex, (x, y)) in std::iter::zip(xs, ys).enumerate() {
        let mut origins = sources.corners(vertex);
        let corner = origins.next().expect("an emitted site has a corner image") as usize;
        let origin = *walk
            .get(corner)
            .expect("corner image belongs to the original walk");
        let Some(extra) = origins.next() else {
            result.push(Point::new_raw_axes(
                x,
                y,
                ZOrdinate(origin.z()),
                MOrdinate(origin.m()),
            ));
            continue;
        };
        // Coincident corner images retain their original stored-record weights.
        // Averaging the precomposed corner values would count groups equally.
        let mut values = std::iter::once(corner as u32)
            .chain(std::iter::once(extra))
            .chain(origins)
            .flat_map(|corner| {
                let corner = corner as usize;
                let original = if left {
                    source
                        .corner_records
                        .len()
                        .wrapping_sub(1)
                        .wrapping_sub(corner)
                } else {
                    corner
                };
                source.records_at_corner(original)
            })
            .map(|record| (record, points.nth_coord(record)))
            .filter(|(_, point)| point.x.is_finite() && point.y.is_finite())
            .map(|(record, point)| ordinates::SourceValue::vertex(0, record, point))
            .collect();
        let (z, m) = ordinates::resolve_original_values(
            &mut values,
            points
                .first_coord()
                .expect("an offset has original records")
                .axes(),
            |_| None,
        )?;
        result.push(Point::new_raw_axes(x, y, z, m));
    }
    // A conflict at one required corner drops that axis for the whole emitted
    // line, rather than making a mixed-axis CoordSeq or overwriting other fields.
    let keep_z = result.iter().all(|point| point.z().is_some());
    let keep_m = result.iter().all(|point| point.m().is_some());
    for point in &mut result {
        *point = Point::new_raw_axes(
            point.x,
            point.y,
            ZOrdinate(if keep_z { point.z() } else { None }),
            MOrdinate(if keep_m { point.m() } else { None }),
        );
    }
    if let [point] = result.as_mut_slice() {
        use crate::geometry::ordinates::{SourceValue, resolve_original_values};

        let axes = points
            .first_coord()
            .expect("a collapsed walk has an original source")
            .axes();
        if axes.has_z() || axes.has_m() {
            let mut values = points
                .iter_coords()
                .enumerate()
                .filter(|(_, source)| source.x.is_finite() && source.y.is_finite())
                .map(|(index, source)| SourceValue::vertex(0, index, source))
                .collect();
            let (z, m) = resolve_original_values(&mut values, axes, |_| None)?;
            *point = Point::new_raw_axes(point.x, point.y, z, m);
        }
        budget.add(1)?;
        return Ok(result);
    }
    if closed && let Some(&first) = result.first() {
        // `WalkPlan` is open for the offset/winding shared representation;
        // this public closed curve owns one more coordinate and admits it
        // before appending, rather than reviving the old input-size estimate.
        budget.check_additional(result.len().saturating_add(1))?;
        result.push(first);
    }
    if left {
        result.reverse();
    }
    budget.add(result.len())?;
    Ok(result)
}

/// The default miter limit, in offset widths from the vertex.
///
/// A near-reversal turn otherwise sends the miter intersection toward
/// infinity; styled miter walks clip it flat at the declared reach.
pub(crate) const DEFAULT_MITER_LIMIT: f64 = 5.0;

/// Shared miter geometry before the caller applies its local join vocabulary.
pub(crate) enum MiterConstruction {
    WithinLimit(XY),
    Clipped { entry: XY, exit: XY },
    Unusable,
}

pub(crate) fn miter_join(
    incoming: Segment,
    outgoing: Segment,
    vertex: Point,
    distance: f64,
    limit: f64,
) -> MiterConstruction {
    let Some(point) = line_intersection(incoming, outgoing) else {
        return MiterConstruction::Unusable;
    };
    if miter_within_limit(point, vertex, distance, limit) {
        return MiterConstruction::WithinLimit(point);
    }
    let Some((entry, exit)) = clipped_miter(incoming, outgoing, vertex, point, distance, limit)
    else {
        return MiterConstruction::Unusable;
    };
    MiterConstruction::Clipped { entry, exit }
}

/// Compare miter reach against `limit * distance` without squaring either
/// quantity. The ordinary comparison keeps its direct rounding; subnormal and
/// overflow cases compare both sides in a common finite scale. Equality is
/// intentionally within-limit, so the clipped form begins strictly above the
/// declared reach.
fn miter_within_limit(point: XY, vertex: Point, distance: f64, limit: f64) -> bool {
    let distance = distance.abs();
    let same = same_point(point, vertex);
    let Some((dx, dy, source_scale)) = source_vector(vertex.xy(), point) else {
        return false;
    };
    let reach = dx.hypot(dy);
    let scaled_distance = distance * source_scale;
    let allowed = scaled_distance * limit;
    if same {
        return true;
    }
    if distance == 0.0 {
        return false;
    }
    if reach.is_normal() && allowed.is_normal() {
        return reach <= allowed;
    }
    if reach.is_finite() && allowed.is_infinite() {
        return true;
    }
    if reach.is_infinite() && allowed.is_finite() {
        return false;
    }
    let scale = dx.abs().max(dy.abs()).max(scaled_distance);
    if scale == 0.0 || !scale.is_finite() {
        return scaled_distance.is_infinite();
    }
    (dx / scale).hypot(dy / scale) <= (scaled_distance / scale) * limit
}

fn clipped_miter(
    incoming: Segment,
    outgoing: Segment,
    vertex: Point,
    point: XY,
    distance: f64,
    limit: f64,
) -> Option<(XY, XY)> {
    let allowed = distance.abs() * limit;
    if !allowed.is_finite() {
        return None;
    }
    let (ux, uy) = unit_direction(point, vertex)?;
    let mid = Point::new_raw_xy(vertex.x + allowed * ux, vertex.y + allowed * uy);
    if !mid.x.is_finite() || !mid.y.is_finite() {
        return None;
    }
    let clip = Segment {
        start: mid.into(),
        end: Point::new_raw_xy(mid.x - uy, mid.y + ux).into(),
    };
    let entry = line_intersection(incoming, clip)?;
    let exit = line_intersection(outgoing, clip)?;
    (entry.x.is_finite() && entry.y.is_finite() && exit.x.is_finite() && exit.y.is_finite())
        .then_some((entry, exit))
}

fn unit_direction(point: XY, vertex: Point) -> Option<(f64, f64)> {
    let (dx, dy, _) = source_vector(vertex.xy(), point)?;
    let scale = dx.abs().max(dy.abs());
    let (dx, dy) = if scale.is_finite() && scale > 0.0 {
        (dx / scale, dy / scale)
    } else {
        return None;
    };
    let length = dx.hypot(dy);
    (length > 0.0 && length.is_finite()).then_some((dx / length, dy / length))
}

pub(crate) fn line_intersection(left: Segment, right: Segment) -> Option<XY> {
    let x_extent = left
        .start
        .x
        .abs()
        .max(left.end.x.abs())
        .max(right.start.x.abs())
        .max(right.end.x.abs());
    let y_extent = left
        .start
        .y
        .abs()
        .max(left.end.y.abs())
        .max(right.start.y.abs())
        .max(right.end.y.abs());
    if !x_extent.is_finite() || !y_extent.is_finite() {
        return None;
    }
    let (x_scale, y_scale) = (axis_pow2_scale(x_extent), axis_pow2_scale(y_extent));
    let left_dx = scaled_residual(left.end.x, left.start.x, x_scale);
    let left_dy = scaled_residual(left.end.y, left.start.y, y_scale);
    let right_dx = scaled_residual(right.end.x, right.start.x, x_scale);
    let right_dy = scaled_residual(right.end.y, right.start.y, y_scale);
    let offset_x = scaled_residual(right.start.x, left.start.x, x_scale);
    let offset_y = scaled_residual(right.start.y, left.start.y, y_scale);
    if ![left_dx, left_dy, right_dx, right_dy, offset_x, offset_y]
        .into_iter()
        .all(f64::is_finite)
    {
        return None;
    }
    let denominator = left_dx * right_dy - left_dy * right_dx;
    if denominator == 0.0 || !denominator.is_finite() {
        return None;
    }
    let numerator = offset_x * right_dy - offset_y * right_dx;
    let fraction = numerator / denominator;
    if !fraction.is_finite() {
        return None;
    }
    let point = XY::new(
        interpolate_f64(left.start.x, left.end.x, fraction),
        interpolate_f64(left.start.y, left.end.y, fraction),
    );
    (point.x.is_finite() && point.y.is_finite()).then_some(point)
}

pub(crate) fn reversed_points<C: Coordinates + ?Sized>(points: &C) -> Vec<Point> {
    points.iter_coords().rev().collect()
}

impl Shape {
    pub(crate) fn offset_curve_budgeted(
        &self,
        distance: f64,
        join_style: BufferJoinStyle,
        tolerance: Option<f64>,
        miter_limit: Positive,
        mode: crate::geometry::OffsetMode,
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        let distance = Finite::try_new("distance", distance)?.get();
        if same_topological_coordinate(distance, 0.0) {
            row::validate_lineal(self)?;
            return Ok(self.clone());
        }
        if matches!(mode, crate::geometry::OffsetMode::Clean) {
            return clean::offset(self, distance, join_style, tolerance, miter_limit, budget);
        }
        row::raw(
            self,
            distance,
            WalkJoinRule::new(join_style, miter_limit.get()),
            tolerance,
            budget,
        )
    }
}
