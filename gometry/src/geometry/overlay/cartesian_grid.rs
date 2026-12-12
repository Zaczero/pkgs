//! Operation-scoped joint grid reconstruction and atomic result assembly.

use super::ExactSourceInventory;
pub(in crate::geometry) use super::exact_partition::joint_grid::snap_polygon;
use super::exact_partition::joint_grid::{Unresolved, overlay_inventory};
use super::operation_rows::{OverlayGroups, paired_rows};
use crate::error::{BatchError, BatchResult, Result};
use crate::geometry::constructive::{PlanarGrid, snap_point_to_grid_with_work};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::storage::{ArrayRows, LogicalRow, ShapeRow};
use crate::geometry::topology::ExactGeographicTopology;
use crate::geometry::topology::grid_recovery::GridWork;
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, OverlayOp, PrecisionAddress, Shape,
    SourceArcContext,
};
use crate::work::Work;

#[derive(Debug)]
pub(crate) enum GridOutcome<T> {
    Ready(T),
    Unresolved(usize),
    Incompatible(usize),
}

impl<T> GridOutcome<T> {
    #[cfg(test)]
    fn map<U>(self, f: impl FnOnce(T) -> U) -> GridOutcome<U> {
        match self {
            Self::Ready(value) => GridOutcome::Ready(f(value)),
            Self::Unresolved(index) => GridOutcome::Unresolved(index),
            Self::Incompatible(index) => GridOutcome::Incompatible(index),
        }
    }

    /// Preserve the distinction between a proved obstruction and an incomplete planner.
    pub(crate) fn finish(
        self,
        operation: &'static str,
        address: impl FnOnce(usize) -> PrecisionAddress,
    ) -> Result<T> {
        let (index, incomplete) = match self {
            Self::Ready(value) => return Ok(value),
            Self::Unresolved(index) => (index, true),
            Self::Incompatible(index) => (index, false),
        };
        let address = address(index);
        if incomplete {
            Err(crate::error::ErrorKind::IntegrationIncomplete {
                component: "joint grid overlay",
                missing: format!("no qualified reconstruction for {operation}{address}").into(),
            }
            .into())
        } else {
            Err(GeometryErrorKind::PrecisionIncompatible { operation, address }.into())
        }
    }
}

fn select(
    operands: &[ShapeRow<'_>],
    grid: PlanarGrid,
    op: OverlayOp,
) -> Result<GridOutcome<Shape>> {
    let axes = declared_axes(operands, op, &mut crate::work::Unmetered)?;
    let source = ExactSourceInventory::from_rows(operands.iter().copied())?;
    Ok(match overlay_inventory(&source, grid, op, axes)? {
        Ok(shape) if shape.is_empty() => GridOutcome::Ready(typed_empty(operands, op, axes)),
        Ok(shape) => GridOutcome::Ready(shape),
        Err(Unresolved::Incompatible) => GridOutcome::Incompatible(0),
        Err(Unresolved::Authority | Unresolved::Recourse) => GridOutcome::Unresolved(0),
    })
}

fn declared_axes(
    operands: &[ShapeRow<'_>],
    op: OverlayOp,
    work: &mut impl Work,
) -> Result<CoordinateAxes> {
    let Some(first) = operands.first() else {
        return Err(GeometryErrorKind::EmptyGeometrySequence {
            operation: op.name(),
        }
        .into());
    };
    if op == OverlayOp::Difference {
        return first
            .axes_with_work(work)
            .map_err(|error| -> crate::error::Error { error.into() });
    }
    let mut axes = CoordinateAxes::XY;
    for row in operands {
        axes = axes.union(
            row.axes_with_work(work)
                .map_err(|error| -> crate::error::Error { error.into() })?,
        );
    }
    Ok(axes)
}

fn typed_empty(operands: &[ShapeRow<'_>], op: OverlayOp, axes: CoordinateAxes) -> Shape {
    let mut dimensions = operands
        .iter()
        .copied()
        .map(ShapeRow::topological_dimension);
    let dimension = match op {
        OverlayOp::Intersection => dimensions.min(),
        OverlayOp::Union | OverlayOp::SymmetricDifference => dimensions.max(),
        OverlayOp::Difference => dimensions.next(),
    }
    .expect("admitted operands");
    super::nary::empty_shape_for_dimension_with_axes(dimension, axes)
}

/// One broadcast column, before two-column length admission.
pub(crate) enum Column<'a> {
    Scalar(ShapeRow<'a>),
    Array(&'a ArrayRows),
}

/// An admitted binary operation. Scalars expand to the other column's length;
/// two arrays never broadcast even if one of them contains just one row.
struct BinaryRows<'a> {
    left: Column<'a>,
    right: Column<'a>,
    len: usize,
}

impl<'a> BinaryRows<'a> {
    fn new(left: Column<'a>, right: Column<'a>) -> crate::error::Result<Self> {
        let len = match (&left, &right) {
            (Column::Array(a), Column::Array(b)) if a.len() != b.len() => {
                return Err(crate::geometry::GeometryErrorKind::message(format!(
                    "GeometryArray operands must have the same length, got {} and {}",
                    a.len(),
                    b.len()
                )));
            },
            (Column::Array(rows), _) | (_, Column::Array(rows)) => rows.len(),
            (Column::Scalar(_), Column::Scalar(_)) => 1,
        };
        Ok(Self { left, right, len })
    }

    const fn len(&self) -> usize {
        self.len
    }

    /// Visit every destination row with its original logical position, stopping
    /// at the first failure. No scalar is interpreted when the array is empty.
    fn try_visit<E>(
        self,
        mut visit: impl FnMut(usize, Option<[ShapeRow<'a>; 2]>) -> Result<(), E>,
    ) -> Result<(), E> {
        let present = |row: LogicalRow<'a>| row.present().map(|(_, row)| row);
        match (self.left, self.right) {
            (Column::Array(a), Column::Array(b)) => paired_rows(a, b)
                .enumerate()
                .try_for_each(|(i, pair)| visit(i, pair.map(Into::into))),
            (Column::Scalar(a), Column::Array(b)) => b
                .logical_rows()
                .enumerate()
                .try_for_each(|(i, row)| visit(i, present(row).map(|b| [a, b]))),
            (Column::Array(a), Column::Scalar(b)) => a
                .logical_rows()
                .enumerate()
                .try_for_each(|(i, row)| visit(i, present(row).map(|a| [a, b]))),
            (Column::Scalar(a), Column::Scalar(b)) => visit(0, Some([a, b])),
        }
    }
}

/// A row/group refusal aborts staged assembly without dropping its cause or address.
enum GridStop {
    Unresolved(usize),
    Incompatible(usize),
    Failed(BatchError),
}

impl GridStop {
    fn selection(
        index: usize,
        selection: Result<GridOutcome<Shape>>,
    ) -> std::result::Result<Shape, Self> {
        match selection.map_err(|error| Self::Failed((index, error).into()))? {
            GridOutcome::Ready(shape) => Ok(shape),
            GridOutcome::Unresolved(_) => Err(Self::Unresolved(index)),
            GridOutcome::Incompatible(_) => Err(Self::Incompatible(index)),
        }
    }

    fn assemble<T>(output: std::result::Result<T, Self>) -> BatchResult<GridOutcome<T>> {
        match output {
            Ok(output) => Ok(GridOutcome::Ready(output)),
            Err(Self::Unresolved(i)) => Ok(GridOutcome::Unresolved(i)),
            Err(Self::Incompatible(i)) => Ok(GridOutcome::Incompatible(i)),
            Err(Self::Failed(error)) => Err(error),
        }
    }
}

/// Reconstruct each present binary pair independently. Results are atomic.
#[cfg(test)]
fn binary(
    left: Column<'_>,
    right: Column<'_>,
    grid: PlanarGrid,
    op: OverlayOp,
) -> BatchResult<GridOutcome<Vec<Option<Shape>>>> {
    binary_with(BinaryRows::new(left, right)?, |operands| {
        select(operands, grid, op)
    })
}

fn binary_with(
    rows: BinaryRows<'_>,
    mut operation: impl FnMut(&[ShapeRow<'_>]) -> Result<GridOutcome<Shape>>,
) -> BatchResult<GridOutcome<Vec<Option<Shape>>>> {
    let mut out = Vec::with_capacity(rows.len());
    let result = rows.try_visit(|index, pair| {
        let shape = pair
            .map(|pair| GridStop::selection(index, operation(&pair)))
            .transpose()?;
        out.push(shape);
        Ok(())
    });
    GridStop::assemble(result.map(|()| out))
}

/// Private aggregate uses one inventory; missing rows are skipped but not
/// present empties, which participate in e.g. intersection.
#[cfg(test)]
fn aggregate(rows: &ArrayRows, grid: PlanarGrid, op: OverlayOp) -> Result<GridOutcome<Shape>> {
    aggregate_with(rows, op, |operands| select(operands, grid, op))
}

fn aggregate_with(
    rows: &ArrayRows,
    op: OverlayOp,
    operation: impl FnOnce(&[ShapeRow<'_>]) -> Result<GridOutcome<Shape>>,
) -> Result<GridOutcome<Shape>> {
    let rows = rows
        .present_rows()
        .map(|(_, row)| {
            GeometryErrorKind::reject_curves(row.extended_kind(), op.aggregate_name())?;
            Ok(row)
        })
        .collect::<Result<Vec<_>>>()?;
    op.require_aggregate_operand(rows.len())?;
    operation(&rows)
}

/// Private grouped consumer of the shared first-present group owner. Keys are
/// already classified to native integer IDs.
#[cfg(test)]
fn grouped(
    rows: &ArrayRows,
    keys: &[u32],
    grid: PlanarGrid,
) -> BatchResult<GridOutcome<Vec<(u32, Shape)>>> {
    grouped_with(rows, keys, |operands| {
        select(operands, grid, OverlayOp::Union)
    })
}

#[cfg(test)]
fn grouped_with(
    rows: &ArrayRows,
    keys: &[u32],
    operation: impl FnMut(&[ShapeRow<'_>]) -> Result<GridOutcome<Shape>>,
) -> BatchResult<GridOutcome<Vec<(u32, Shape)>>> {
    if rows.len() != keys.len() {
        return Err(
            GeometryErrorKind::message("grid group keys do not align with logical rows").into(),
        );
    }
    let mut ids = std::collections::BTreeMap::new();
    let mut groups = OverlayGroups::new();
    for (logical, row) in rows.present_rows() {
        let key = *keys.get(logical).expect("keys aligned to logical rows");
        match ids.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => groups.append(*entry.get(), row),
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(groups.insert(key, row));
            },
        }
    }
    group_with(groups, operation)
        .map(|out| out.map(|(shapes, keys)| keys.into_iter().zip(shapes).collect()))
}

fn group_with<K>(
    groups: OverlayGroups<K, ShapeRow<'_>>,
    mut operation: impl FnMut(&[ShapeRow<'_>]) -> Result<GridOutcome<Shape>>,
) -> BatchResult<GridOutcome<(Vec<Shape>, Vec<K>)>> {
    let output = Vec::with_capacity(groups.len());
    GridStop::assemble(groups.try_fold(output, |out, index, group| {
        out.push(GridStop::selection(index, operation(group))?);
        Ok(())
    }))
}

/// One invocation owns one admitted lattice, native model and geographic work account.
pub(crate) struct GridInvocation<'a, 'metric, M: ChartMetric> {
    grid: PlanarGrid,
    context: SourceArcContext<'a, 'metric, M>,
    work: GridWork,
}

impl<'a, 'metric, M: ChartMetric> GridInvocation<'a, 'metric, M> {
    pub(crate) const fn new(
        grid: PlanarGrid,
        context: SourceArcContext<'a, 'metric, M>,
        op: OverlayOp,
    ) -> Self {
        // Private qualification allowance, shared across all rows and groups.
        Self {
            grid,
            context,
            work: GridWork::new(op.name(), 8_000_000),
        }
    }

    pub(crate) fn select(
        &mut self,
        rows: &[ShapeRow<'_>],
        op: OverlayOp,
    ) -> Result<GridOutcome<Shape>> {
        op.require_aggregate_operand(rows.len())?;
        if self.context.domain() == crate::geometry::TopologyDomain::Cartesian {
            select(rows, self.grid, op)
        } else {
            let (size, origin) = self.grid.parameters();
            select_geographic(rows, size, origin, op, &self.context, &mut self.work)
        }
    }

    pub(crate) fn binary(
        &mut self,
        left: Column<'_>,
        right: Column<'_>,
        op: OverlayOp,
    ) -> BatchResult<GridOutcome<Vec<Option<Shape>>>> {
        let rows = BinaryRows::new(left, right)?;
        self.charge_rows(rows.len())?;
        binary_with(rows, |pair| self.select(pair, op))
    }

    pub(crate) fn aggregate(
        &mut self,
        rows: &ArrayRows,
        op: OverlayOp,
    ) -> Result<GridOutcome<Shape>> {
        self.charge_rows(rows.len())?;
        aggregate_with(rows, op, |operands| self.select(operands, op))
    }

    pub(crate) fn grouped<K>(
        &mut self,
        groups: OverlayGroups<K, ShapeRow<'_>>,
        logical_count: usize,
    ) -> BatchResult<GridOutcome<(Vec<Shape>, Vec<K>)>> {
        self.charge_rows(logical_count)?;
        group_with(groups, |rows| self.select(rows, OverlayOp::Union))
    }

    fn charge_rows(&mut self, count: usize) -> Result<()> {
        if self.context.domain().is_geographic() {
            self.work.charge_product_into_error(count, 1)?;
        }
        Ok(())
    }
}

/// Held geographic lattice, model and account for one logical operation.
/// A broadcast reconstructs each pair separately; an aggregate jointly.
#[cfg(test)]
struct GeographicGrid<'a, 'ctx, 'metric, M: ChartMetric> {
    size: (f64, f64),
    origin: (f64, f64),
    context: &'a SourceArcContext<'ctx, 'metric, M>,
    work: &'a mut GridWork,
}

#[cfg(test)]
impl<M: ChartMetric> GeographicGrid<'_, '_, '_, M> {
    fn binary(
        &mut self,
        left: Column<'_>,
        right: Column<'_>,
        op: OverlayOp,
    ) -> BatchResult<GridOutcome<Vec<Option<Shape>>>> {
        let rows = BinaryRows::new(left, right)?;
        self.work.charge_product_into_error(rows.len(), 1)?;
        binary_with(rows, |operands| self.select(operands, op))
    }

    fn aggregate(&mut self, rows: &ArrayRows, op: OverlayOp) -> Result<GridOutcome<Shape>> {
        self.work.charge_product_into_error(rows.len(), 1)?;
        aggregate_with(rows, op, |operands| self.select(operands, op))
    }

    fn grouped(
        &mut self,
        rows: &ArrayRows,
        keys: &[u32],
    ) -> BatchResult<GridOutcome<Vec<(u32, Shape)>>> {
        self.work.charge_product_into_error(rows.len(), 1)?;
        grouped_with(rows, keys, |operands| {
            self.select(operands, OverlayOp::Union)
        })
    }

    fn select(&mut self, operands: &[ShapeRow<'_>], op: OverlayOp) -> Result<GridOutcome<Shape>> {
        select_geographic(
            operands,
            self.size,
            self.origin,
            op,
            self.context,
            self.work,
        )
    }
}

fn select_geographic<M: crate::geometry::ChartMetric>(
    operands: &[ShapeRow<'_>],
    size: (f64, f64),
    origin: (f64, f64),
    op: OverlayOp,
    context: &crate::geometry::SourceArcContext<'_, '_, M>,
    work: &mut GridWork,
) -> Result<GridOutcome<Shape>> {
    use crate::geometry::topology::ChartGridSelection;
    use crate::geometry::topology::grid_recovery::{self, Reconstruction};
    use crate::geometry::{GeometryKind, Strictness, TopologyDomain};
    work.charge_product_into_error(operands.len(), 1)?;
    let axes = declared_axes(operands, op, work)?;
    let shape = match context.domain() {
        domain @ TopologyDomain::Spherical(frame) => {
            let sources =
                SourceCatalog::collect_with_work(domain, operands.iter().copied(), axes, work)?;
            match grid_recovery::select(sources, size, origin, axes, op, context, work)? {
                Reconstruction::Selected {
                    shape,
                    witness,
                    conflicts,
                } => {
                    let _ = (witness, conflicts);
                    shape
                },
                terminal @ (Reconstruction::Incompatible | Reconstruction::Unresolved) => {
                    // Check only the ordinary model domain, not row validity:
                    // lenient set selection can interpret an invalid ring.
                    for operand in operands {
                        work.charge_into_error(1)?;
                        let original = operand.to_shape()?;
                        crate::geometry::for_each_parity_leaf_with_work(
                            &original,
                            work,
                            |leaf, _, work| {
                                let count = crate::geometry::ShapeCountQuery::default()
                                    .coordinates(leaf)?;
                                work.charge_product_into_error(count, 1)
                            },
                        )?;
                        crate::geographic::admit_coordinates(frame, &original)
                            .map_err(|error| super::nary::overlay_view_error(&error))?;
                    }
                    let originals = SourceCatalog::collect_with_work(
                        domain,
                        operands.iter().copied(),
                        CoordinateAxes::XY,
                        work,
                    )?;
                    for edge in originals.edges() {
                        crate::geographic::NormalArc::from_admitted_with_work(frame, &edge, work)?;
                    }
                    return Ok(match terminal {
                        Reconstruction::Incompatible => GridOutcome::Incompatible(0),
                        Reconstruction::Unresolved => GridOutcome::Unresolved(0),
                        Reconstruction::Selected { .. } => {
                            unreachable!("only terminal outcomes enter source diagnosis")
                        },
                    });
                },
            }
        },
        TopologyDomain::Chart(frame) => {
            let scalar_points = operands.iter().all(|row| row.kind() == GeometryKind::Point);
            let mut counts = crate::geometry::ShapeCountQuery::default();
            let mut original = Vec::with_capacity(operands.len());
            for row in operands {
                work.charge_into_error(1)?;
                if row.kind() == GeometryKind::GeometryCollection {
                    let shape = row.to_shape()?;
                    // Admission visits immutable owners, not expanded DAG
                    // occurrences. Boolean selection still sees one row.
                    crate::geometry::for_each_parity_leaf_with_work(
                        &shape,
                        work,
                        |leaf, _, work| {
                            let coordinates =
                                crate::geometry::ShapeCountQuery::default().coordinates(leaf)?;
                            work.charge_product_into_error(coordinates, 1)
                        },
                    )?;
                    original.push(shape);
                    continue;
                }
                if !row.is_empty() {
                    let coordinates = row.coordinates(&mut counts)?;
                    let admits_coordinates = match row.kind() {
                        GeometryKind::LineString | GeometryKind::MultiLineString => {
                            coordinates >= 2
                        },
                        GeometryKind::Point => coordinates == 1,
                        GeometryKind::MultiPoint => coordinates >= 1,
                        // Full has no authored boundary; Chart owns that interpretation.
                        GeometryKind::Polygon | GeometryKind::MultiPolygon => {
                            coordinates == 0 || coordinates >= 4
                        },
                        GeometryKind::GeometryCollection => {
                            unreachable!("collection was admitted by stored owner")
                        },
                        kind @ crate::geometry::extended_kind!() => {
                            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                                "this operation",
                                kind,
                            ));
                        },
                    };
                    if !admits_coordinates {
                        return Ok(GridOutcome::Unresolved(0));
                    }
                    work.charge_product_into_error(coordinates, 1)?;
                }
                original.push(row.to_shape()?);
            }
            let inputs =
                crate::geographic::GeographicInputs::try_from_shapes(frame, original.iter())
                    .map_err(|error| super::nary::overlay_view_error(&error))?;
            let selected = ExactGeographicTopology::select_grid_chart(
                frame,
                inputs.views(),
                size,
                origin,
                axes,
                op,
                context.metric_access(),
                work,
            )?;
            match selected {
                ChartGridSelection::Selected(shape) => shape,
                ChartGridSelection::IncompatibleMandatoryPin
                | ChartGridSelection::IncompatibleSelectedSignedBranch => {
                    return Ok(GridOutcome::Incompatible(0));
                },
                ChartGridSelection::Unresolved if scalar_points => {
                    // Preserve the established scalar-point quotient path when
                    // the closed drawing cannot supply ports (e.g. a pole).
                    let mut snapped = Vec::with_capacity(operands.len());
                    for row in operands {
                        work.charge_into_error(1)?;
                        if let Some(point) = row.point() {
                            let q = snap_point_to_grid_with_work(point, size, origin, work)?;
                            if frame.canonical_computed_point(q).ok() != Some(q) {
                                return Ok(GridOutcome::Unresolved(0));
                            }
                            snapped.push(Shape::Point(q));
                        } else {
                            snapped.push(Shape::typed_empty(GeometryKind::Point, row.axes()));
                        }
                    }
                    work.charge_product_into_error(snapped.len().saturating_add(1), 8)?;
                    super::nary::overlay_all(&snapped, context.domain(), op, Strictness::Lenient)?
                },
                ChartGridSelection::Unresolved => return Ok(GridOutcome::Unresolved(0)),
            }
        },
        TopologyDomain::Cartesian => return Ok(GridOutcome::Unresolved(0)),
    };
    Ok(GridOutcome::Ready(if shape.is_empty() {
        typed_empty(operands, op, axes)
    } else {
        shape
    }))
}

#[cfg(test)]
mod tests;
