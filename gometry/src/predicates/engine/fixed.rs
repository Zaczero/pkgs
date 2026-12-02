use super::{
    Bounds, GateOperand, GeographicPrepared, GeographicTopologyRoute, OnceCell, PointMembership,
    Predicate, PredicateSpec, PreparedPlan, PreparedTopologyPair, ShapeRow, row_point_intersection,
    topology_pair_after_gates,
};
use crate::geometry::{exposed_box_side_intersects, polygon_intersects_rectangle_fast};

/// Predicate evaluation against one fixed operand. Callers own row selection,
/// storage products and result publication; this owner retains query facts.
pub(crate) struct FixedPredicate<'a> {
    spec: &'a PredicateSpec,
    scalar: &'a PreparedPlan,
    scalar_is_left: bool,
    gate: GateOperand<'a>,
    point_membership: Option<PointMembership>,
    point_queries: OnceCell<crate::geometry::PreparedPointQueries<'a>>,
    exact_topology: OnceCell<std::sync::Arc<crate::geometry::ExactGeographicTopology>>,
    spherical_points: std::cell::RefCell<Option<Box<crate::geometry::PreparedSphericalPoints>>>,
}

impl<'a> FixedPredicate<'a> {
    pub(crate) fn new(
        spec: &'a PredicateSpec,
        scalar: &'a PreparedPlan,
        scalar_is_left: bool,
    ) -> Self {
        Self {
            spec,
            scalar,
            scalar_is_left,
            gate: GateOperand::fixed(scalar.shape(), scalar.bounds()),
            point_membership: spec
                .predicate
                .point_membership(!scalar_is_left)
                .or_else(|| {
                    matches!(spec.predicate, Predicate::Intersects | Predicate::Disjoint)
                        .then_some(PointMembership::BoundaryInclusive)
                }),
            point_queries: OnceCell::new(),
            exact_topology: OnceCell::new(),
            spherical_points: std::cell::RefCell::new(None),
        }
    }

    pub(crate) fn kind_gate(&self, row: ShapeRow<'_>) -> Option<bool> {
        let (left, right) = self.ordered(self.gate.kind, row.kind());
        self.spec.predicate.kind_gate(left, right)
    }

    const fn ordered<T>(&self, scalar: T, element: T) -> (T, T) {
        if self.scalar_is_left {
            (scalar, element)
        } else {
            (element, scalar)
        }
    }

    pub(crate) fn cartesian<P: std::ops::Deref<Target = PreparedPlan>>(
        &self,
        row: ShapeRow<'_>,
        bounds: Option<Bounds>,
        element_count: usize,
        prepare: impl FnOnce() -> crate::error::Result<P>,
    ) -> crate::error::Result<bool> {
        let predicate = self.spec.predicate;
        if let Some(point) = row.point()
            && let Some(membership) = self.point_membership
        {
            let Some(bounds) = self
                .gate
                .bounds
                .filter(|bounds| bounds.contains_point(point.xy()))
            else {
                return Ok(predicate == Predicate::Disjoint);
            };
            if self.gate.rectangle == Some(true) {
                let location = if point.x > bounds.minx()
                    && point.x < bounds.maxx()
                    && point.y > bounds.miny()
                    && point.y < bounds.maxy()
                {
                    super::Loc::Interior
                } else {
                    super::Loc::Boundary
                };
                return Ok(membership.accepts(location) != (predicate == Predicate::Disjoint));
            }
            let queries = self
                .point_queries
                .get_or_try_init(|| self.scalar.prepare_point_queries(element_count))?;
            return Ok(queries.membership(point, membership)? != (predicate == Predicate::Disjoint));
        }
        if matches!(predicate, Predicate::Intersects | Predicate::Disjoint)
            && self.gate.rectangle == Some(true)
            && let Some(rect) = self.gate.bounds
            && let Some(intersects) = row.line_intersects_rectangle(rect)
        {
            return Ok(intersects != (predicate == Predicate::Disjoint));
        }
        self.cartesian_topology(row, bounds, prepare)
    }

    fn cartesian_topology<P: std::ops::Deref<Target = PreparedPlan>>(
        &self,
        row: ShapeRow<'_>,
        bounds: Option<Bounds>,
        _prepare: impl FnOnce() -> crate::error::Result<P>,
    ) -> crate::error::Result<bool> {
        let predicate = self.spec.predicate;
        let element = GateOperand::cartesian(row, bounds);
        if matches!(predicate, Predicate::Intersects | Predicate::Disjoint)
            && self.gate.rectangle == Some(true)
            && element.kind == super::GeometryKind::Polygon
            && let Some(rect) = self.gate.bounds
        {
            let Some(element_bounds) = element.bounds() else {
                return Ok(predicate == Predicate::Disjoint);
            };
            if let Some(intersects) = polygon_intersects_rectangle_fast(row, element_bounds, rect) {
                return Ok(intersects != (predicate == Predicate::Disjoint));
            }
            return crate::geometry::evaluate_cartesian_prepared_row_with_bounds(
                self.scalar,
                row,
                Some(element_bounds),
                self.scalar_is_left,
                predicate,
            );
        }
        let (left, right) = self.ordered(&self.gate, &element);
        if let Some(verdict) = self.spec.pre_topology(left, right) {
            return Ok(verdict);
        }
        if matches!(predicate, Predicate::Intersects | Predicate::Disjoint) {
            if self.gate.rectangle == Some(true)
                && let Some(rect) = self.gate.bounds
                && (element.has_support_inside_box(rect)
                    || element
                        .bounds()
                        .is_some_and(|bounds| exposed_box_side_intersects(row, bounds, rect)))
            {
                return Ok(predicate == Predicate::Intersects);
            }
            if self.gate.kind == super::GeometryKind::Point
                && let Some(verdict) =
                    row_point_intersection(self.spec, ShapeRow::Shape(self.scalar.shape()), row)?
            {
                return Ok(verdict);
            }
        }
        crate::geometry::evaluate_cartesian_prepared_row_with_bounds(
            self.scalar,
            row,
            element.bounds(),
            self.scalar_is_left,
            predicate,
        )
    }

    pub(crate) fn geographic(
        &self,
        scalar: GeographicPrepared<'_>,
        element: GeographicPrepared<'_>,
        element_count: usize,
    ) -> crate::error::Result<bool> {
        if scalar.chart_route().combine(element.chart_route()) == GeographicTopologyRoute::Cartesian
        {
            return self.cartesian(
                ShapeRow::Shape(element.plan().shape()),
                element.plan().bounds(),
                element_count,
                || Ok(element.plan()),
            );
        }
        if matches!(self.spec.predicate, Predicate::Intersects | Predicate::Disjoint)
            && self.gate.rectangle == Some(true)
            && let Some(rect) = self.gate.bounds
            && let Some(mut extent) = element.plan().bounds()
            && { extent.include_bounds(rect); scalar.frame().bounds_certify_ordinary_support(extent) }
            && let crate::geometry::Shape::Polygon(polygon) = scalar.plan().shape()
            && let Some(shell) = polygon.shell()
            // Four corners plus closure, already certified axis-aligned. The
            // winding and frame handedness distinguish this box from its complement.
            && shell.coords().xs().len() == 5
            && let Some(side) = polygon.ring_interior(0)
            && (side == crate::geometry::geographic_rectangle_side(scalar.frame())) == crate::geometry::ring_winding(shell).is_ccw()
            && let Some(hit) = ShapeRow::Shape(element.plan().shape()).line_intersects_rectangle(rect)
        {
            return Ok(hit != (self.spec.predicate == Predicate::Disjoint));
        }
        let scalar_gate = GateOperand {
            bounds_sound: scalar.bounds_sound(),
            ..self.gate
        };
        let element_gate = GateOperand::from_prepared(&element);
        let (left, right) = self.ordered(&scalar_gate, &element_gate);
        if let Some(verdict) = self.spec.pre_topology(left, right) {
            return Ok(verdict);
        }
        if self.spec.predicate == Predicate::Intersects
            && self.gate.rectangle == Some(false)
            && left.bounds_are_sound()
            && right.bounds_are_sound()
            && let Some(bounds) = element_gate.bounds
            && crate::geometry::is_axis_aligned_rectangle_row(element_gate.row, bounds)
            && let Some(location) = self
                .exact_topology
                .get_or_try_init(|| scalar.exact_topology())?
                .classify_rectangle(bounds)?
        {
            return Ok(matches!(
                location,
                crate::geometry::ExactGeographicRectangleLocation::Interior
                    | crate::geometry::ExactGeographicRectangleLocation::Boundary
            ));
        }
        let (left, right) = self.ordered(scalar, element);
        topology_pair_after_gates(
            self.spec,
            &PreparedTopologyPair::from_geographic(left, right),
        )
    }

    /// Classify a point in the fixed operand's selected original cells.
    pub(super) fn spherical_point(
        &self,
        row: ShapeRow<'_>,
        frame: crate::geographic::GeographicFrame,
    ) -> crate::error::Result<Option<bool>> {
        let (Some(point), Some(membership)) = (row.point(), self.point_membership) else {
            return Ok(None);
        };
        let location = self.spherical_prepared(frame)?.location(point)?;
        Ok(Some(self.point_verdict(membership, location)))
    }

    /// Select the same location-only lane as the singleton predicate.
    pub(super) fn spherical_probe(&self, row: ShapeRow<'_>) -> Option<crate::geometry::Point> {
        self.point_membership.and_then(|_| row.point())
    }

    /// Append one ordered run's answers after the entire locator succeeds.
    pub(super) fn spherical_point_run(
        &self,
        frame: crate::geographic::GeographicFrame,
        points: &[crate::geometry::Point],
        output: &mut Vec<bool>,
    ) -> crate::error::Result<()> {
        let membership = self.point_membership.expect("admitted spherical point run");
        let locations = self.spherical_prepared(frame)?.locations(points)?;
        output.extend(
            locations
                .into_iter()
                .map(|location| self.point_verdict(membership, location)),
        );
        Ok(())
    }

    fn point_verdict(&self, membership: PointMembership, location: super::Loc) -> bool {
        membership.accepts(location) != (self.spec.predicate == Predicate::Disjoint)
    }

    fn spherical_prepared(
        &self,
        frame: crate::geographic::GeographicFrame,
    ) -> crate::error::Result<std::cell::RefMut<'_, crate::geometry::PreparedSphericalPoints>> {
        let mut prepared = self.spherical_points.borrow_mut();
        if prepared
            .as_ref()
            .is_none_or(|points| points.frame() != frame)
        {
            let points = self.scalar.spherical_point_queries(frame)?;
            *prepared = Some(Box::new(points));
        }
        Ok(std::cell::RefMut::map(prepared, |points| {
            points.as_deref_mut().expect("prepared spherical operand")
        }))
    }

    /// General spherical pairs settle their joint source incidence.
    pub(crate) fn spherical(
        &self,
        element: &PreparedPlan,
        frame: crate::geographic::GeographicFrame,
    ) -> crate::error::Result<bool> {
        let (left, right) = self.ordered(self.scalar, element);
        topology_pair_after_gates(self.spec, &PreparedTopologyPair::Spherical {
            left,
            right,
            frame,
        })
    }
}
