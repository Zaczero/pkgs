use super::{
    Bounds, GateOperand, GeographicPrepared, GeographicTopologyRoute, OnceCell, PointMembership,
    Predicate, PredicateSpec, PreparedPlan, PreparedTopologyPair, ShapeRow, row_point_intersection,
    topology_pair_after_gates,
};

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
        self.cartesian_topology(row, bounds, prepare)
    }

    fn cartesian_topology<P: std::ops::Deref<Target = PreparedPlan>>(
        &self,
        row: ShapeRow<'_>,
        bounds: Option<Bounds>,
        prepare: impl FnOnce() -> crate::error::Result<P>,
    ) -> crate::error::Result<bool> {
        let predicate = self.spec.predicate;
        let element = GateOperand::cartesian(row, bounds);
        let (left, right) = self.ordered(&self.gate, &element);
        if let Some(verdict) = self.spec.pre_topology(left, right) {
            return Ok(verdict);
        }
        if matches!(predicate, Predicate::Intersects | Predicate::Disjoint) {
            if self.gate.rectangle == Some(true)
                && let Some(rect) = self.gate.bounds
                && let Some(intersects) = crate::geometry::rectangle_intersects_row(rect, row)
            {
                return Ok(intersects != (predicate == Predicate::Disjoint));
            }
            if self.gate.kind == super::GeometryKind::Point
                && let Some(verdict) =
                    row_point_intersection(self.spec, ShapeRow::Shape(self.scalar.shape()), row)?
            {
                return Ok(verdict);
            }
        } else {
            return crate::geometry::evaluate_cartesian_prepared_row(
                self.scalar,
                row,
                self.scalar_is_left,
                predicate,
            );
        }
        let element = prepare()?;
        let (left, right) = self.ordered(self.scalar, &element);
        topology_pair_after_gates(self.spec, &PreparedTopologyPair::Cartesian { left, right })
    }

    /// Fast path for geographic predicates when both the fixed scalar operand's
    /// bounds and the candidate element's bounds satisfy
    /// [`crate::geographic::GeographicFrame::bounds_certify_ordinary_support`].
    /// Both operands are then certified to lie in one open, non-polar chart, so
    /// evaluation routes directly to Cartesian without materializing
    /// [`GeographicPrepared`].
    pub(crate) fn geographic_ordinary_fast<P: std::ops::Deref<Target = PreparedPlan>>(
        &self,
        frame: crate::geographic::GeographicFrame,
        row: ShapeRow<'_>,
        bounds: Option<Bounds>,
        element_count: usize,
        prepare: impl FnOnce() -> crate::error::Result<P>,
    ) -> Option<crate::error::Result<bool>> {
        let scalar_bounds = self.gate.bounds?;
        if !frame.bounds_certify_ordinary_support(scalar_bounds) {
            return None;
        }
        let element_bounds = bounds.or_else(|| row.quick_bounds())?;
        if !frame.bounds_certify_ordinary_support(element_bounds) {
            return None;
        }
        Some(self.cartesian(row, Some(element_bounds), element_count, prepare))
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
}
