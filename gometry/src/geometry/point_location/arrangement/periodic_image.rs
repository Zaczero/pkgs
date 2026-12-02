//! Borrowed periodic-image predicates on a selected literal planar arrangement.
//!
//! The labelled index owns membership. Periodic aliases nominate existing
//! preimages; directions are unioned before classifying an image boundary.
//! Scanline strips come from the index's persistent order, after polygon and
//! hole composition. Integer phases remain exact translations, not turn lists.

use std::cmp::Ordering;

use super::{
    AreaLocationLabels, CellLabels as _, ExactLocationGeometry, ExactLocationIndex, LocatedCell,
    direction_half, oriented_vector,
};
use crate::collections::try_partition_point;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::{Bounds, ExactRational, Loc, Point};
use crate::work::Unmetered;

type Scalar = ExactRational;
type Position = [Scalar; 2];

/// Original selected interface and its native partition-span identity.
///
/// Positions remain exact literal coordinates. A longitude phase translates
/// their image without changing this edge or its parameterization.
pub(in crate::geometry) struct PeriodicImageBoundary {
    pub(in crate::geometry) span: u32,
    pub(in crate::geometry) points: [Position; 2],
    outside: [ExactDyadic; 2],
}

/// Activity over an entire native edge parameter interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PeriodicBoundaryActivity {
    AllAbsorbed,
    AllActive,
    /// The interval needs subdivision or a numerical contact failure.
    Mixed,
}

/// Selected planar area viewed through one geographic longitude period.
///
/// This retains no new incidence or fill authority. Boundary descriptors and
/// tangent directions borrow their meaning from the same labelled index.
pub(in crate::geometry) struct PeriodicPlanarImageQuery<'a> {
    index: &'a ExactLocationIndex<AreaLocationLabels>,
    frame: GeographicFrame,
    period: Scalar,
    boundaries: Vec<PeriodicImageBoundary>,
    directions: Vec<[ExactDyadic; 2]>,
}

/// An exact affine longitude over one native y slab.
#[derive(Clone)]
struct Longitude {
    intercept: Scalar,
    slope: Scalar,
}

impl Longitude {
    fn through([a, b]: &[Position; 2]) -> Result<Self> {
        let slope = b[0]
            .try_subtract(&a[0])?
            .try_quotient(&b[1].try_subtract(&a[1])?)?;
        let intercept = a[0].try_subtract(&slope.try_product(&a[1])?)?;
        Ok(Self { intercept, slope })
    }

    fn at(&self, y: &Scalar) -> Result<Scalar> {
        self.intercept.try_add(&self.slope.try_product(y)?)
    }
}

/// An already-composed selected interval, before periodic image union.
#[derive(Clone)]
struct Strip {
    left: Longitude,
    right: Longitude,
}

/// Equal affine strip boundaries describe the same filled intervals throughout
/// consecutive slabs, even when original stations introduce an event between.
fn same_strips(first: &[Strip], second: &[Strip]) -> Result<bool> {
    if first.len() != second.len() {
        return Ok(false);
    }
    for (first, second) in first.iter().zip(second) {
        for (first, second) in [(&first.left, &second.left), (&first.right, &second.right)] {
            if !first.intercept.try_cmp(&second.intercept)?.is_eq()
                || !first.slope.try_cmp(&second.slope)?.is_eq()
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Two evaluations suffice for an affine range; a polar limit instead compares
/// its value followed by its one-sided derivative.
enum CoverDomain<'a> {
    Range(&'a [Scalar; 2]),
    Pole { y: &'a Scalar, inward: i8 },
}

impl CoverDomain<'_> {
    fn values(&self, longitude: &Longitude) -> Result<[Scalar; 2]> {
        match self {
            Self::Range(y) => Ok([longitude.at(&y[0])?, longitude.at(&y[1])?]),
            Self::Pole { y, inward } => Ok([
                longitude.at(y)?,
                longitude
                    .slope
                    .try_product(&Scalar::from_f64(f64::from(*inward)))?,
            ]),
        }
    }

    fn translate(&self, values: &[Scalar; 2], phase: &Scalar) -> Result<[Scalar; 2]> {
        Ok([values[0].try_subtract(phase)?, match self {
            Self::Range(_) => values[1].try_subtract(phase)?,
            Self::Pole { .. } => values[1].clone(),
        }])
    }

    fn constant(&self, value: &Scalar) -> [Scalar; 2] {
        match self {
            Self::Range(_) => [value.clone(), value.clone()],
            Self::Pole { .. } => [value.clone(), Scalar::zero()],
        }
    }

    fn no_greater(&self, a: &[Scalar; 2], b: &[Scalar; 2]) -> Result<bool> {
        let first = a[0].try_cmp(&b[0])?;
        Ok(match self {
            Self::Range(_) => !first.is_gt() && !a[1].try_cmp(&b[1])?.is_gt(),
            Self::Pole { .. } => first.is_lt() || (first.is_eq() && !a[1].try_cmp(&b[1])?.is_gt()),
        })
    }
}

impl ExactLocationIndex<AreaLocationLabels> {
    /// Prepare image interfaces without noding a wrapped or emitted Shape.
    #[expect(
        clippy::indexing_slicing,
        reason = "edge IDs, endpoints and face labels belong to this same frozen location index"
    )]
    pub(in crate::geometry) fn periodic_image_query(
        &self,
        frame: GeographicFrame,
    ) -> Result<PeriodicPlanarImageQuery<'_>> {
        let mut boundaries = Vec::new();
        let mut directions = vec![
            [ExactDyadic::one(), ExactDyadic::zero()],
            [ExactDyadic::zero(), ExactDyadic::one()],
            [ExactDyadic::one().neg(), ExactDyadic::zero()],
            [ExactDyadic::zero(), ExactDyadic::one().neg()],
        ];
        for (span, edge) in self.geometry.edges.iter().enumerate() {
            let left = self.labels.face(edge.faces[0]);
            if left == self.labels.face(edge.faces[1]) {
                continue;
            }
            let a = &self.geometry.points[edge.start as usize];
            let b = &self.geometry.points[edge.end as usize];
            let (dx, dy) = oriented_vector(&self.geometry.points, edge.start, edge.end)?;
            let outside = if left {
                [dy.clone(), dx.clone().neg()]
            } else {
                [dy.clone().neg(), dx.clone()]
            };
            directions.push([dx.clone(), dy.clone()]);
            directions.push([dx.neg(), dy.neg()]);
            boundaries.push(PeriodicImageBoundary {
                span: span as u32,
                points: [coordinates(a)?, coordinates(b)?],
                outside,
            });
        }
        try_sort_by(&mut directions, compare_directions)?;
        let mut unique = Vec::with_capacity(directions.len());
        for value in directions {
            if let Some(previous) = unique.last()
                && compare_directions(previous, &value)?.is_eq()
            {
                continue;
            }
            unique.push(value);
        }
        Ok(PeriodicPlanarImageQuery {
            index: self,
            frame,
            period: Scalar::from_f64(frame.longitude().period()),
            boundaries,
            directions: unique,
        })
    }
}

impl PeriodicPlanarImageQuery<'_> {
    pub(in crate::geometry) fn boundaries(&self) -> &[PeriodicImageBoundary] {
        &self.boundaries
    }

    /// Existing closed physical-image membership remains the authority.
    pub(in crate::geometry) fn covers(&self, point: Point) -> Result<bool> {
        self.index.covers_geographic_point(self.frame, point)
    }

    /// Union exact directional germs across aliases before classifying them.
    ///
    /// The point is not a pole. At a pole, interior is a full one-sided
    /// longitude neighbourhood rather than a germ at one chosen meridian.
    pub(in crate::geometry) fn covers_germ(
        &self,
        point: &Position,
        direction: &[ExactDyadic; 2],
    ) -> Result<bool> {
        self.visit_preimages(point, |alias| {
            self.index
                .locate_exact_offset(&homogeneous(alias)?, direction)
        })
    }

    /// Area location in the physical image, including jointly covered sectors.
    pub(in crate::geometry) fn area_location(&self, point: Point) -> Result<Loc> {
        if !self.covers(point)? {
            return Ok(Loc::Exterior);
        }
        let point = [
            Scalar::from_f64(point.x),
            Scalar::from_f64(crate::geographic::Latitude::from_admitted(self.frame, point.y).get()),
        ];
        self.location_at(&point)
    }

    fn location_at(&self, point: &Position) -> Result<Loc> {
        for (pole, inward) in [(self.frame.pole().abs(), -1), (-self.frame.pole().abs(), 1)] {
            if point[1].try_cmp(&Scalar::from_f64(pole))?.is_eq() {
                return self.pole_location(&point[1], inward);
            }
        }
        if !self.visit_preimages(point, |alias| self.index.locate_exact(&homogeneous(alias)?))? {
            return Ok(Loc::Exterior);
        }
        if self.visit_preimages(point, |alias| self.literal_interior(alias))? {
            return Ok(Loc::Interior);
        }
        // The four axes bound every sector to less than a half-turn. Positive
        // sums therefore lie strictly inside each nonempty adjacent sector,
        // regardless of the tangent vectors' different magnitudes.
        let Some(first) = self.directions.first() else {
            return Ok(Loc::Exterior);
        };
        for (a, b) in self
            .directions
            .iter()
            .zip(self.directions.iter().skip(1).chain(std::iter::once(first)))
        {
            let direction = [
                ExactDyadic::try_add_refs(&a[0], &b[0])?,
                ExactDyadic::try_add_refs(&a[1], &b[1])?,
            ];
            if !self.covers_germ(point, &direction)? {
                return Ok(Loc::Boundary);
            }
        }
        Ok(Loc::Interior)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "located cell IDs and node fans belong to this index's frozen geometry"
    )]
    fn literal_interior(&self, point: &Position) -> Result<bool> {
        Ok(
            match self.index.geometry.locate_cell(&homogeneous(point)?)? {
                LocatedCell::Face(face) => self.index.labels.face(face),
                LocatedCell::Span(span) => self.index.geometry.edges[span as usize]
                    .faces
                    .into_iter()
                    .all(|face| self.index.labels.face(face)),
                LocatedCell::Node(node) => {
                    let fan = &self.index.geometry.node_fans[node as usize];
                    if fan.is_empty() {
                        self.index
                            .labels
                            .face(self.index.geometry.node_hosts[node as usize])
                    } else {
                        fan.iter()
                            .all(|dart| self.index.labels.face(dart.left_face))
                    }
                },
            },
        )
    }

    fn visit_preimages(
        &self,
        point: &Position,
        mut predicate: impl FnMut(&Position) -> Result<bool>,
    ) -> Result<bool> {
        for boundary in &self.boundaries {
            let [a, b] = &boundary.points;
            let side_a = a[1].try_cmp(&point[1])?;
            let side_b = b[1].try_cmp(&point[1])?;
            if (side_a.is_lt() && side_b.is_lt()) || (side_a.is_gt() && side_b.is_gt()) {
                continue;
            }
            if a[1].try_cmp(&b[1])?.is_eq() {
                for x in [&a[0], &b[0]] {
                    if self.visit_alias_neighbours(x, point, &mut predicate)? {
                        return Ok(true);
                    }
                }
            } else {
                let x = Longitude::through(&boundary.points)?.at(&point[1])?;
                if self.visit_alias_neighbours(&x, point, &mut predicate)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn visit_alias_neighbours(
        &self,
        boundary: &Scalar,
        point: &Position,
        predicate: &mut impl FnMut(&Position) -> Result<bool>,
    ) -> Result<bool> {
        let difference = boundary.try_subtract(&point[0])?;
        let residual = self.residual(&difference)?;
        let nearest = boundary.try_subtract(&residual)?;
        if predicate(&[nearest.clone(), point[1].clone()])? {
            return Ok(true);
        }
        let other = if residual.sign() == ExactSign::Negative {
            nearest.try_subtract(&self.period)?
        } else {
            nearest.try_add(&self.period)?
        };
        predicate(&[other, point[1].clone()])
    }

    fn residual(&self, difference: &Scalar) -> Result<Scalar> {
        split_rational_native_site_with_work(
            difference,
            self.frame.longitude().period(),
            self.frame.longitude().half_period(),
            &mut Unmetered,
        )
        .map(|(residual, _)| residual.into_owned())
    }

    /// A positive connected-rectangle coverage certificate. A failed certificate
    /// asks the grid to refine; it is never an exclusion.
    pub(in crate::geometry) fn covers_bounds(&self, bounds: Bounds) -> Result<bool> {
        if bounds.minx() >= bounds.maxx() || bounds.miny() >= bounds.maxy() {
            return Ok(false);
        }
        let y = [
            Scalar::from_f64(bounds.miny()),
            Scalar::from_f64(bounds.maxy()),
        ];
        let x = [
            Scalar::from_f64(bounds.minx()),
            Scalar::from_f64(bounds.maxx()),
        ];
        let mut cursor = y[0].clone();
        let mut pending: Option<([Scalar; 2], Vec<Strip>)> = None;
        let complete = self.visit_bands(&y, |range, strips| {
            if let Some((previous, previous_strips)) = &mut pending {
                if previous[1].try_cmp(&range[0])?.is_eq() && same_strips(previous_strips, strips)?
                {
                    previous[1] = range[1].clone();
                    return Ok(true);
                }
                if cursor.try_cmp(&previous[0])?.is_lt()
                    || !self.cover_chain(previous_strips, &CoverDomain::Range(previous), &x)?
                {
                    return Ok(false);
                }
                cursor = previous[1].clone();
            }
            pending = Some((range.clone(), strips.to_vec()));
            Ok(true)
        })?;
        if !complete {
            return Ok(false);
        }
        if let Some((range, strips)) = pending {
            if cursor.try_cmp(&range[0])?.is_lt()
                || !self.cover_chain(&strips, &CoverDomain::Range(&range), &x)?
            {
                return Ok(false);
            }
            cursor = range[1].clone();
        }
        Ok(!cursor.try_cmp(&y[1])?.is_lt())
    }

    /// Latitude and implicit-phase candidate test. It deliberately retains
    /// candidates when a chain changes phase inside a slab.
    pub(in crate::geometry) fn may_intersect_bounds(&self, bounds: Bounds) -> Result<bool> {
        let y = [
            Scalar::from_f64(bounds.miny()),
            Scalar::from_f64(bounds.maxy()),
        ];
        let x = [
            Scalar::from_f64(bounds.minx()),
            Scalar::from_f64(bounds.maxx()),
        ];
        let mut found = false;
        self.visit_bands(&y, |range, strips| {
            for strip in strips {
                let left = [strip.left.at(&range[0])?, strip.left.at(&range[1])?];
                let right = [strip.right.at(&range[0])?, strip.right.at(&range[1])?];
                let low = minimum(&left)?.try_subtract(&x[1])?;
                let high = maximum(&right)?.try_subtract(&x[0])?;
                if self.phase_exists(&low, &high)? {
                    found = true;
                    return Ok(false);
                }
            }
            Ok(true)
        })?;
        if !found {
            // A closed contact can occur only at a slab endpoint. Positive
            // height band traversal intentionally skips those zero-height
            // intersections, so retain their actual selected edge images.
            for boundary in &self.boundaries {
                if let Some(points) = boundary.latitude_clip(&y)? {
                    let values = [points[0][0].clone(), points[1][0].clone()];
                    if self.phase_exists(
                        &minimum(&values)?.try_subtract(&x[1])?,
                        &maximum(&values)?.try_subtract(&x[0])?,
                    )? {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(found)
    }

    /// Classify the whole source-parameter interval, not a midpoint germ.
    ///
    /// Absorption needs an outside-side cover throughout every native slab.
    /// A phase that can change within the interval remains mixed unless a
    /// fixed-phase or full-period certificate settles it.
    pub(in crate::geometry) fn activity(
        &self,
        boundary: &PeriodicImageBoundary,
        parameter: &[Scalar; 2],
    ) -> Result<PeriodicBoundaryActivity> {
        let points = [boundary.at(&parameter[0])?, boundary.at(&parameter[1])?];
        if points[0][1].try_cmp(&points[1][1])?.is_eq() {
            for (pole, inward) in [(self.frame.pole().abs(), -1), (-self.frame.pole().abs(), 1)] {
                if points[0][1].try_cmp(&Scalar::from_f64(pole))?.is_eq() {
                    return Ok(
                        if self.pole_location(&points[0][1], inward)? == Loc::Interior {
                            PeriodicBoundaryActivity::AllAbsorbed
                        } else {
                            PeriodicBoundaryActivity::AllActive
                        },
                    );
                }
            }
        }
        let locations = [self.location_at(&points[0])?, self.location_at(&points[1])?];
        if parameter[0].try_cmp(&parameter[1])?.is_eq() {
            return Ok(if locations[0] == Loc::Interior {
                PeriodicBoundaryActivity::AllAbsorbed
            } else {
                PeriodicBoundaryActivity::AllActive
            });
        }
        let y = [
            smaller(&points[0][1], &points[1][1])?,
            larger(&points[0][1], &points[1][1])?,
        ];
        let outside = boundary.outside.clone().map(Scalar::from_dyadic);
        let mut all_absorbed = locations.iter().all(|&value| value == Loc::Interior);
        let mut all_active = locations.iter().all(|&value| value == Loc::Boundary);
        if y[0].try_cmp(&y[1])?.is_eq() {
            // Horizontal interfaces use the actual outside-side slab. Its
            // one-sided longitude slopes retain the normal germ at the event.
            let mut outside_band = None;
            let mut previous = None;
            for event in &self.index.geometry.events {
                let event_y = event_latitude(&self.index.geometry, event.point)?;
                match event_y.try_cmp(&y[0])? {
                    Ordering::Less => previous = Some(event_y),
                    Ordering::Equal => {
                        if outside[1].sign() == ExactSign::Negative {
                            outside_band = previous.map(|low| [low, y[0].clone()]);
                            break;
                        }
                    },
                    Ordering::Greater => {
                        if outside[1].sign() == ExactSign::Positive {
                            outside_band = Some([y[0].clone(), event_y]);
                        }
                        break;
                    },
                }
            }
            if let Some(range) = outside_band {
                self.visit_bands(&range, |_, strips| {
                    let (absorbed, active) = self.strip_activity(strips, &points, &outside)?;
                    all_absorbed &= absorbed;
                    all_active &= active;
                    Ok(true)
                })?;
            } else {
                all_absorbed = false;
            }
        } else {
            let longitude = Longitude::through(&boundary.points)?;
            self.visit_bands(&y, |range, strips| {
                let points = [[longitude.at(&range[0])?, range[0].clone()], [
                    longitude.at(&range[1])?,
                    range[1].clone(),
                ]];
                for point in &points {
                    let location = self.location_at(point)?;
                    all_absorbed &= location == Loc::Interior;
                    all_active &= location == Loc::Boundary;
                }
                let (absorbed, active) = self.strip_activity(strips, &points, &outside)?;
                all_absorbed &= absorbed;
                all_active &= active;
                Ok(true)
            })?;
        }
        Ok(if all_absorbed {
            PeriodicBoundaryActivity::AllAbsorbed
        } else if all_active {
            PeriodicBoundaryActivity::AllActive
        } else {
            PeriodicBoundaryActivity::Mixed
        })
    }

    /// Return independent sufficient certificates for whole-range absorption
    /// and whole-range activity. Neither certificate samples an inverse phase.
    fn strip_activity(
        &self,
        strips: &[Strip],
        points: &[Position; 2],
        outside: &Position,
    ) -> Result<(bool, bool)> {
        let mut active = true;
        for strip in strips {
            let left = [
                strip.left.at(&points[0][1])?.try_subtract(&points[0][0])?,
                strip.left.at(&points[1][1])?.try_subtract(&points[1][0])?,
            ];
            let right = [
                strip.right.at(&points[0][1])?.try_subtract(&points[0][0])?,
                strip.right.at(&points[1][1])?.try_subtract(&points[1][0])?,
            ];
            let left_germ = outside[0].try_subtract(&strip.left.slope.try_product(&outside[1])?)?;
            let right_germ = strip
                .right
                .slope
                .try_product(&outside[1])?
                .try_subtract(&outside[0])?;
            let widths = [
                right[0].try_subtract(&left[0])?,
                right[1].try_subtract(&left[1])?,
            ];
            let width_germ = right_germ.try_add(&left_germ)?;
            let width_excess = [
                widths[0].try_subtract(&self.period)?,
                widths[1].try_subtract(&self.period)?,
            ];
            if nonnegative_pair(&width_excess, &width_germ) {
                return Ok((true, false));
            }
            for anchor in &left {
                let phase = anchor.try_subtract(&self.residual(anchor)?)?;
                for phase in [
                    phase.try_subtract(&self.period)?,
                    phase.clone(),
                    phase.try_add(&self.period)?,
                ] {
                    let lower = [phase.try_subtract(&left[0])?, phase.try_subtract(&left[1])?];
                    let upper = [
                        right[0].try_subtract(&phase)?,
                        right[1].try_subtract(&phase)?,
                    ];
                    if positive_pair(&lower, &left_germ) && positive_pair(&upper, &right_germ) {
                        return Ok((true, false));
                    }
                }
            }
            let low = minimum(&left)?;
            let high = maximum(&right)?;
            let nearest = low.try_subtract(&self.residual(&low)?)?;
            let first = if nearest.try_cmp(&low)?.is_lt() {
                nearest.try_add(&self.period)?
            } else {
                nearest
            };
            if first.try_cmp(&high)?.is_gt() {
                continue;
            }
            if !first.try_add(&self.period)?.try_cmp(&high)?.is_gt() {
                active = false;
                continue;
            }
            let lower = [first.try_subtract(&left[0])?, first.try_subtract(&left[1])?];
            let upper = [
                right[0].try_subtract(&first)?,
                right[1].try_subtract(&first)?,
            ];
            if feasible_pair(
                &lower,
                left_germ.sign() == ExactSign::Negative,
                &upper,
                right_germ.sign() == ExactSign::Negative,
            )? {
                active = false;
            }
        }
        Ok((false, active))
    }

    fn phase_exists(&self, low: &Scalar, high: &Scalar) -> Result<bool> {
        let nearest = low.try_subtract(&self.residual(low)?)?;
        let first = if nearest.try_cmp(low)?.is_lt() {
            nearest.try_add(&self.period)?
        } else {
            nearest
        };
        Ok(!first.try_cmp(high)?.is_gt())
    }

    /// Derive composed intervals from the canonical persistent slab order.
    /// Work follows native events and active edges, never longitude turn count.
    #[expect(
        clippy::indexing_slicing,
        reason = "persistent nodes, edge endpoints and event points share this labelled geometry"
    )]
    fn visit_bands(
        &self,
        window: &[Scalar; 2],
        mut visitor: impl FnMut(&[Scalar; 2], &[Strip]) -> Result<bool>,
    ) -> Result<bool> {
        let geometry = &self.index.geometry;
        let mut stack = Vec::new();
        let mut strips = Vec::new();
        // Events are sorted by exact latitude. Start with the slab immediately
        // preceding the lower edge instead of visiting every unrelated slab
        // for each cell-window query.
        let low = try_partition_point(&geometry.events, |event| {
            let latitude = event_latitude(geometry, event.point)?;
            Ok(latitude.try_cmp(&window[0])?.is_lt())
        })?;
        for [event, next] in geometry.events[low.saturating_sub(1)..].array_windows::<2>() {
            let lo = event_latitude(geometry, event.point)?;
            let hi = event_latitude(geometry, next.point)?;
            if lo.try_cmp(&window[1])?.is_gt() {
                break;
            }
            if hi.try_cmp(&window[0])?.is_lt() {
                continue;
            }
            let range = [larger(&lo, &window[0])?, smaller(&hi, &window[1])?];
            if range[0].try_cmp(&range[1])?.is_eq() {
                continue;
            }
            stack.clear();
            strips.clear();
            let mut current = event.root;
            let mut left = None;
            while current.is_some() || !stack.is_empty() {
                while let Some(id) = current {
                    stack.push(id);
                    current = geometry.slabs.node(id).left;
                }
                let id = stack.pop().expect("pending persistent node");
                let node = geometry.slabs.node(id);
                current = node.right;
                let edge = geometry.edges[node.item as usize];
                if self.index.labels.face(edge.faces[0]) == self.index.labels.face(edge.faces[1]) {
                    continue;
                }
                let points = [
                    coordinates(&geometry.points[edge.start as usize])?,
                    coordinates(&geometry.points[edge.end as usize])?,
                ];
                let rising = points[0][1].try_cmp(&points[1][1])?.is_lt();
                let east = self.index.labels.face(edge.faces[usize::from(rising)]);
                if east {
                    left = Some(Longitude::through(&points)?);
                } else {
                    strips.push(Strip {
                        left: left
                            .take()
                            .expect("bounded selected interval starts before it ends"),
                        right: Longitude::through(&points)?,
                    });
                }
            }
            if !visitor(&range, &strips)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Cover chains of a finite set of implicit phases. Overlap and endpoint
    /// coverage hold at both y endpoints, hence throughout the affine slab.
    fn cover_chain(
        &self,
        strips: &[Strip],
        domain: &CoverDomain<'_>,
        x: &[Scalar; 2],
    ) -> Result<bool> {
        let mut intervals = Vec::new();
        let negative_period = Scalar::zero().try_subtract(&self.period)?;
        let target = x.each_ref().map(|endpoint| domain.constant(endpoint));
        let [target_left, target_right] = &target;
        for strip in strips {
            let left = domain.values(&strip.left)?;
            let right = domain.values(&strip.right)?;
            if domain.no_greater(&domain.translate(&left, &negative_period)?, &right)? {
                return Ok(true);
            }
            let anchors = match domain {
                CoverDomain::Range(_) => left.as_slice(),
                CoverDomain::Pole { .. } => std::slice::from_ref(&left[0]),
            };
            for anchor in anchors {
                let difference = anchor.try_subtract(&x[0])?;
                let phase = difference.try_subtract(&self.residual(&difference)?)?;
                for phase in [
                    phase.try_subtract(&self.period)?,
                    phase.clone(),
                    phase.try_add(&self.period)?,
                ] {
                    let shifted_left = domain.translate(&left, &phase)?;
                    let shifted_right = domain.translate(&right, &phase)?;
                    if domain.no_greater(&shifted_left, target_left)?
                        && domain.no_greater(target_right, &shifted_right)?
                    {
                        return Ok(true);
                    }
                    intervals.push((shifted_left, shifted_right));
                }
            }
        }
        let mut reached = vec![false; intervals.len()];
        let mut pending = Vec::new();
        for ((left, right), visited) in intervals.iter().zip(&mut reached) {
            if domain.no_greater(left, target_left)? {
                *visited = true;
                pending.push(right);
            }
        }
        while let Some(right) = pending.pop() {
            if domain.no_greater(target_right, right)? {
                return Ok(true);
            }
            for ((left, next), visited) in intervals.iter().zip(&mut reached) {
                if !*visited && domain.no_greater(left, right)? {
                    *visited = true;
                    pending.push(next);
                }
            }
        }
        Ok(false)
    }

    fn pole_location(&self, pole: &Scalar, inward: i8) -> Result<Loc> {
        // The closest native event chooses the one-sided slab. Only its exact
        // value and inward derivative decide the limit at the pole.
        let mut selected = None;
        for event in &self.index.geometry.events {
            let y = event_latitude(&self.index.geometry, event.point)?;
            let side = y.try_cmp(pole)?;
            if (inward < 0 && side.is_lt()) || (inward > 0 && side.is_gt()) {
                selected = Some(y);
                if inward > 0 {
                    break;
                }
            }
        }
        let Some(other) = selected else {
            return Ok(Loc::Boundary);
        };
        let latitude = if inward < 0 {
            [other, pole.clone()]
        } else {
            [pole.clone(), other]
        };
        let half = self.frame.longitude().half_period();
        let mut interior = false;
        self.visit_bands(&latitude, |_, strips| {
            interior = self.cover_chain(strips, &CoverDomain::Pole { y: pole, inward }, &[
                Scalar::from_f64(-half),
                Scalar::from_f64(half),
            ])?;
            Ok(false)
        })?;
        Ok(if interior {
            Loc::Interior
        } else {
            Loc::Boundary
        })
    }
}

impl PeriodicImageBoundary {
    /// Exact point on this original native selected span, with parameter 0..1.
    pub(in crate::geometry) fn at(&self, parameter: &Scalar) -> Result<Position> {
        interpolate(&self.points, parameter)
    }

    fn latitude_clip(&self, window: &[Scalar; 2]) -> Result<Option<[Position; 2]>> {
        let [a, b] = &self.points;
        if a[1].try_cmp(&b[1])?.is_eq() {
            return Ok(
                if a[1].try_cmp(&window[0])?.is_lt() || a[1].try_cmp(&window[1])?.is_gt() {
                    None
                } else {
                    Some(self.points.clone())
                },
            );
        }
        let delta = b[1].try_subtract(&a[1])?;
        let t = [
            window[0].try_subtract(&a[1])?.try_quotient(&delta)?,
            window[1].try_subtract(&a[1])?.try_quotient(&delta)?,
        ];
        let lo = larger(&minimum(&t)?, &Scalar::zero())?;
        let hi = smaller(&maximum(&t)?, &Scalar::one())?;
        Ok(if lo.try_cmp(&hi)?.is_gt() {
            None
        } else {
            Some([self.at(&lo)?, self.at(&hi)?])
        })
    }
}

fn interpolate([a, b]: &[Position; 2], t: &Scalar) -> Result<Position> {
    Ok([
        a[0].try_add(&b[0].try_subtract(&a[0])?.try_product(t)?)?,
        a[1].try_add(&b[1].try_subtract(&a[1])?.try_product(t)?)?,
    ])
}

/// Strict positivity at both endpoints, including the outside-side derivative
/// when the base point lies exactly on a native interface.
fn positive_pair(values: &[Scalar], germ: &Scalar) -> bool {
    for value in values {
        let sign = value.sign();
        if sign == ExactSign::Negative
            || (sign == ExactSign::Zero && germ.sign() != ExactSign::Positive)
        {
            return false;
        }
    }
    true
}

fn nonnegative_pair(values: &[Scalar; 2], germ: &Scalar) -> bool {
    for value in values {
        let sign = value.sign();
        if sign == ExactSign::Negative
            || (sign == ExactSign::Zero && germ.sign() == ExactSign::Negative)
        {
            return false;
        }
    }
    true
}

/// Feasibility of two affine inequalities over 0..1, with endpoint openness
/// inherited from the directional germ at an equality.
fn feasible_pair(
    first: &[Scalar; 2],
    first_strict: bool,
    second: &[Scalar; 2],
    second_strict: bool,
) -> Result<bool> {
    let mut low = Scalar::zero();
    let mut high = Scalar::one();
    let mut low_open = false;
    let mut high_open = false;
    for (values, strict) in [(first, first_strict), (second, second_strict)] {
        let delta = values[1].try_subtract(&values[0])?;
        if delta.is_zero() {
            if values[0].sign() == ExactSign::Negative || (strict && values[0].is_zero()) {
                return Ok(false);
            }
            continue;
        }
        let root = Scalar::zero()
            .try_subtract(&values[0])?
            .try_quotient(&delta)?;
        if delta.sign() == ExactSign::Positive {
            match root.try_cmp(&low)? {
                Ordering::Greater => {
                    low = root;
                    low_open = strict;
                },
                Ordering::Equal => low_open |= strict,
                Ordering::Less => {},
            }
        } else {
            match root.try_cmp(&high)? {
                Ordering::Less => {
                    high = root;
                    high_open = strict;
                },
                Ordering::Equal => high_open |= strict,
                Ordering::Greater => {},
            }
        }
    }
    Ok(match low.try_cmp(&high)? {
        Ordering::Less => true,
        Ordering::Equal => !low_open && !high_open,
        Ordering::Greater => false,
    })
}

/// Read the exact latitude only; event ordering does not use longitude.
#[expect(
    clippy::indexing_slicing,
    reason = "the immutable location geometry issues event points from its own coordinates"
)]
fn event_latitude(geometry: &ExactLocationGeometry, point: u32) -> Result<Scalar> {
    let [_, y, w] = &geometry.points[point as usize];
    Scalar::new(y.clone(), w.clone())
}

fn coordinates([x, y, w]: &[ExactDyadic; 3]) -> Result<Position> {
    Ok([
        Scalar::new(x.clone(), w.clone())?,
        Scalar::new(y.clone(), w.clone())?,
    ])
}

fn homogeneous([x, y]: &Position) -> Result<[ExactDyadic; 3]> {
    let (xn, xd) = x.components();
    let (yn, yd) = y.components();
    Ok([
        xn.try_product(yd)?,
        yn.try_product(xd)?,
        xd.try_product(yd)?,
    ])
}

fn compare_directions(a: &[ExactDyadic; 2], b: &[ExactDyadic; 2]) -> Result<Ordering> {
    let halves = direction_half(&a[0], &a[1]).cmp(&direction_half(&b[0], &b[1]));
    if !halves.is_eq() {
        return Ok(halves);
    }
    Ok(
        match a[0]
            .try_product(&b[1])?
            .try_subtract(a[1].try_product(&b[0])?)?
            .sign()
        {
            ExactSign::Positive => Ordering::Less,
            ExactSign::Negative => Ordering::Greater,
            ExactSign::Zero => Ordering::Equal,
        },
    )
}

fn smaller(a: &Scalar, b: &Scalar) -> Result<Scalar> {
    Ok(if a.try_cmp(b)?.is_gt() {
        b.clone()
    } else {
        a.clone()
    })
}

fn larger(a: &Scalar, b: &Scalar) -> Result<Scalar> {
    Ok(if a.try_cmp(b)?.is_lt() {
        b.clone()
    } else {
        a.clone()
    })
}

fn minimum([a, b]: &[Scalar; 2]) -> Result<Scalar> {
    smaller(a, b)
}
fn maximum([a, b]: &[Scalar; 2]) -> Result<Scalar> {
    larger(a, b)
}
