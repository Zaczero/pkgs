//! Minimal spherical hull from one selected source complex.
//!
//! A fixed-dimensional randomized incremental feasibility search finds an
//! open-hemisphere normal. A projective hull retains original selected node
//! identities; source ordinates are resolved only for surviving vertices.

use std::cmp::Ordering;

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::graph::ArealLayout;
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::SourceArcContext;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::tessellation::spherical_sites::SphericalSiteScaffold;
use crate::geometry::topology::{SelectedSphericalComplex, SelectedSphericalSupport};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, CoordSeq, CoordinateAxes, ExactRational, GeometryErrorKind, LineSeq, Point,
    Polygon, Ring, Shape,
};

struct Site {
    node: u32,
    ray: [f64; 3],
}

/// A selected native node in the exact projective chart of an open hemisphere.
pub(crate) struct SphericalHullSite {
    /// Canonical node ID in the borrowed selected support.
    pub(crate) node: u32,
    /// Exact projective coordinates, in the axis order implied by the chart.
    pub(crate) x: ExactRational,
    pub(crate) y: ExactRational,
}

/// Hull seed derived from one selected support without publishing geometry.
///
/// Node IDs and exact projective sites are meaningful only with the source
/// support supplied to [`spherical_hull_seed`]. `SourceFull` means the source
/// itself occupies the whole surface; `Global` means only its site hull is Full.
#[expect(
    clippy::large_enum_variant,
    reason = "one seed transfers its exact normal directly into the hull builder; it is never stored in a collection or copied per site"
)]
pub(crate) enum SphericalHullSeed {
    /// The selected support has no sites.
    Empty,
    /// Boundary-free Full source support.
    SourceFull,
    /// Global site hull and the construction needed to close its scaffold.
    Global {
        /// Canonical selected source nodes needed by the global scaffold.
        sites: Vec<u32>,
        /// Whether source sites already form a solid sphere mesh.
        scaffold: SphericalSiteScaffold,
    },
    /// Non-areal support spans a complete great circle.
    GreatCircle { sites: Vec<u32> },
    /// A feasible open hemisphere and its ordered projective convex hull.
    Hemisphere(SphericalHemisphereHull),
}

/// Exact chart and counterclockwise planar hull of a selected spherical support.
pub(crate) struct SphericalHemisphereHull {
    /// Feasible normal: its exact dot product with every selected site is positive.
    pub(crate) normal: [ExactRational; 3],
    /// Omitted ray axis; the other axes follow in cyclic order.
    pub(crate) axis: usize,
    /// Selected source nodes ordered by exact projective coordinates.
    pub(crate) sites: Vec<SphericalHullSite>,
    /// Indices into `sites` in counterclockwise projective order.
    pub(crate) hull: Vec<usize>,
}

/// Construct the model-defined hull of the complete selected spherical support.
pub(crate) fn spherical_hull<M: ChartMetric>(
    shape: &Shape,
    frame: GeographicFrame,
    context: &SourceArcContext<'_, '_, M>,
    output_axes: CoordinateAxes,
) -> Result<Shape> {
    hull_and_convexity(shape, frame, context, output_axes, false).map(|(hull, _)| hull)
}

/// Compare a spherical polygon's selected support with its hull in one graph.
pub(crate) fn spherical_polygon_is_convex(shape: &Shape, frame: GeographicFrame) -> Result<bool> {
    let context: SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
        SourceArcContext::new(crate::geometry::TopologyDomain::Spherical(frame), None);
    hull_and_convexity(shape, frame, &context, CoordinateAxes::XY, true).map(|(_, convex)| convex)
}

fn hull_and_convexity<M: ChartMetric>(
    shape: &Shape,
    frame: GeographicFrame,
    context: &SourceArcContext<'_, '_, M>,
    output_axes: CoordinateAxes,
    check_convexity: bool,
) -> Result<(Shape, bool)> {
    let complex = SelectedSphericalComplex::build(shape, frame)?;
    let support = complex.support_view();
    let seed = spherical_hull_seed(&support)?;
    let hemisphere = match seed {
        SphericalHullSeed::Empty => return Ok((Shape::empty_polygon(), true)),
        SphericalHullSeed::SourceFull => return Ok((Shape::Polygon(Polygon::full()), true)),
        SphericalHullSeed::Global { .. } | SphericalHullSeed::GreatCircle { .. } => {
            return Ok((Shape::Polygon(Polygon::full()), false));
        },
        SphericalHullSeed::Hemisphere(hemisphere) => hemisphere,
    };
    let SphericalHemisphereHull {
        normal,
        axis,
        sites,
        hull,
    } = hemisphere;
    let convex = check_convexity && selected_support_is_hull(&support, &sites, &hull)?;
    let nodes: Vec<_> = hull
        .iter()
        .map(|&index| {
            sites
                .get(index)
                .expect("hull ordinal belongs to projected sites")
                .node
        })
        .collect();
    let points = support.resolve_sites(&nodes, output_axes, None, context)?;
    Ok((hemisphere_hull_shape(&points, &normal, axis)?, convex))
}

/// Publish one open-hemisphere hull in the source frame and its model-defined side.
pub(crate) fn hemisphere_hull_shape(
    points: &[Point],
    normal: &[ExactRational; 3],
    axis: usize,
) -> Result<Shape> {
    match points.len() {
        0 => Ok(Shape::empty_polygon()),
        1 => Ok(Shape::Point(
            points.first().copied().expect("one selected hull node"),
        )),
        2 => {
            let [first, second] = points else {
                unreachable!("two selected hull nodes yield two points");
            };
            Ok(Shape::LineString(LineSeq::segment(*first, *second)?))
        },
        _ => {
            let mut closed = Vec::with_capacity(points.len().wrapping_add(1));
            closed.extend_from_slice(points);
            closed.push(*points.first().expect("nonempty hull"));
            let ring = Ring::try_from_closed(CoordSeq::try_from_points(&closed)?)?;
            let side = if normal
                .get(axis)
                .expect("projective axis is within 3")
                .sign()
                == ExactSign::Positive
            {
                SurfaceSide::Left
            } else {
                SurfaceSide::Right
            };
            Ok(Shape::Polygon(Polygon::surface(
                SurfaceRing::new(ring, side),
                Vec::new(),
            )))
        },
    }
}

/// Derive a model-defined hull from an already-selected canonical support.
///
/// This reuses the support's graph, native query and original node namespace;
/// it does not construct or serialize a replacement geometry.
pub(crate) fn spherical_hull_seed(
    support: &SelectedSphericalSupport<'_>,
) -> Result<SphericalHullSeed> {
    let layout = support.layout();
    if matches!(&layout.areal, ArealLayout::Full) {
        return Ok(SphericalHullSeed::SourceFull);
    }
    let mut seen = vec![false; support.node_count()];
    let mut sites = Vec::new();
    let mut add = |node: u32| {
        let occupied = seen
            .get_mut(node as usize)
            .expect("selected node belongs to its complex");
        if !*occupied {
            *occupied = true;
            sites.push(Site {
                node,
                ray: support.node(node).1,
            });
        }
    };
    for span in support.spans() {
        let [first, last] = span.nodes();
        add(first);
        add(last);
    }
    for &node in &layout.points {
        add(node);
    }
    if sites.is_empty() {
        return Ok(SphericalHullSeed::Empty);
    }

    let mut order: Vec<_> = (0..sites.len()).collect();
    let mut state =
        crate::collections::collection_hash_state()?.hash_one((sites.len(), "spherical_hull"));
    for (index, upper) in (1..order.len()).rev().zip((2..=order.len()).rev()) {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let peer = ((state >> 33) as usize)
            .checked_rem(upper)
            .expect("shuffle prefix is nonempty");
        order.swap(index, peer);
    }
    let Some(normal) = minimum_norm_feasible(&sites, &order, order.len(), &mut Vec::new())? else {
        let site_ids = sites.iter().map(|site| site.node).collect();
        return match site_ray_rank(&sites)? {
            SiteRayRank::Full => Ok(SphericalHullSeed::Global {
                sites: site_ids,
                scaffold: SphericalSiteScaffold::ClosedHull,
            }),
            SiteRayRank::SingleAxis | SiteRayRank::GreatCircle
                if matches!(&layout.areal, ArealLayout::Empty) =>
            {
                Ok(SphericalHullSeed::GreatCircle { sites: site_ids })
            },
            SiteRayRank::GreatCircle => Ok(SphericalHullSeed::Global {
                sites: site_ids,
                scaffold: SphericalSiteScaffold::GreatCircleBoundary,
            }),
            SiteRayRank::SingleAxis => Err(GeometryErrorKind::triangulation(
                "selected spherical areal support has no two-dimensional boundary frame",
            )),
        };
    };

    // Any site's antipode lies in the connected opposite hemisphere: its
    // exact dot product with the admitted normal is at most -1. Negating an
    // admitted ray retains its representability even for arbitrarily narrow
    // hemispheres, where rounding a computed normal could cross the horizon.
    if !matches!(&layout.areal, ArealLayout::Empty) {
        let antipode = sites
            .first()
            .expect("nonempty selected support has a site")
            .ray
            .map(|coordinate| -coordinate);
        let mut query = support.selected_query()?;
        // SAFETY: the finite normalized direction is admitted by the native
        // codec and the query borrows this same selected source complex.
        let covered = unsafe {
            query.covers_point(gometry_spherical_sys::Ray {
                coordinates: antipode,
            })
        }
        .map_err(GeometryErrorKind::native_message)?;
        if covered {
            let scaffold = match site_ray_rank(&sites)? {
                SiteRayRank::Full => SphericalSiteScaffold::AntipodalPatch,
                SiteRayRank::SingleAxis | SiteRayRank::GreatCircle => {
                    SphericalSiteScaffold::AntipodalGreatCirclePatch
                },
            };
            return Ok(SphericalHullSeed::Global {
                sites: sites.iter().map(|site| site.node).collect(),
                scaffold,
            });
        }
    }

    let axis = largest_axis(&normal)?;
    let i = axis.wrapping_add(1) % 3;
    let j = axis.wrapping_add(2) % 3;
    let mut projected = Vec::with_capacity(sites.len());
    for site in &sites {
        let denominator = dot_exact(&normal, &site.ray)?;
        projected.push(SphericalHullSite {
            node: site.node,
            x: ExactRational::from_f64(*site.ray.get(i).expect("projective axis is within 3"))
                .try_quotient(&denominator)?,
            y: ExactRational::from_f64(*site.ray.get(j).expect("projective axis is within 3"))
                .try_quotient(&denominator)?,
        });
    }
    try_sort_by(&mut projected, |left, right| {
        let x = left.x.try_cmp(&right.x)?;
        if x != Ordering::Equal {
            return Ok(x);
        }
        let y = left.y.try_cmp(&right.y)?;
        Ok(y.then_with(|| left.node.cmp(&right.node)))
    })?;
    let hull = projected_hull(&projected)?;
    Ok(SphericalHullSeed::Hemisphere(SphericalHemisphereHull {
        normal,
        axis,
        sites: projected,
        hull,
    }))
}

/// A selected subset of its convex hull is that hull iff their areas agree.
///
/// Projection into the admitted open hemisphere is a homeomorphism. The
/// selected world-face walks already orient occupied area consistently, so
/// their signed areas include holes and disconnected components without a
/// second topology construction. Remaining isolated points or linework lie
/// outside the selected areal closure and therefore preclude equality.
fn selected_support_is_hull(
    support: &SelectedSphericalSupport<'_>,
    projected: &[SphericalHullSite],
    hull: &[usize],
) -> Result<bool> {
    let layout = support.layout();
    if matches!(&layout.areal, ArealLayout::Empty) {
        return Ok(match hull.len() {
            1 => layout.lines.is_empty() && layout.points.len() == 1,
            2 => layout.lines.len() == 1 && layout.points.is_empty(),
            _ => false,
        });
    }
    if !layout.lines.is_empty() || !layout.points.is_empty() || hull.len() < 3 {
        return Ok(false);
    }
    let ArealLayout::Boundaries(walks) = &layout.areal else {
        unreachable!("Full was decided before projection");
    };
    let mut by_node = vec![None; support.node_count()];
    for (index, site) in projected.iter().enumerate() {
        *by_node
            .get_mut(site.node as usize)
            .expect("projected node belongs to its complex") = Some(index);
    }
    let project = |node: u32| {
        let index = by_node
            .get(node as usize)
            .and_then(|index| *index)
            .expect("selected boundary node was included in the hull input");
        projected
            .get(index)
            .expect("projected index belongs to its node table")
    };
    let twice_area = |first: &SphericalHullSite, second: &SphericalHullSite| {
        first
            .x
            .try_product(&second.y)?
            .try_subtract(&first.y.try_product(&second.x)?)
    };
    let mut selected_area = ExactRational::zero();
    for (_, walk) in walks {
        for &dart in walk.darts() {
            let [first, second] = support.dart_nodes(dart);
            selected_area = selected_area.try_add(&twice_area(project(first), project(second))?)?;
        }
    }
    let mut hull_area = ExactRational::zero();
    for (&first, &second) in hull
        .iter()
        .zip(hull.iter().cycle().skip(1))
        .take(hull.len())
    {
        let first = projected.get(first).expect("hull site index is admitted");
        let second = projected.get(second).expect("hull site index is admitted");
        hull_area = hull_area.try_add(&twice_area(first, second)?)?;
    }
    if selected_area.sign() == ExactSign::Negative {
        selected_area = ExactRational::zero().try_subtract(&selected_area)?;
    }
    if hull_area.sign() == ExactSign::Negative {
        hull_area = ExactRational::zero().try_subtract(&hull_area)?;
    }
    Ok(selected_area.try_cmp(&hull_area)?.is_eq())
}

/// Minimum-norm solution of the current random prefix and fixed boundaries.
enum SiteRayRank {
    SingleAxis,
    GreatCircle,
    Full,
}

fn site_ray_rank(sites: &[Site]) -> Result<SiteRayRank> {
    let Some(first) = sites.first() else {
        return Ok(SiteRayRank::SingleAxis);
    };
    let mut basis = None;
    for second in sites.iter().skip(1) {
        let cross = exact_ray_cross(&first.ray, &second.ray)?;
        if cross.iter().any(|component| !component.is_zero()) {
            basis = Some(cross);
            break;
        }
    }
    let Some(normal) = basis else {
        return Ok(SiteRayRank::SingleAxis);
    };
    for site in sites.iter().skip(1) {
        let determinant = normal.iter().zip(site.ray).try_fold(
            ExactDyadic::zero(),
            |sum, (component, value)| {
                sum.try_add(component.try_product(&ExactDyadic::from_f64(value))?)
            },
        )?;
        if !determinant.is_zero() {
            return Ok(SiteRayRank::Full);
        }
    }
    Ok(SiteRayRank::GreatCircle)
}

fn exact_ray_cross(left: &[f64; 3], right: &[f64; 3]) -> Result<[ExactDyadic; 3]> {
    let [lx, ly, lz] = left.map(ExactDyadic::from_f64);
    let [rx, ry, rz] = right.map(ExactDyadic::from_f64);
    Ok([
        ly.try_product(&rz)?.try_subtract(lz.try_product(&ry)?)?,
        lz.try_product(&rx)?.try_subtract(lx.try_product(&rz)?)?,
        lx.try_product(&ry)?.try_subtract(ly.try_product(&rx)?)?,
    ])
}

fn minimum_norm_feasible(
    sites: &[Site],
    order: &[usize],
    end: usize,
    basis: &mut Vec<usize>,
) -> Result<Option<[ExactRational; 3]>> {
    debug_assert!(end <= order.len());
    let Some(mut normal) = basis_normal(sites, basis)? else {
        return Ok(None);
    };
    let mut bounds = normal_bounds(&normal)?;
    for (position, &index) in order.iter().take(end).enumerate() {
        let site = sites
            .get(index)
            .expect("processing order contains source ordinals");
        let fast = bounds.map(|bounds| {
            bounds
                .iter()
                .zip(site.ray)
                .fold(Interval::exact(0.0), |sum, (component, value)| {
                    sum.add(component.mul(Interval::exact(value)))
                })
        });
        let violates = match fast {
            Some(dot) if dot.upper() < 1.0 => true,
            Some(dot) if dot.lower() >= 1.0 => false,
            _ => dot_exact(&normal, &site.ray)?.try_cmp(&ExactRational::one())? == Ordering::Less,
        };
        if violates {
            if basis.len() == 3 {
                return Ok(None);
            }
            basis.push(index);
            let next = minimum_norm_feasible(sites, order, position, basis)?;
            basis.pop();
            let Some(next) = next else {
                return Ok(None);
            };
            normal = next;
            bounds = normal_bounds(&normal)?;
        }
    }
    Ok(Some(normal))
}

fn normal_bounds(normal: &[ExactRational; 3]) -> Result<Option<[Interval; 3]>> {
    let bounds = |value: &ExactRational| -> Result<Option<Interval>> {
        let (low, high) = match value.outward_bounds() {
            Ok(bounds) => bounds,
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::ExactCoordinateOutOfRange)
                ) =>
            {
                return Ok(None);
            },
            Err(error) => return Err(error),
        };
        if !low.is_finite() || !high.is_finite() {
            return Ok(None);
        }
        Ok(Some(Interval::from_bounds(low, high)))
    };
    let [first, second, third] = normal;
    let [Some(x), Some(y), Some(z)] = [bounds(first)?, bounds(second)?, bounds(third)?] else {
        return Ok(None);
    };
    Ok(Some([x, y, z]))
}

/// Solve the active Gram system by exact elimination; at most three rows exist.
#[expect(
    clippy::indexing_slicing,
    reason = "basis ordinals come from the site permutation; each Gram row has count plus one entries and elimination indices are bounded by count"
)]
fn basis_normal(sites: &[Site], basis: &[usize]) -> Result<Option<[ExactRational; 3]>> {
    let count = basis.len();
    let mut normal = std::array::from_fn(|_| ExactRational::zero());
    if count == 0 {
        return Ok(Some(normal));
    }
    let mut matrix = Vec::with_capacity(count);
    for &left in basis {
        let mut row = Vec::with_capacity(count.wrapping_add(1));
        for &right in basis {
            row.push(dot_f64_exact(&sites[left].ray, &sites[right].ray)?);
        }
        row.push(ExactRational::one());
        matrix.push(row);
    }
    for pivot in 0..count {
        let Some(row) = (pivot..count).find(|&row| !matrix[row][pivot].is_zero()) else {
            return Ok(None);
        };
        matrix.swap(pivot, row);
        let (before, tail) = matrix.split_at_mut(pivot);
        let (row, after) = tail.split_first_mut().expect("active pivot has a row");
        let pivot_row = &mut row[pivot..];
        let divisor = pivot_row[0].clone();
        for coefficient in pivot_row.iter_mut() {
            *coefficient = coefficient.try_quotient(&divisor)?;
        }
        for row in before.iter_mut().chain(after) {
            let suffix = &mut row[pivot..];
            let factor = suffix[0].clone();
            for (coefficient, basis) in suffix.iter_mut().zip(&*pivot_row) {
                *coefficient = coefficient.try_subtract(&basis.try_product(&factor)?)?;
            }
        }
    }
    for (row, &site) in matrix.iter().zip(basis) {
        let weight = row.last().expect("Gram row retains its right-hand side");
        for (value, &coordinate) in normal.iter_mut().zip(&sites[site].ray) {
            *value = value.try_add(&ExactRational::from_f64(coordinate).try_product(weight)?)?;
        }
    }
    Ok(Some(normal))
}

fn dot_exact(normal: &[ExactRational; 3], ray: &[f64; 3]) -> Result<ExactRational> {
    normal
        .iter()
        .zip(ray)
        .try_fold(ExactRational::zero(), |sum, (normal, value)| {
            sum.try_add(&normal.try_product(&ExactRational::from_f64(*value))?)
        })
}

fn dot_f64_exact(left: &[f64; 3], right: &[f64; 3]) -> Result<ExactRational> {
    let left = left.map(ExactRational::from_f64);
    dot_exact(&left, right)
}

fn largest_axis(normal: &[ExactRational; 3]) -> Result<usize> {
    let mut largest = 0;
    let [first, ..] = normal;
    let mut square = first.try_square()?;
    for (index, coordinate) in normal.iter().enumerate().skip(1) {
        let candidate = coordinate.try_square()?;
        if candidate.try_cmp(&square)?.is_gt() {
            largest = index;
            square = candidate;
        }
    }
    Ok(largest)
}

pub(crate) fn projective_orientation(
    a: &SphericalHullSite,
    b: &SphericalHullSite,
    c: &SphericalHullSite,
) -> Result<Ordering> {
    let determinant =
        b.x.try_subtract(&a.x)?
            .try_product(&c.y.try_subtract(&a.y)?)?
            .try_subtract(
                &b.y.try_subtract(&a.y)?
                    .try_product(&c.x.try_subtract(&a.x)?)?,
            )?;
    determinant.try_cmp(&ExactRational::zero())
}

fn projected_hull(points: &[SphericalHullSite]) -> Result<Vec<usize>> {
    let mut lower = Vec::with_capacity(points.len());
    for (index, point) in points.iter().enumerate() {
        while let [.., a, b] = lower.as_slice() {
            let first = points.get(*a).expect("hull ordinal belongs to sites");
            let second = points.get(*b).expect("hull ordinal belongs to sites");
            if projective_orientation(first, second, point)? == Ordering::Greater {
                break;
            }
            lower.pop();
        }
        lower.push(index);
    }
    let mut upper = Vec::with_capacity(points.len());
    for (index, point) in points.iter().enumerate().rev() {
        while let [.., a, b] = upper.as_slice() {
            let first = points.get(*a).expect("hull ordinal belongs to sites");
            let second = points.get(*b).expect("hull ordinal belongs to sites");
            if projective_orientation(first, second, point)? == Ordering::Greater {
                break;
            }
            upper.pop();
        }
        upper.push(index);
    }
    lower.pop();
    upper.pop();
    lower.extend(upper);
    if lower.is_empty() && !points.is_empty() {
        lower.push(0);
    }
    Ok(lower)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_hemisphere_feasibility_distinguishes_near_antipodes() {
        let epsilon = 2.0_f64.powi(-80);
        let near = [
            Site {
                node: 0,
                ray: [1.0, 0.0, epsilon],
            },
            Site {
                node: 1,
                ray: [-1.0, 0.0, epsilon],
            },
        ];
        let normal = minimum_norm_feasible(&near, &[0, 1], 2, &mut Vec::new())
            .unwrap()
            .expect("the positive z hemisphere contains both sites");
        for site in &near {
            assert!(
                dot_exact(&normal, &site.ray)
                    .unwrap()
                    .try_cmp(&ExactRational::one())
                    .unwrap()
                    .is_ge()
            );
        }
        let [first, second] = &near;
        let witness = first.ray.map(|coordinate| -coordinate);
        assert!(
            dot_exact(&normal, &witness)
                .unwrap()
                .try_cmp(&ExactRational::zero())
                .unwrap()
                .is_lt()
        );
        // A valid complement witness need not be opposite every site.
        assert!(
            dot_f64_exact(&witness, &second.ray)
                .unwrap()
                .try_cmp(&ExactRational::zero())
                .unwrap()
                .is_gt()
        );
        let antipodal = [
            Site {
                node: 0,
                ray: [1.0, 0.0, 0.0],
            },
            Site {
                node: 1,
                ray: [-1.0, 0.0, 0.0],
            },
        ];
        assert!(
            minimum_norm_feasible(&antipodal, &[0, 1], 2, &mut Vec::new())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn tilted_hemisphere_is_not_confused_with_full() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("MULTIPOINT ((0 0), (120 45), (-120 45))").unwrap();
        let context: SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
            SourceArcContext::new(crate::geometry::TopologyDomain::Spherical(frame), None);
        let output = spherical_hull(&shape, frame, &context, CoordinateAxes::XY).unwrap();
        let Shape::Polygon(polygon) = output else {
            panic!("the tilted hemisphere yields a spherical triangle");
        };
        assert!(!polygon.is_full());
        assert_eq!(polygon.shell().unwrap().len(), 4);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn borrowed_hull_seed_keeps_the_original_selected_node_namespace() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("MULTIPOINT ((0 0), (20 0), (0 20), (2 2))").unwrap();
        let complex = SelectedSphericalComplex::build(&shape, frame).unwrap();
        let support = complex.support_view();
        let SphericalHullSeed::Hemisphere(seed) = spherical_hull_seed(&support).unwrap() else {
            panic!("the points fit an open hemisphere");
        };
        assert_eq!(seed.sites.len(), 4);
        assert_eq!(seed.hull.len(), 3);
        for site in &seed.sites {
            assert!(
                dot_exact(&seed.normal, &support.node(site.node).1)
                    .unwrap()
                    .try_cmp(&ExactRational::zero())
                    .unwrap()
                    .is_gt()
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn hull_preserves_selected_side_with_reversed_native_axes() {
        use crate::geographic::{AngularFactor, GeographicAxisOrientation};

        let degrees = AngularFactor::try_new("degrees", std::f64::consts::PI / 180.0).unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            degrees,
            degrees,
            0.0,
            GeographicAxisOrientation::from_axis_directions(false, true),
        )
        .unwrap();
        let sites = [(0.0, 0.0), (120.0, 45.0), (-120.0, 45.0)]
            .map(|(x, y)| frame.point_from_geodesic(Point::new_raw_xy(x, y)).unwrap());
        let source = Shape::multi_point(
            crate::geometry::CoordinateAxes::XY,
            CoordSeq::try_from_points(&sites).unwrap(),
        );
        let context: SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
            SourceArcContext::new(crate::geometry::TopologyDomain::Spherical(frame), None);
        let hull = spherical_hull(&source, frame, &context, CoordinateAxes::XY).unwrap();
        let Shape::Polygon(polygon) = &hull else {
            panic!("the tilted hemisphere yields a polygon");
        };
        assert!(!polygon.is_full());
        let complex = SelectedSphericalComplex::build(&hull, frame).unwrap();
        let support = complex.support_view();
        let mut query = support.selected_query().unwrap();
        for point in sites {
            let ray = complex.site_ray(point).unwrap();
            assert!(
                // SAFETY: the complex's own codec supplies the admitted ray.
                unsafe { query.covers_point(gometry_spherical_sys::Ray { coordinates: ray }) }
                    .unwrap()
            );
        }
    }

    #[test]
    fn feasibility_preserves_a_four_site_origin_obstruction_in_every_order() {
        let rays = [[1.0, 1.0, 1.0], [1.0, -1.0, -1.0], [-1.0, 1.0, -1.0], [
            -1.0, -1.0, 1.0,
        ]];
        let sites: Vec<_> = rays
            .into_iter()
            .enumerate()
            .map(|(node, ray)| Site {
                node: u32::try_from(node).expect("four sites fit in u32"),
                ray,
            })
            .collect();
        for first in 0..4 {
            for second in 0..4 {
                for third in 0..4 {
                    for fourth in 0..4 {
                        let order = [first, second, third, fourth];
                        if order.iter().enumerate().any(|(index, value)| {
                            order
                                .iter()
                                .skip(index.wrapping_add(1))
                                .any(|other| value == other)
                        }) {
                            continue;
                        }
                        assert!(
                            minimum_norm_feasible(&sites, &order, order.len(), &mut Vec::new())
                                .unwrap()
                                .is_none(),
                            "origin obstruction must not depend on processing order {order:?}"
                        );
                    }
                }
            }
        }
    }
}
