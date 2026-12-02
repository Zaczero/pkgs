//! Numerical planar circle solutions over selected source support.

use super::minimum_circle::CertifiedDisk;
#[cfg(test)]
use crate::crs::local;
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::overlay::SourceRecordScratch;
use crate::geometry::{ExactRational, Point, Shape};

mod state;
pub(crate) use state::PointStateV1;

/// A solved disk, independent of its polygonal realization.
#[derive(Debug)]
pub(crate) enum CircleSolution {
    Empty,
    SourcePoint(Point),
    Zero(Point),
    Bounding(Box<CertifiedDisk>),
    Inscribed {
        center: Point,
        squared_radius: ExactRational,
    },
}

impl CircleSolution {
    pub(crate) fn bounding(shape: &Shape) -> Result<Self> {
        let points = shape.first_seen_xy_vertices()?;
        Self::bounding_points(&points)
    }

    fn bounding_points(points: &[Point]) -> Result<Self> {
        if points
            .iter()
            .any(|point| !point.x.is_finite() || !point.y.is_finite())
        {
            return Err(crate::geometry::GeometryErrorKind::unrepresentable_output(
                "minimum_bounding_circle",
            ));
        }
        match points {
            [] => return Ok(Self::Empty),
            [point] => return Ok(Self::SourcePoint(*point)),
            [_, _, ..] => {},
        }
        Ok(Self::Bounding(Box::new(
            super::smallest_enclosing_circle(points)?.certified_disk(points)?,
        )))
    }

    /// Solve over selected planar cells and retain their exact radius bound.
    ///
    /// One source partition supplies both candidate centers and the final
    /// one-sided radius; cancelled and exterior raw records do not become
    /// circle support. A single selected site resolves its original records.
    pub(crate) fn bounding_selected(shape: &Shape) -> Result<(Self, Option<ExactRational>)> {
        use crate::geometry::overlay::{AreaLocationStrategy, ExactSourceInventory};

        let axes = shape.axes();
        let fields = axes.has_z() || axes.has_m();
        let inventory = if fields {
            ExactSourceInventory::from_rows([shape.into()].into_iter())?
        } else {
            ExactSourceInventory::from_rows_xy([shape.into()].into_iter())?
        };
        let partition = inventory.partition_without_budget()?;
        let support = inventory.metric_support(&partition, AreaLocationStrategy::BoundedScan)?;
        let mut nodes = support
            .spans
            .iter()
            .flat_map(|span| [&span.start, &span.end])
            .chain(&support.points)
            .collect::<Vec<_>>();
        nodes.sort_unstable_by_key(|node| node.node_id().0);
        nodes.dedup_by_key(|node| node.node_id().0);
        if nodes.is_empty() {
            return Ok((Self::Empty, None));
        }
        let coordinates = nodes
            .iter()
            .map(|node| {
                let [x, y, w] = node.homogeneous();
                Ok([
                    ExactRational::new(x.clone(), w.clone())?,
                    ExactRational::new(y.clone(), w.clone())?,
                ])
            })
            .collect::<Result<Vec<_>>>()?;
        let points = coordinates
            .iter()
            .map(|[x, y]| Ok(Point::new_raw_xy(x.round()?, y.round()?)))
            .collect::<Result<Vec<_>>>()?;
        let mut disk = Self::bounding_points(&points)?;
        let Shape::Point(center) = disk.center()? else {
            unreachable!("a nonempty selected support has a point center")
        };
        let center_x = ExactRational::from_f64(center.x);
        let center_y = ExactRational::from_f64(center.y);
        let mut squared_radius = ExactRational::zero();
        for [x, y] in &coordinates {
            let dx = x.try_subtract(&center_x)?;
            let dy = y.try_subtract(&center_y)?;
            let squared = dx.try_square()?.try_add(&dy.try_square()?)?;
            if squared.try_cmp(&squared_radius)?.is_gt() {
                squared_radius = squared;
            }
        }
        if fields && nodes.len() == 1 && squared_radius.is_zero() {
            let context = crate::geometry::SourceArcContext::cartesian();
            let mut scratch = SourceRecordScratch::new(&inventory, &partition, axes);
            let (z, m) = inventory.resolve_source_arrangement_ordinates(
                &partition,
                nodes
                    .first()
                    .expect("the selected support has one node")
                    .node_id(),
                axes,
                &context,
                None,
                &mut scratch,
            )?;
            disk = Self::SourcePoint(Point::new_raw_axes(center.x, center.y, z, m));
        }
        Ok((disk, Some(squared_radius)))
    }

    pub(crate) fn inscribed(shape: &Shape, tolerance: Option<f64>, scale: f64) -> Result<Self> {
        shape
            .polygonal()
            .ok_or(crate::geometry::GeometryErrorKind::PolygonRequired)?;
        if shape.is_empty() {
            return Ok(Self::Empty);
        }
        Ok(
            match shape.certified_inradius(tolerance, "maximum_inscribed_circle", scale)? {
                None => Self::Empty,
                Some(disk) if disk.center_squared.sign() == ExactSign::Zero => {
                    Self::Zero(disk.center)
                },
                Some(disk) => Self::Inscribed {
                    center: disk.center,
                    squared_radius: disk.center_squared,
                },
            },
        )
    }

    pub(crate) fn center(&self) -> Result<Shape> {
        Ok(match self {
            Self::Empty => Shape::empty_point(),
            Self::Zero(point) | Self::SourcePoint(point) => Shape::Point(*point),
            Self::Bounding(disk) => Shape::Point(disk.center()?),
            Self::Inscribed { center, .. } => Shape::Point(*center),
        })
    }

    #[cfg(test)]
    pub(crate) fn radius(&self, scale: f64) -> Result<f64> {
        match self {
            Self::Empty => Ok(f64::NAN),
            Self::Zero(_) | Self::SourcePoint(_) => Ok(0.0),
            Self::Bounding(disk) => disk.radius_in_scale(scale),
            Self::Inscribed { squared_radius, .. } => {
                let scale = ExactRational::from_f64(scale);
                let squared = squared_radius.try_product(&scale)?.try_product(&scale)?;
                let radius = squared.round_sqrt()?;
                if radius.is_infinite() {
                    return Ok(radius);
                }
                if ExactRational::from_f64(radius)
                    .try_square()?
                    .try_cmp(&squared)?
                    .is_gt()
                {
                    Ok(radius.next_down())
                } else {
                    Ok(radius)
                }
            },
        }
    }
}

/// Test fixture through the retained-value producer used by the public facade.
#[cfg(test)]
pub(in crate::geometry) fn planar_inscribed_test_value(
    shape: &Shape,
    tolerance: Option<f64>,
) -> (local::SolvedCircle, local::CircleContext) {
    use crate::geometry::constructive::metric_disk::DiskPolicy;
    use crate::geometry::space::Space;

    let metric =
        crate::crs::ResolvedMetric::from_model(&crate::crs::MetricModel::COORDINATE).unwrap();
    let space = Space::new_planar(None, None).unwrap();
    let context = local::CircleContext::from_resolved(&space, &metric, None).unwrap();
    let circle = local::SolvedCircle::solve(
        &metric,
        shape,
        crate::geometry::TopologyDomain::Cartesian,
        tolerance,
        DiskPolicy::Inscribed,
    )
    .unwrap();
    (circle, context)
}

/// Vertices inside a retained clearance disk certify a convex realization:
/// no chord can cross its source boundary or enclose a source hole.
#[cfg(test)]
pub(in crate::geometry) fn inscribed_candidate_is_contained(
    center: Point,
    squared_radius: &ExactRational,
    candidate: &Shape,
) -> Result<bool> {
    use std::ops::ControlFlow;
    let center_x = ExactRational::from_f64(center.x);
    let center_y = ExactRational::from_f64(center.y);
    let outcome = candidate.try_for_each_first_xy_point_run(|point| {
        let check = || -> Result<bool> {
            let dx = ExactRational::from_f64(point.x).try_subtract(&center_x)?;
            let dy = ExactRational::from_f64(point.y).try_subtract(&center_y)?;
            Ok(dx
                .try_square()?
                .try_add(&dy.try_square()?)?
                .try_cmp(squared_radius)?
                .is_le())
        };
        match check() {
            Ok(true) => ControlFlow::Continue(()),
            result => ControlFlow::Break(result),
        }
    });
    match outcome {
        ControlFlow::Continue(()) => Ok(true),
        ControlFlow::Break(result) => result,
    }
}

/// Verify that the published polygon encloses the closed Cartesian disk. A
/// simple shell containing the center cannot cut into the disk if the line
/// through each complete edge has clearance at least the supplied radius.
#[cfg(test)]
#[track_caller]
pub(in crate::geometry) fn assert_disk_is_covered(center: Point, radius: f64, candidate: &Shape) {
    use crate::geometry::ExactDyadic;
    use crate::geometry::tessellation::exact::try_difference;

    let Shape::Polygon(polygon) = candidate else {
        panic!("a positive disk must publish a polygon")
    };
    assert_eq!(polygon.holes().len(), 0);
    assert!(candidate.validate().unwrap().is_none());
    assert!(candidate.covers_point(center));
    let coords = polygon.shell().unwrap().coords();
    let radius = ExactDyadic::from_f64(radius);
    let squared_radius = radius.try_product(&radius).unwrap();
    for (&[ax, bx], &[ay, by]) in coords.xs().array_windows().zip(coords.ys().array_windows()) {
        let dx = try_difference(bx, ax).unwrap();
        let dy = try_difference(by, ay).unwrap();
        let cx = try_difference(center.x, ax).unwrap();
        let cy = try_difference(center.y, ay).unwrap();
        let cross = dx
            .try_product(&cy)
            .unwrap()
            .try_subtract(dy.try_product(&cx).unwrap())
            .unwrap();
        let length2 = dx
            .try_product(&dx)
            .unwrap()
            .try_add(dy.try_product(&dy).unwrap())
            .unwrap();
        assert!(!length2.is_zero());
        assert!(
            cross
                .try_product(&cross)
                .unwrap()
                .cmp(&squared_radius.try_product(&length2).unwrap())
                .is_ge(),
            "edge ({ax}, {ay}) -> ({bx}, {by}) enters the inner disk"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflowing_inscribed_radius_remains_infinite_as_a_display_value() {
        let radius = ExactRational::from_f64(f64::MAX);
        let disk = CircleSolution::Inscribed {
            center: Point::new_raw_xy(0.0, 0.0),
            squared_radius: radius.try_square().unwrap(),
        };
        assert!(disk.radius(2.0).unwrap().is_infinite());
    }
}
