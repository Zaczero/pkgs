//! Operation-owned plane-disk preparation for scalar-distance point batches.
//!
//! A checked unit polygon is shared across centers. Translation reserves enough
//! radial room for product and native-coordinate rounding; rows that cannot keep
//! positive area and positional quality use the same native disk proposer.
//! Output remains in caller-owned XY columns rather than per-row Shape graphs.

use super::affine_frame::AffineDiskFrame;
use super::{DiskAccuracy, DiskPolicy, DiskRadius, planar};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{CoordSeq, ExactDyadic, Point, ProposalCapacity, mapped_coordinate_floor};

/// One unchanged positive native radius and its reusable inscribed unit contour.
pub(crate) struct PreparedPlanarDisk {
    radius: DiskRadius,
    accuracy: DiskAccuracy,
    active_scale: f64,
    template: CoordSeq,
    /// Lower radial support of every unit-template edge.
    minimum: f64,
}

/// An admitted row image, before final output charging and column publication.
pub(crate) enum PlanarDiskImage<'template> {
    /// Monotone translation of the prepared contour with adjacent aliases removed.
    Translated {
        template: &'template CoordSeq,
        center: Point,
        radius: f64,
        count: usize,
    },
    /// A native-grid repair produced by the shared general proposer.
    Stored(CoordSeq),
}

impl PreparedPlanarDisk {
    /// Prepare only when the retained radius itself has an exact finite native
    /// display. Declining preparation leaves the general retained-scale path.
    pub(crate) fn new(
        radius: DiskRadius,
        accuracy: DiskAccuracy,
        active_scale: f64,
        capacity: ProposalCapacity<'_>,
    ) -> Result<Option<Self>> {
        let native = radius.scaled(1.0);
        if !native.is_finite()
            || native <= 0.0
            || !radius
                .temporary_dyadic()
                .cmp(&ExactDyadic::from_f64(native))
                .is_eq()
            || capacity.remaining() < 5
        {
            return Ok(None);
        }
        let resolution = (native - native.next_down()) / native;
        let target = accuracy
            .relative(radius, radius, active_scale)?
            .max(8.0 * resolution)
            .min(f64::MAX);
        let frame = AffineDiskFrame::planar(
            Point::new_raw_xy(0.0, 0.0),
            DiskRadius::from_parts(1.0, 0)?,
            1.0,
        );
        let polygon = match planar::propose_in_frame(
            &frame,
            DiskAccuracy::Absolute(target),
            DiskPolicy::Inscribed,
            capacity,
        ) {
            Ok(polygon) => polygon,
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    )
                ) =>
            {
                return Ok(None);
            },
            Err(error) => return Err(error),
        };
        let template = polygon
            .shell()
            .expect("a positive unit disk has a shell")
            .coords()
            .clone();
        let minimum = planar::minimum_radius(&frame, &template)?
            .next_down()
            .max(0.0);
        Ok(Some(Self {
            radius,
            accuracy,
            active_scale,
            template,
            minimum,
        }))
    }

    /// Bind one center without charging rejected translation proposals.
    pub(crate) fn at(
        &self,
        center: Point,
        capacity: ProposalCapacity<'_>,
    ) -> Result<PlanarDiskImage<'_>> {
        if let Some(image) = self.translated(center)? {
            capacity.check_additional(image.len())?;
            return Ok(image);
        }
        let frame = AffineDiskFrame::planar(center, self.radius, self.active_scale);
        let polygon =
            planar::propose_in_frame(&frame, self.accuracy, DiskPolicy::Inscribed, capacity)?;
        Ok(PlanarDiskImage::Stored(
            polygon
                .shell()
                .expect("a positive native disk has a shell")
                .coords()
                .clone(),
        ))
    }

    fn translated(&self, center: Point) -> Result<Option<PlanarDiskImage<'_>>> {
        let radius = self.radius.scaled(1.0);
        let extent = |coordinate: f64| {
            Interval::exact(coordinate.abs())
                .add(Interval::exact(radius))
                .upper()
        };
        let spacing = |extent: f64| extent.next_up() - extent;
        let x = extent(center.x);
        let y = extent(center.y);
        if !x.is_finite() || !y.is_finite() {
            return Ok(None);
        }
        // Each translated endpoint has two rounded products and sums. In L1,
        // their displacement is below a quarter of this radial holdback,
        // including subnormal products. The unit contour is already inscribed.
        let padding = Interval::exact(radius)
            .mul(Interval::exact(32.0 * f64::EPSILON))
            .add(
                Interval::exact(spacing(x))
                    .add(Interval::exact(spacing(y)))
                    .mul(Interval::exact(4.0)),
            )
            .upper();
        if !padding.is_finite() || padding >= radius {
            return Ok(None);
        }
        let inner = (radius - padding).next_down();
        let cardinals = [
            Point::new_raw_xy(center.x + inner, center.y),
            Point::new_raw_xy(center.x, center.y + inner),
            Point::new_raw_xy(center.x - inner, center.y),
            Point::new_raw_xy(center.x, center.y - inner),
        ];
        let [east, north, west, south] = cardinals;
        if east.x <= center.x || west.x >= center.x || north.y <= center.y || south.y >= center.y {
            return Ok(None);
        }
        let displacement = (padding * 0.25).next_up();
        let lower = Interval::exact(inner)
            .mul(Interval::exact(self.minimum))
            .sub(Interval::exact(displacement))
            .lower()
            .max(0.0);
        let error = Interval::exact(radius).sub(Interval::exact(lower)).upper();
        let floor = mapped_coordinate_floor(cardinals, |left, right| {
            (left.x - right.x).hypot(left.y - right.y)
        });
        let target = self
            .accuracy
            .native_tolerance(self.radius, self.radius, self.active_scale)?;
        if error > target.max(floor) {
            return Ok(None);
        }
        let mut count = 0_usize;
        visit_translated(&self.template, center, inner, |_| {
            count = count.wrapping_add(1);
        });
        Ok(Some(PlanarDiskImage::Translated {
            template: &self.template,
            center,
            radius: inner,
            count,
        }))
    }
}

impl PlanarDiskImage<'_> {
    /// Exact accepted closed-ring coordinate count.
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Translated { count, .. } => *count,
            Self::Stored(coords) => coords.len(),
        }
    }

    /// Append the admitted ring after its owner reserves both final columns.
    pub(crate) fn append(self, xs: &mut Vec<f64>, ys: &mut Vec<f64>) {
        match self {
            Self::Translated {
                template,
                center,
                radius,
                ..
            } => {
                visit_translated(template, center, radius, |point| {
                    xs.push(point.x);
                    ys.push(point.y);
                });
            },
            Self::Stored(coords) => {
                xs.extend_from_slice(coords.xs());
                ys.extend_from_slice(coords.ys());
            },
        }
    }
}

fn visit_translated(template: &CoordSeq, center: Point, radius: f64, mut visit: impl FnMut(Point)) {
    let mut previous = None;
    for point in template {
        let point = Point::new_raw_xy(center.x + radius * point.x, center.y + radius * point.y);
        if previous.is_none_or(|previous: Point| previous.xy() != point.xy()) {
            previous = Some(point);
            visit(point);
        }
    }
}
