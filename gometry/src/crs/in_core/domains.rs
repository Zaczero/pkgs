//! Domain facts of actual fixed projected-plane compositions.
//!
//! These describe the prepared executor, not a transform rediscovered from its
//! endpoint CRS names. Geometry owns selected-source membership, compactness and
//! literal image admission; coordinate samples still execute the same operation.

use super::params::Projected;
use super::tmerc::Tmerc;
use super::webmerc::WebMerc;
use super::{InCoreStep, InCoreTransform, ProjSetup};
use crate::geometry::Bounds;

/// An actual fixed composition with a family-owned regional domain mechanism.
pub(crate) struct FixedPlaneMap(FixedPlaneLaw);

/// Global plane topology or a prepared box-dependent transverse-Mercator law.
#[expect(
    clippy::large_enum_variant,
    reason = "retain the already-prepared fixed arithmetic without another allocation"
)]
enum FixedPlaneLaw {
    /// A complete actual plane or punctured-plane domain.
    Global(FixedPlaneDomain),
    /// Prepared box-dependent inverse series followed by monotone Mercator.
    TransverseMercator {
        /// The actual fixed inverse series and source framing.
        source: Projected<Tmerc>,
        /// The actual fixed forward Mercator and target framing.
        target: Projected<WebMerc>,
    },
}

/// Finite regular plane domain of a prepared orientation-preserving composition.
#[derive(Clone, Copy)]
pub(crate) enum FixedPlaneDomain {
    /// Every finite source position belongs to the regular mathematical domain.
    Whole,
    /// One source coordinate is the target projection's omitted physical pole.
    Punctured([f64; 2]),
}

impl InCoreTransform {
    /// A complete regular inverse image in the fixed kernel's geographic frame.
    ///
    /// Reuse the actual inverse series' pole, longitude-bank and nonvanishing
    /// derivative qualification. An unresolved coarse rectangle is not a
    /// negative domain result. The geographic coordinates are Greenwich degrees,
    /// as admitted by the in-core operation owner.
    pub(in crate::crs) fn regular_inverse_geographic_box(&self, bounds: Bounds) -> Option<Bounds> {
        match self {
            Self::One(InCoreStep::Inverse(ProjSetup::Tmerc(source))) => {
                source.regular_inverse_box(bounds)
            },
            Self::RawWebMercatorForward
            | Self::RawWebMercatorInverse
            | Self::One(_)
            | Self::Two { .. } => None,
        }
    }

    /// Lend the prepared composition, not an operation inferred from CRS labels.
    pub(in crate::crs) fn fixed_plane_map(&self) -> Option<FixedPlaneMap> {
        match self {
            Self::Two {
                inverse: ProjSetup::PolarStereo(source),
                forward: ProjSetup::PolarStereo(target),
            } => {
                let domain = if source.setup.pole == target.setup.pole {
                    FixedPlaneDomain::Whole
                } else {
                    let origin = [
                        source.frame.x_0 * source.frame.axis_scale.inverse(),
                        source.frame.y_0 * source.frame.axis_scale.inverse(),
                    ];
                    if !origin.into_iter().all(f64::is_finite) {
                        return None;
                    }
                    FixedPlaneDomain::Punctured(origin)
                };
                Some(FixedPlaneMap::from_regular_domain(domain))
            },
            Self::Two {
                inverse: ProjSetup::Tmerc(source),
                forward: ProjSetup::WebMercator(target),
            } => Some(FixedPlaneMap(FixedPlaneLaw::TransverseMercator {
                source: *source,
                target: *target,
            })),
            Self::RawWebMercatorForward
            | Self::RawWebMercatorInverse
            | Self::One(_)
            | Self::Two { .. } => None,
        }
    }
}

impl FixedPlaneMap {
    /// Retain a complete positive-orientation law from the actual fixed owner.
    ///
    /// Native issuers qualify every angular and affine adapter before lending
    /// this pure geometric domain. It carries no numerical image, native-success,
    /// field-domain or selected-source membership guarantee.
    pub(in crate::crs) const fn from_regular_domain(domain: FixedPlaneDomain) -> Self {
        Self(FixedPlaneLaw::Global(domain))
    }

    /// Establish a finite positive-orientation regular piece over a source box.
    ///
    /// Polar compositions are regular on the plane or punctured plane; the
    /// geometry consumer separately excludes the puncture from selected support,
    /// including holes and explicit points. The omitted point uses this owner's
    /// actual source coordinates, including captured affine preparation.
    ///
    /// Inverse transverse Mercator supplies its own nonvanishing-series,
    /// pole-free, longitude-cut-free box fact. Target Mercator is monotone on
    /// that geographic rectangle. A coarse unresolved box returns `None`; this
    /// never borrows a candidate enclosure as continuum admission.
    pub(crate) fn domain(&self, bounds: Bounds) -> Option<FixedPlaneDomain> {
        match self.0 {
            FixedPlaneLaw::Global(domain) => Some(domain),
            FixedPlaneLaw::TransverseMercator { source, target } => {
                let geographic = source.regular_inverse_box(bounds)?;
                target
                    .forward_xy(geographic.minx(), geographic.miny())
                    .ok()?;
                target
                    .forward_xy(geographic.maxx(), geographic.maxy())
                    .ok()?;
                Some(FixedPlaneDomain::Whole)
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::in_core::UtmZone;
    use crate::geographic::GeodeticPole;

    #[test]
    fn fixed_utm_domains_admit_regular_parcels_but_defer_coarse_boxes_and_cuts() {
        let map = InCoreTransform::utm_to_web_mercator(UtmZone {
            pole: GeodeticPole::North,
            central_meridian: 9.0,
        })
        .fixed_plane_map()
        .unwrap();
        assert!(matches!(
            map.domain(Bounds::new_raw(
                499_000.0,
                4_400_000.0,
                501_000.0,
                4_402_000.0
            )),
            Some(FixedPlaneDomain::Whole),
        ));
        assert!(
            map.domain(Bounds::new_raw(-1e9, 4_400_000.0, 1e9, 4_402_000.0))
                .is_none()
        );
        let date_line = InCoreTransform::utm_to_web_mercator(UtmZone {
            pole: GeodeticPole::North,
            central_meridian: 177.0,
        })
        .fixed_plane_map()
        .unwrap();
        assert!(
            date_line
                .domain(Bounds::new_raw(800_000.0, -100_000.0, 900_000.0, 100_000.0),)
                .is_none()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn inverse_utm_selected_image_keeps_the_parcel_and_excludes_its_complement() {
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geographic::GeographicFrame;
        use crate::geometry::space::{GeometryModel, Space};
        use crate::geometry::{Point, Shape, SpaceShapeTransform, spherical_relate};

        let source = Space::new(
            Frame::Crs(crs_arc_static("EPSG:32632")),
            GeometryModel::Planar,
        )
        .unwrap();
        let target = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Spherical,
        )
        .unwrap();
        let transform =
            SpaceShapeTransform::new(&source, target, TransformOptions::default(), None, false)
                .unwrap();
        let parcel =
            crate::io::parse_wkt("POLYGON((499000 0,501000 0,501000 1000,499000 1000,499000 0))")
                .unwrap();
        let output = transform.transform(&parcel).unwrap();
        // The UTM zone's central meridian is 9 degrees. This latitude is
        // approximately 442 metres north of the equator, inside the parcel.
        assert!(
            spherical_relate(
                &output,
                &Shape::Point(Point::new_raw_xy(9.0, 0.004)),
                GeographicFrame::crs84(),
            )
            .unwrap()
            .is_covers()
        );
        for point in [
            Point::new_raw_xy(9.0, -0.01),
            Point::new_raw_xy(50.0, 0.0),
            Point::new_raw_xy(0.0, 90.0),
        ] {
            assert!(
                !spherical_relate(&output, &Shape::Point(point), GeographicFrame::crs84())
                    .unwrap()
                    .is_covers()
            );
        }
    }
}
