//! Selected-source admission from actual regular coordinate-box images.
//!
//! The original planar owner supplies complete support bounds. Actual ordered
//! coordinate-family and reader facts qualify those boxes; target publication
//! still uses the same source correspondence and independent literal admission.

use super::sampling::SourceSiteSampler as _;
use super::{
    ArealLayout, MappedGeographicReference, RegionSource, RegionalSite, SpaceCoordinateRequest,
    TargetAdmission,
};
use crate::error::Result;
use crate::geometry::graph::SelectedLayout;
use crate::geometry::{Bounds, Point, TopologyDomain};

pub(super) fn target_poles(frame: crate::geographic::GeographicFrame) -> Result<[Point; 2]> {
    let [north, south] = [90.0, -90.0].map(|latitude| {
        frame
            .point_from_geodesic(Point::new_raw_xy(0.0, latitude))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))
    });
    Ok([north?, south?])
}

pub(super) fn selected_seed(source: &impl RegionSource, layout: &SelectedLayout) -> Result<Point> {
    let first = selected_seed_node(source, layout)
        .expect("nonempty selected support supplies a native site");
    source.site_sampler(first).sample_xy()
}

/// Name an actual selected current-view site without executing its coordinate.
///
/// A Full or empty layout has no implied point; callers must use a real field
/// site or retain the corresponding source-side obligation.
pub(super) fn selected_seed_node(
    source: &impl RegionSource,
    layout: &SelectedLayout,
) -> Option<u32> {
    let areal = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    layout.points.first().copied().or_else(|| {
        areal
            .iter()
            .map(|(_, walk)| walk)
            .chain(&layout.lines)
            .find_map(|walk| {
                walk.darts()
                    .first()
                    .map(|&dart| source.dart_endpoint(dart, false))
            })
    })
}

/// Whether normal-position covers also cover the stored endpoint coordinate bank.
pub(super) fn ordinary_spherical_endpoints(
    source: &impl RegionSource,
    frame: crate::geographic::GeographicFrame,
) -> bool {
    let catalog = source.source_catalog();
    catalog
        .paths
        .iter()
        .flat_map(|path| path.coordinates.xs().iter().copied())
        .chain(catalog.points.iter().map(|point| point.point.x))
        .all(|longitude| frame.longitude().ordinary_longitude(longitude).is_some())
}

/// Establish one regular complete-box image before target-specific admission.
///
/// The hull is deliberate: regularity on unrelated small boxes alone would not
/// establish a common continuous, injective source piece.
pub(super) fn regular_box_admission(
    coordinates: &SpaceCoordinateRequest<'_>,
    boxes: Vec<Bounds>,
    seed: Point,
    source_coordinates_reversed: bool,
) -> Result<Option<TargetAdmission>> {
    let mut boxes = boxes.into_iter();
    let Some(bounds) = boxes.next() else {
        return Ok(None);
    };
    let bounds = boxes.fold(bounds, |a, b| {
        Bounds::new_raw(
            a.minx().min(b.minx()),
            a.miny().min(b.miny()),
            a.maxx().max(b.maxx()),
            a.maxy().max(b.maxy()),
        )
    });
    let Some(image) = coordinates.coordinate_box_image(bounds, seed)? else {
        return Ok(None);
    };
    let Some(reversed) = image.geometric_reversed else {
        return Ok(None);
    };
    if image.domain != crate::crs::CoordinateBoxDomain::AdmittedXY {
        return Ok(None);
    }
    let reversed = reversed ^ source_coordinates_reversed;
    let admission = match coordinates.target_domain() {
        TopologyDomain::Cartesian => TargetAdmission::RegionalPlane {
            reverse_native: reversed,
        },
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
            let [north, south] = target_poles(frame)?;
            if image.image[1].lower() <= north.y.min(south.y)
                || image.image[1].upper() >= north.y.max(south.y)
                || image.image[0].upper() - image.image[0].lower()
                    >= frame.longitude().half_period()
            {
                return Ok(None);
            }
            // This target point is excluded by the complete actual image
            // enclosure, not by source occupancy or a sampled candidate box.
            let orientation = frame.orientation();
            let anchor = MappedGeographicReference::Regional {
                site: RegionalSite::Excluded(north),
                map_reversed: reversed
                    ^ (orientation.longitude_east() != orientation.latitude_north()),
            };
            match coordinates.target_domain() {
                TopologyDomain::Chart(_) => TargetAdmission::Chart { frame, anchor },
                TopologyDomain::Spherical(_) => TargetAdmission::Spherical { frame, anchor },
                TopologyDomain::Cartesian => unreachable!("the geographic target was matched"),
            }
        },
    };
    Ok(Some(admission))
}
