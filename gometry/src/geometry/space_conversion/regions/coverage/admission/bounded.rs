//! Original support confined to one connected face by a whole direct-map cover.
//!
//! Complete original geometry, common-bank regularity and boundary clearance are
//! independent obligations. Actual observations belong to the jointly held
//! original-to-original request, never the eventual render projection.

use super::super::input::CoverageGroup;
use super::super::interfaces::{OriginalHostFaces, OriginalHostGerm, OriginalPairRelations};
use super::super::neighborhoods::CarrierNeighborhoods;
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::source_complex::SourceEnvelope;
use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;
use crate::geometry::{
    Bounds, ExactRational, GeometryErrorKind, OriginalSource, Point, TopologyDomain,
};

/// Retain complete bounded original support in a genuinely unoccupied native face.
///
/// An occupied geographic face instead rejects actual open overlap. A regular map on
/// the complete source cover preserves the foreign's nonempty open area; an
/// authentic observation alone supplies neither that fact nor boundary clearance.
pub(in crate::geometry::space_conversion::regions::coverage) fn retain(
    carrier: &CoverageGroup,
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Option<OriginalPairRelations>> {
    // Residual germs require their own complete enumeration. This sufficient
    // area class leaves them with the general original-source actor.
    if !foreign.geometry.has_area()
        || [carrier, foreign].into_iter().any(|group| {
            group
                .geometry
                .rows
                .iter()
                .any(|row| !row.lines.is_empty() || !row.points.is_empty())
        })
    {
        return Ok(None);
    }
    let Some(source) = coordinate_cover(foreign, Some(coordinates))? else {
        return Ok(None);
    };
    let Some(seed) = original_seed(foreign, source)? else {
        return Ok(None);
    };
    let observation = coordinates.observe_sample(seed)?;
    let image = match coordinates.target_domain() {
        TopologyDomain::Cartesian => {
            let Some(regularity) =
                coordinates.coordinate_boxes_regularity_observed(&[(source, &observation)])?
            else {
                return Ok(None);
            };
            regularity.reversed()?;
            let Some(image) = coordinates.coordinate_box_image_observed(source, &observation)?
            else {
                return Ok(None);
            };
            if !matches!(image.domain, CoordinateBoxDomain::AdmittedXY) {
                return Ok(None);
            }
            image.image
        },
        TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => {
            let Some(regularity) =
                coordinates.coordinate_geographic_boxes_regularity([(source, &observation)])?
            else {
                return Ok(None);
            };
            regularity.reversed()?;
            let Some(&image) = regularity.images()?.first() else {
                return Ok(None);
            };
            image
        },
    };
    let image = Bounds::new_raw(
        image[0].lower(),
        image[1].lower(),
        image[0].upper(),
        image[1].upper(),
    );
    if ![image.minx(), image.miny(), image.maxx(), image.maxy()]
        .into_iter()
        .all(f64::is_finite)
    {
        return Ok(None);
    }
    let outside = match &carrier.source {
        OriginalSource::Planar(_) => {
            let Some(support) = coordinate_cover(carrier, None)? else {
                return Ok(None);
            };
            if carrier.source.row_support().any_face(0)
                || (!separated(image, support)
                    && !raw_mercator_image_excludes_box(foreign, coordinates, source, support)?)
            {
                return Ok(None);
            }
            // Native Cartesian face zero is the original unbounded face.
            carrier.geometry.face(0)
        },
        OriginalSource::Chart(_) | OriginalSource::Spherical(_) => {
            let (TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame)) =
                coordinates.target_domain()
            else {
                return Ok(None);
            };
            if !frame.bounds_certify_ordinary_support(image) {
                return Ok(None);
            }
            let mut boundaries = CarrierNeighborhoods::new(carrier);
            if boundaries.prepare()?.excludes_box(image)? != Some(true) {
                return Ok(None);
            }
            let face = match &carrier.source {
                OriginalSource::Chart(chart) => chart
                    .area_query()?
                    .unoccupied_face_at(observation.mapped())?,
                OriginalSource::Spherical(sphere) => {
                    sphere.unoccupied_face_at(observation.mapped())?
                },
                OriginalSource::Planar(_) => unreachable!("the carrier is geographic"),
            };
            let Some(face) = face else {
                // The whole connected image box misses every row-changing
                // boundary, so this cannot be a boundary-only observation.
                return Err(GeometryErrorKind::InvalidCoverage {
                    operation: "MVTSource",
                }
                .into());
            };
            carrier.geometry.face(face)
        },
    };
    Ok(Some(OriginalPairRelations {
        contacts: Vec::new(),
        shared: Vec::new(),
        hosts: foreign
            .geometry
            .interfaces
            .iter()
            .map(|interface| OriginalHostGerm {
                foreign: [ExactRational::zero(), ExactRational::one()].map(|parameter| {
                    OriginalGeometryLocation::NativeSpan {
                        span: interface.span,
                        parameter,
                    }
                }),
                faces: OriginalHostFaces::Sides([outside; 2]),
            })
            .collect(),
        rotations: Vec::new(),
    }))
}

/// Prove a Planar carrier box lies outside a regular geographic image, even
/// inside the image's gross extent. Use the preimage of the actual forward
/// executor, not a different or separately selected inverse operation.
fn raw_mercator_image_excludes_box(
    foreign: &CoverageGroup,
    coordinates: &SpaceCoordinateRequest<'_>,
    source: Bounds,
    target: Bounds,
) -> Result<bool> {
    if !coordinates.is_raw_web_mercator_forward() {
        return Ok(false);
    }
    let Some(cover) = coordinates.coordinate_source_cover(source, target)? else {
        return Ok(false);
    };
    let Some(preimage) = cover.source_bounds()? else {
        return Ok(true);
    };
    let (TopologyDomain::Spherical(frame) | TopologyDomain::Chart(frame)) =
        coordinates.source_domain()
    else {
        return Ok(false);
    };
    if !frame.bounds_certify_ordinary_support(preimage)
        || CarrierNeighborhoods::new(foreign)
            .prepare()?
            .excludes_box(preimage)?
            != Some(true)
    {
        return Ok(false);
    }
    let probe = Point::new_raw_xy(
        preimage.minx().midpoint(preimage.maxx()),
        preimage.miny().midpoint(preimage.maxy()),
    );
    Ok(match &foreign.source {
        OriginalSource::Chart(chart) => chart.area_query()?.unoccupied_face_at(probe)?,
        OriginalSource::Spherical(sphere) => sphere.unoccupied_face_at(probe)?,
        OriginalSource::Planar(_) => unreachable!("the source has a geographic domain"),
    }
    .is_some())
}

/// Enclose selected support and its actual native sampler in one ordinary bank.
fn coordinate_cover(
    group: &CoverageGroup,
    coordinates: Option<&SpaceCoordinateRequest<'_>>,
) -> Result<Option<Bounds>> {
    let mut cover: Option<Bounds> = None;
    for envelope in group.source.support_envelopes()? {
        let bounds = match envelope {
            SourceEnvelope::Coordinates(bounds) => bounds,
            SourceEnvelope::NormalSphere(normal) => {
                let (OriginalSource::Spherical(source), Some(coordinates)) =
                    (&group.source, coordinates)
                else {
                    return Ok(None);
                };
                let TopologyDomain::Spherical(frame) = coordinates.source_domain() else {
                    return Ok(None);
                };
                if !super::super::super::domain::ordinary_spherical_endpoints(
                    source.as_ref(),
                    frame,
                ) {
                    return Ok(None);
                }
                let Some(bounds) = coordinates.normal_sphere_source_box(normal) else {
                    return Ok(None);
                };
                bounds
            },
            SourceEnvelope::Unbounded => return Ok(None),
        };
        cover = Some(cover.map_or(bounds, |cover| {
            Bounds::new_raw(
                cover.minx().min(bounds.minx()),
                cover.miny().min(bounds.miny()),
                cover.maxx().max(bounds.maxx()),
                cover.maxy().max(bounds.maxy()),
            )
        }));
    }
    if let (Some(mut bounds), OriginalSource::Spherical(source)) = (cover, &group.source) {
        use super::super::super::source_location::SourceSampleParameter;
        use super::super::super::{RegionSource as _, SpanSampling};
        let Some(coordinates) = coordinates else {
            return Ok(None);
        };
        let TopologyDomain::Spherical(frame) = coordinates.source_domain() else {
            return Ok(None);
        };
        let limits = [
            SourceSampleParameter::numerical(ExactRational::zero()),
            SourceSampleParameter::numerical(ExactRational::one()),
        ];
        // Selected normal support and literal native samplers are separate
        // enclosures. Unite them before checking the bank, rather than assuming
        // their outward rounding agrees or that a physical box proves aliases.
        for interface in &group.geometry.interfaces {
            let dart = u32::try_from(interface.span)
                .expect("admitted native span")
                .wrapping_mul(2);
            let Some(native) = source.source_interval_coordinate_cover(
                dart,
                SpanSampling::Native,
                limits.each_ref(),
            )?
            else {
                return Ok(None);
            };
            bounds = Bounds::new_raw(
                bounds.minx().min(native.minx()),
                bounds.miny().min(native.miny()),
                bounds.maxx().max(native.maxx()),
                bounds.maxy().max(native.maxy()),
            );
        }
        if !frame.bounds_certify_ordinary_support(bounds) {
            return Ok(None);
        }
        cover = Some(bounds);
    }
    if let (Some(bounds), OriginalSource::Chart(chart)) = (cover, &group.source) {
        if !chart.frame().bounds_certify_ordinary_support(bounds) {
            return Ok(None);
        }
        // An opened chart's envelope is not original input-bank authority.
        // Complete contributor laws must stay in this same literal ordinary box.
        for interface in &group.geometry.interfaces {
            let roots = group.native_span_roots(interface.span)?;
            if roots.is_empty() {
                return Ok(None);
            }
            for root in roots {
                let Some(RootSourceData::ChartEdge {
                    frame,
                    points,
                    longitude,
                }) = group.source.catalog().source_root(root)
                else {
                    return Ok(None);
                };
                if *frame != chart.frame()
                    || longitude.is_some_and(|branch| branch.periods() != 0)
                    || !points.iter().all(|&point| contains(bounds, point))
                {
                    return Ok(None);
                }
            }
        }
    }
    Ok(cover)
}

/// Borrow a genuine contributing original record inside the complete cover.
fn original_seed(group: &CoverageGroup, bounds: Bounds) -> Result<Option<Point>> {
    for interface in &group.geometry.interfaces {
        for root in group.native_span_roots(interface.span)? {
            let Some(
                RootSourceData::PlanarEdge(points)
                | RootSourceData::ChartEdge { points, .. }
                | RootSourceData::SphericalEdge { points, .. },
            ) = group.source.catalog().source_root(root)
            else {
                continue;
            };
            let endpoints = match &group.source {
                OriginalSource::Planar(source) => {
                    let nodes = source.span_nodes(interface.span);
                    [false, true].map(|end| {
                        nodes
                            .into_iter()
                            .any(|node| source.has_retained_endpoint(node, root, end))
                    })
                },
                OriginalSource::Chart(source) => {
                    let nodes = source.span_nodes(interface.span);
                    let Some(images) = source.conversion_original_images(root) else {
                        continue;
                    };
                    images.map(|node| nodes.contains(&node))
                },
                OriginalSource::Spherical(source) => {
                    let nodes = source.span_nodes(interface.span);
                    let Some(images) = source.original_images(root) else {
                        continue;
                    };
                    images.map(|node| nodes.contains(&node))
                },
            };
            for (point, original_endpoint) in points.into_iter().zip(endpoints) {
                if original_endpoint && contains(bounds, point) {
                    return Ok(Some(point));
                }
            }
        }
    }
    Ok(None)
}

fn contains(bounds: Bounds, point: Point) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

fn separated(a: Bounds, b: Bounds) -> bool {
    a.maxx() < b.minx() || b.maxx() < a.minx() || a.maxy() < b.miny() || b.maxy() < a.miny()
}
