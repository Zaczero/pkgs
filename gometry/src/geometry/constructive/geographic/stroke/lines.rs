//! Positive original line primitives before whole-row footprint composition.
//!
//! Original paths own endpoint caps and joins even when native union support
//! absorbs them into an area or another line. Sampling providers retain those
//! paths; their shared source catalogue is not reconstructed.

use std::ops::Range;

use super::super::super::metric_disk::{DiskAccuracy, DiskRadius};
use super::super::fields::Source;
use super::super::source::{Edge, same_position};
use super::{GeographicBufferOptions, PendingDisk};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::interval::PI_UPPER;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::{
    BufferSide, Coordinates as _, ExactRational, GeodesicMetric as _, Point, TopologyDomain,
};

/// Complete admitted round neighborhood or the original line source directory.
pub(super) enum Preparation {
    /// All original curves were admitted before a sufficient spherical bound.
    Full,
    /// Actual source providers and their input-owned primitive boundaries.
    Sources(Sources),
}

/// Parallel source columns and their original path ranges, before sampling.
pub(super) struct Sources {
    /// Owned original providers; no native-section loan is retained here.
    pub(super) edges: Vec<Edge<'static>>,
    /// Original path/segment bindings, populated only for requested Clean walks.
    pub(super) origins: Vec<Source>,
    /// Two exterior proposals for each normal strip.
    pub(super) poles: Vec<[Point; 2]>,
    /// Unit physical east/north tangents at each edge's two endpoints.
    pub(super) tangents: Vec<[[f64; 2]; 2]>,
    /// Source index ranges and their actual physical closure.
    pub(super) paths: Vec<(Range<usize>, bool)>,
    /// Constant paths, explicit points or the large-sphere endpoint reduction.
    pub(super) disks: Vec<PendingDisk>,
}

/// Prepare independent nonareal input primitives from the existing catalogue.
///
/// Constant line paths already supply one disk. Explicit point records have no
/// path owner; raw polygon/line point aliases must not become additional inputs.
pub(super) fn positive_inputs(
    catalog: &SourceCatalog,
    working: &GeodesicMetric,
    radius: DiskRadius,
    accuracy: DiskAccuracy,
    options: &GeographicBufferOptions,
    endpoint_disks: bool,
) -> Result<Option<Preparation>> {
    let paths: Vec<_> = catalog
        .paths
        .iter()
        .filter_map(|path| {
            (matches!(path.kind, SourcePathKind::Line { .. })
                && path.coordinates.coord_count() != 0)
                .then_some(&path.coordinates)
        })
        .collect();
    let Some(preparation) = prepare(
        &paths,
        working,
        radius,
        accuracy,
        options,
        endpoint_disks,
        false,
    )?
    else {
        return Ok(None);
    };
    let Preparation::Sources(mut sources) = preparation else {
        return Ok(Some(Preparation::Full));
    };
    for point in catalog.explicit_points() {
        sources.disks.push(PendingDisk {
            center: working
                .frame
                .canonical_computed_point(point.point.to_xy())
                .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?,
            accuracy,
        });
    }
    Ok(Some(Preparation::Sources(sources)))
}

/// Admit every original edge before allowing a sufficient Full result.
pub(super) fn prepare(
    paths: &[&crate::geometry::CoordSeq],
    working: &GeodesicMetric,
    radius: DiskRadius,
    accuracy: DiskAccuracy,
    options: &GeographicBufferOptions,
    endpoint_disks: bool,
    retain_origins: bool,
) -> Result<Option<Preparation>> {
    let frame = working.frame;
    let domain = TopologyDomain::Spherical(frame);
    let edge_count = paths.iter().fold(0_usize, |count, path| {
        count.saturating_add(path.len().saturating_sub(1))
    });
    let normal_count = if endpoint_disks { 0 } else { edge_count };
    let mut output = Sources {
        edges: Vec::with_capacity(normal_count),
        origins: Vec::with_capacity(if retain_origins { edge_count } else { 0 }),
        poles: Vec::with_capacity(normal_count),
        tangents: Vec::with_capacity(normal_count),
        paths: Vec::with_capacity(paths.len()),
        disks: Vec::with_capacity(if endpoint_disks {
            paths
                .iter()
                .fold(0_usize, |count, path| count.saturating_add(path.len()))
        } else {
            0
        }),
    };
    let mut full = endpoint_disks
        && !paths.is_empty()
        && !radius.compare(DiskRadius::from_parts(PI_UPPER, 0)?).is_lt();
    for (owner, path) in paths.iter().enumerate() {
        let begin = output.edges.len();
        let mut directed = false;
        for index in 0..path.len().saturating_sub(1) {
            let points = [path.nth_coord(index), path.nth_coord(index.wrapping_add(1))];
            let edge = Edge::new(points, domain, frame)?;
            if edge.is_point() {
                continue;
            }
            directed = true;
            if endpoint_disks {
                if !full {
                    let separation = working.point_distance_lower_bound(points[0], points[1])?;
                    full = super::super::super::metric_disk::spherical_pair_covers_surface(
                        radius, separation,
                    )?;
                }
                continue;
            }
            let Some(exclusions) = edge.normal_exclusions(working, radius.scaled(1.0))? else {
                return Ok(None);
            };
            for (_, lower) in exclusions {
                if !lower.is_finite()
                    || lower <= 0.0
                    || !radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt()
                {
                    return Ok(None);
                }
            }
            let mut directions = [[0.0; 2]; 2];
            for ((direction, parameter), point) in directions.iter_mut().zip([0.0, 1.0]).zip(points)
            {
                *direction = edge
                    .tangent_at(working, &ExactRational::from_f64(parameter), point)?
                    .expect("an original nonconstant line has endpoint tangents");
            }
            output.edges.push(edge);
            if retain_origins {
                output.origins.push(Source {
                    owner,
                    segment: index,
                });
            }
            output.poles.push(exclusions.map(|(point, _)| point));
            output.tangents.push(directions);
        }
        if endpoint_disks && directed {
            if !full {
                let mut previous = None;
                for index in 0..path.len() {
                    let point = path.nth_coord(index).to_xy();
                    if previous.is_some_and(|previous| same_position(frame, previous, point))
                        || (index.wrapping_add(1) == path.len()
                            && same_position(frame, path.nth_coord(0), point))
                    {
                        continue;
                    }
                    previous = Some(point);
                    output.disks.push(PendingDisk {
                        center: frame
                            .canonical_computed_point(point)
                            .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?,
                        accuracy,
                    });
                }
            }
        } else if begin == output.edges.len() {
            if !full && matches!(options.side, BufferSide::Both) {
                output.disks.push(PendingDisk {
                    center: frame
                        .canonical_computed_point(path.nth_coord(0).to_xy())
                        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?,
                    accuracy,
                });
            }
        } else {
            output.paths.push((
                begin..output.edges.len(),
                same_position(
                    frame,
                    path.nth_coord(0),
                    path.nth_coord(path.len().wrapping_sub(1)),
                ),
            ));
        }
    }
    // Nonadjacent original endpoints can cover the sphere even when every
    // individual edge's pair does not. All original edges have been admitted
    // above before this sufficient whole-row result can retire their drawings.
    if !full && endpoint_disks {
        full = super::super::super::metric_disk::spherical_disks_cover_surface(
            radius,
            working,
            &output.disks.iter().map(|disk| disk.center),
        )?;
    }
    if full {
        Ok(Some(Preparation::Full))
    } else {
        Ok(Some(Preparation::Sources(output)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};
    use crate::geometry::{BufferCapStyle, BufferJoinStyle, same_point};

    #[rstest::rstest]
    #[case::proper(100.0, false)]
    #[case::full(160.0, true)]
    #[cfg_attr(miri, ignore = "native spherical metric construction")]
    fn nonadjacent_original_endpoint_disks_close_a_full_round_neighborhood(
        #[case] degrees: f64,
        #[case] full: bool,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let working = GeodesicMetric::from_retained("OGC:CRS84", frame, 1.0, 0.0, None).unwrap();
        let source = crate::geometry::CoordSeq::try_from_points(&[
            Point::new_raw_xy(-30.0, 0.0),
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(30.0, 0.0),
        ])
        .unwrap();
        let options = GeographicBufferOptions {
            distance: degrees.to_radians(),
            cap: BufferCapStyle::Round,
            join: BufferJoinStyle::Round,
            miter_limit: 5.0,
            side: BufferSide::Both,
            tolerance: Some(1e-6),
        };
        let prepared = prepare(
            &[&source],
            &working,
            DiskRadius::from_parts(options.distance, 0).unwrap(),
            DiskAccuracy::new(options.tolerance, false).unwrap(),
            &options,
            true,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(matches!(prepared, Preparation::Full), full);
        if let Preparation::Sources(sources) = prepared {
            assert_eq!(sources.disks.len(), 3);
            assert!(sources.edges.is_empty());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical and PROJ construction")]
    fn original_line_joins_and_absorbed_point_supplies_remain_independent() {
        use crate::geometry::topology::SelectedSphericalComplex;

        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(POLYGON EMPTY,LINESTRING(-10 -80,0 -80,0 70),\
             LINESTRING(0 -80,0 85),LINESTRING(0 75,0 75),POINT(0 -80))",
        )
        .unwrap();
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("the source CRS has a selected geodesic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1.0).unwrap()));
        let working = GeodesicMetric::from_model(&model).unwrap().unit_surface();
        let source =
            SelectedSphericalComplex::build_original_rows(&[shape], working.frame).unwrap();
        let options = GeographicBufferOptions {
            distance: 0.1,
            cap: BufferCapStyle::Flat,
            join: BufferJoinStyle::Miter,
            miter_limit: 0.1,
            side: BufferSide::Both,
            tolerance: Some(1e-4),
        };
        let Some(Preparation::Sources(staged)) = positive_inputs(
            source.sources(),
            &working,
            DiskRadius::from_parts(0.1, 0).unwrap(),
            DiskAccuracy::new(options.tolerance, false).unwrap(),
            &options,
            false,
        )
        .unwrap() else {
            panic!("these local original paths retain finite positive supplies");
        };
        assert_eq!(staged.paths.len(), 2);
        for ((path, cyclic), expected) in staged.paths.iter().zip([
            [
                Point::new_raw_xy(-10.0, -80.0),
                Point::new_raw_xy(0.0, 70.0),
            ],
            [Point::new_raw_xy(0.0, -80.0), Point::new_raw_xy(0.0, 85.0)],
        ]) {
            assert!(!cyclic);
            assert!(same_point(
                staged.edges[path.start].sample_xy(0.0).unwrap(),
                expected[0]
            ));
            assert!(same_point(
                staged.edges[path.end.wrapping_sub(1)]
                    .sample_xy(1.0)
                    .unwrap(),
                expected[1],
            ));
        }
        assert_eq!(staged.disks.len(), 2);
        for expected in [Point::new_raw_xy(0.0, 75.0), Point::new_raw_xy(0.0, -80.0)] {
            assert!(
                staged
                    .disks
                    .iter()
                    .any(|disk| same_point(disk.center, expected))
            );
        }
    }
}
