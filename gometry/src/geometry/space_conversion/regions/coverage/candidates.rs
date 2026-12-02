//! Conservative target nomination from the same captured selected originals.
//!
//! Source envelope owners retain curve, angular-unit, seam and pole semantics.
//! The retained actual render plans supply optional forward ranges. Unknown
//! nomination never becomes empty geometry, image admission or field credit.

use super::RetainedCoverageSource;
use crate::crs::SourceCoordinateSheet;
use crate::error::Result;
use crate::geometry::{Bounds, SourceEnvelope, TopologyDomain};

/// Conservative target-coordinate support of one complete original group.
pub(crate) enum CoverageBounds {
    /// Coordinate images of selected support are covered by these rectangles.
    ///
    /// An empty vector denotes empty selected original support. Rectangles are
    /// in target-native units, before any tile affine or periodic copy query.
    Enclosed(Vec<Bounds>),
    /// At least one selected piece has no useful complete target enclosure.
    ///
    /// A traversal must retain/descend this group. No domain or liveness
    /// conclusion follows from unavailable bounds.
    Unknown,
}

/// Original logical recipients sharing one captured construction and bound set.
pub(crate) struct CoverageCandidateGroup {
    pub(crate) rows: Vec<usize>,
    pub(crate) bounds: super::CoverageBounds,
}

impl RetainedCoverageSource {
    /// Enclose each original group through its existing actual render plan.
    ///
    /// This is geometry-only nomination: no original is reconstructed, no source
    /// record is executed, and no recipient field or continuum domain is
    /// admitted. Unknown pieces keep their whole group eligible. Periodic
    /// consumers apply target-coordinate copy queries to these same bounds.
    /// Query regions include the caller's tile-specific buffer, approximation
    /// and rounding halos; those scale-dependent margins are not stored here.
    pub(in crate::geometry::space_conversion) fn candidate_bounds(
        &self,
    ) -> Result<Vec<super::CoverageCandidateGroup>> {
        let mut output = Vec::with_capacity(self.originals.groups.len());
        for group in &self.originals.groups {
            let envelopes = group.source.support_envelopes()?;
            if envelopes.is_empty() {
                output.push(CoverageCandidateGroup {
                    rows: group.rows.clone(),
                    bounds: CoverageBounds::Enclosed(Vec::new()),
                });
                continue;
            }
            let bounds = group.render.coordinates.with_request(|coordinates| {
                if !matches!(coordinates.target_domain(), TopologyDomain::Cartesian) {
                    return Ok(CoverageBounds::Unknown);
                }
                let mut target = Vec::new();
                for envelope in &envelopes {
                    let source = match *envelope {
                        SourceEnvelope::Coordinates(bounds) => {
                            if !matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
                                && !matches!(
                                    coordinates.source_coordinate_sheet(),
                                    SourceCoordinateSheet::Geographic(_)
                                )
                            {
                                // An opened geographic construction does not
                                // constrain literal sampler endpoint aliases on
                                // a different actual input bank.
                                return Ok(CoverageBounds::Unknown);
                            }
                            bounds
                        },
                        SourceEnvelope::NormalSphere(bounds) => {
                            // Native Spherical geometry is executed through the
                            // actual request's geographic ingress sheet. Literal
                            // endpoint aliases cannot select a second bank here.
                            if !matches!(
                                coordinates.source_coordinate_sheet(),
                                SourceCoordinateSheet::Geographic(_)
                            ) {
                                return Ok(CoverageBounds::Unknown);
                            }
                            let Some(bounds) = coordinates.normal_sphere_source_box(bounds) else {
                                return Ok(CoverageBounds::Unknown);
                            };
                            bounds
                        },
                        SourceEnvelope::Unbounded => return Ok(CoverageBounds::Unknown),
                    };
                    if !coordinates
                        .source_coordinate_sheet()
                        .keeps_longitude_endpoints([source.minx(), source.maxx()])?
                    {
                        return Ok(CoverageBounds::Unknown);
                    }
                    if coordinates.is_coordinate_identity() {
                        target.push(source);
                    } else if let Some(images) = group.render.candidate_forward_bounds(source) {
                        target.extend(images);
                    } else {
                        return Ok(CoverageBounds::Unknown);
                    }
                }
                Ok(CoverageBounds::Enclosed(target))
            })?;
            output.push(CoverageCandidateGroup {
                rows: group.rows.clone(),
                bounds,
            });
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::regions::coverage::{
        CoverageBatch, CoveragePreparation,
    };
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};
    use crate::geometry::{ExpansionBudget, Point, Polygon, Shape};

    fn prepare(model: GeometryModel, shape: Shape, target: Space) -> RetainedCoverageSource {
        let source = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), model).unwrap();
        let prepared = CoveragePreparation::capture(
            vec![CoverageBatch {
                rows: ArrayRows::admit(
                    Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
                    None,
                    StorageLayout::LogicalRows,
                )
                .unwrap()
                .with_directed_regions(),
                space: source,
            }],
            target,
        )
        .unwrap();
        prepared
            .try_admit_originals(&mut ExpansionBudget::for_input(
                "coverage",
                "candidate source",
            ))
            .unwrap()
            .expect("one valid original group needs no cross-group relation")
    }

    #[rstest::rstest]
    #[case::chart(GeometryModel::Chart)]
    #[case::spherical(GeometryModel::Spherical)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source/CRS queries")]
    fn ordinary_mercator_candidates_bound_curves_without_visiting_the_world(
        #[case] model: GeometryModel,
    ) {
        let source = prepare(
            model,
            crate::io::parse_wkt("POLYGON((1 10,2 10,2 11,1 11,1 10))").unwrap(),
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        );
        let candidates = source.candidate_bounds().unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].rows, [0]);
        let CoverageBounds::Enclosed(bounds) = &candidates[0].bounds else {
            panic!("ordinary small Mercator sources must retain useful nomination");
        };
        assert!(!bounds.is_empty());
        assert!(bounds.iter().all(|bounds| {
            bounds.minx() > 100_000.0 && bounds.miny() > 1_100_000.0 && bounds.maxy() < 1_250_000.0
        }));
        source.originals.groups[0]
            .render
            .coordinates
            .with_request(|request| {
                let corner = request.map_sample_xy(Point::new_raw_xy(1.0, 10.0))?;
                assert!(bounds.iter().any(|bounds| {
                    bounds.minx() <= corner.x
                        && bounds.maxx() >= corner.x
                        && bounds.miny() <= corner.y
                        && bounds.maxy() >= corner.y
                }));
                if model == GeometryModel::Spherical {
                    // The upper great-circle edge reaches its maximum between
                    // the vertices; use an independent spherical-triangle law.
                    let latitude = (11.0_f64.to_radians().tan() / 0.5_f64.to_radians().cos())
                        .atan()
                        .to_degrees();
                    let extremum = request.map_sample_xy(Point::new_raw_xy(1.5, latitude))?;
                    assert!(bounds.iter().any(|bounds| {
                        bounds.minx() <= extremum.x
                            && bounds.maxx() >= extremum.x
                            && bounds.miny() <= extremum.y
                            && bounds.maxy() >= extremum.y
                    }));
                }
                Ok(())
            })
            .unwrap();
        // Remote north and south windows were admitted by the former
        // full-carrier cap; the eastern window checks the longitude margin.
        for [west, south, east, north] in [
            [155_000.0, 1_250_000.0, 180_000.0, 1_260_000.0],
            [155_000.0, 1_070_000.0, 180_000.0, 1_080_000.0],
            [240_000.0, 1_150_000.0, 250_000.0, 1_160_000.0],
        ] {
            assert!(bounds.iter().all(|bound| {
                bound.maxx() < west
                    || bound.minx() > east
                    || bound.maxy() < south
                    || bound.miny() > north
            }));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical source queries")]
    fn full_mercator_candidate_is_unknown_without_executing_an_excluded_pole() {
        let source = prepare(
            GeometryModel::Spherical,
            Shape::Polygon(Polygon::full()),
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        );
        let candidates = source.candidate_bounds().unwrap();
        assert!(matches!(candidates[0].bounds, CoverageBounds::Unknown));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical source queries")]
    fn spherical_seam_and_pole_candidates_never_exclude_actual_support() {
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        for text in [
            "POLYGON((179 10,-179 10,-179 11,179 11,179 10))",
            "POLYGON((-135 80,-45 80,45 80,135 80,-135 80))",
        ] {
            let source = prepare(
                GeometryModel::Spherical,
                crate::io::parse_wkt(text).unwrap(),
                target.clone(),
            );
            assert!(matches!(
                source.candidate_bounds().unwrap()[0].bounds,
                CoverageBounds::Unknown
            ));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source/CRS queries")]
    fn unavailable_forward_range_keeps_the_original_candidate() {
        let source = prepare(
            GeometryModel::Chart,
            crate::io::parse_wkt("POLYGON((120 10,130 10,130 20,120 20,120 10))").unwrap(),
            Space::planar(Frame::Crs(
                "+proj=gnom +datum=WGS84 +lat_0=0 +lon_0=0 +units=m +type=crs".into(),
            )),
        );
        let candidates = source.candidate_bounds().unwrap();
        assert!(matches!(candidates[0].bounds, CoverageBounds::Unknown));
    }
}
