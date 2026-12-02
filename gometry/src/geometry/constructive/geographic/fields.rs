//! Borrowed original-record authority for selected-metric offset walks.
//!
//! Forward normal stations and carried corners name real original edges and
//! vertices. Model-coincident record runs preserve their actual occurrence weights;
//! sampled construction points never become original records.

use super::curves::OffsetStation;
use crate::error::Result;
use crate::geometry::ordinates::{RootCatalog, RootId, RootRequest, RootSourceData};
use crate::geometry::proximity::same_position;
use crate::geometry::{CoordSeq, Coordinates as _, ExactRational, TopologyDomain};
use crate::work::Unmetered;

/// One nonconstant original edge's path recipient and stored segment ordinal.
#[derive(Clone, Copy)]
pub(super) struct Source {
    pub(super) owner: usize,
    pub(super) segment: usize,
}

/// Field roots borrowing one admitted original path in its actual model.
pub(super) struct OriginalPath<'path> {
    pub(super) path: &'path CoordSeq,
    pub(super) domain: TopologyDomain,
}

impl OriginalPath<'_> {
    /// Resolve a primitive-issued forward correspondence against real input records.
    pub(super) fn append_station(
        &self,
        origins: &[Source],
        station: OffsetStation,
        requests: &mut Vec<RootRequest>,
    ) -> Result<()> {
        #[expect(
            clippy::indexing_slicing,
            reason = "normal and corner stations name the issuing program's original source roster"
        )]
        let segment = |source: usize| origins[source].segment;
        match station {
            OffsetStation::Normal { source, parameter } => {
                self.append_retained_fraction(segment(source), parameter, requests)
            },
            OffsetStation::Corner(corner) => {
                self.append_vertex_group(segment(corner.sources[0]).wrapping_add(1), requests)
            },
        }
    }

    /// Carry a forward source station without narrowing its original fraction.
    pub(super) fn append_retained_fraction(
        &self,
        segment: usize,
        parameter: ExactRational,
        requests: &mut Vec<RootRequest>,
    ) -> Result<()> {
        if parameter.is_zero() {
            self.append_vertex_group(segment, requests)
        } else if parameter.try_cmp(&ExactRational::one())?.is_eq() {
            self.append_vertex_group(segment.wrapping_add(1), requests)
        } else {
            requests.push(RootRequest::new_with_work(
                RootId::try_from(segment)?,
                parameter,
                &mut Unmetered,
            )?);
            Ok(())
        }
    }

    /// Carry every actual record in one physical vertex run.
    ///
    /// Literal edge endpoints name input records, not averaged synthetic originals.
    /// The root resolver deduplicates their identities across curve subdivisions
    /// and gives original vertex images priority over same-edge generated samples.
    pub(super) fn append_vertex_group(
        &self,
        vertex: usize,
        requests: &mut Vec<RootRequest>,
    ) -> Result<()> {
        let point = self.path.nth_coord(vertex);
        let matches = |index| same_position(self.domain, point, self.path.nth_coord(index));
        let mut lower = vertex;
        while lower > 0 && matches(lower.wrapping_sub(1)) {
            lower = lower.wrapping_sub(1);
        }
        let mut upper = vertex.wrapping_add(1);
        while upper < self.path.len() && matches(upper) {
            upper = upper.wrapping_add(1);
        }
        let mut append = |range: std::ops::Range<usize>| -> Result<()> {
            requests.reserve(range.len());
            for index in range {
                let end = index.wrapping_add(1) == self.path.len();
                let edge = if end { index.wrapping_sub(1) } else { index };
                requests.push(RootRequest::new_with_work(
                    RootId::try_from(edge)?,
                    if end {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    },
                    &mut Unmetered,
                )?);
            }
            Ok(())
        };
        append(lower..upper)?;
        // A closed path's first/last runs share the same physical corner, while
        // their literal records (including different Z/M) remain distinct.
        if lower == 0 && upper < self.path.len() {
            let mut tail = self.path.len();
            while tail > upper && matches(tail.wrapping_sub(1)) {
                tail = tail.wrapping_sub(1);
            }
            append(tail..self.path.len())?;
        } else if upper == self.path.len() && lower > 0 {
            let mut head = 0;
            while head < lower && matches(head) {
                head = head.wrapping_add(1);
            }
            append(0..head)?;
        }
        Ok(())
    }
}

impl RootCatalog for OriginalPath<'_> {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        let index = root.index();
        (index < self.path.len().wrapping_sub(1)).then(|| {
            let points = [
                self.path.nth_coord(index),
                self.path.nth_coord(index.wrapping_add(1)),
            ];
            match &self.domain {
                TopologyDomain::Cartesian => RootSourceData::PlanarEdge(points),
                TopologyDomain::Chart(frame) => RootSourceData::ChartEdge {
                    frame,
                    points,
                    longitude: None,
                },
                TopologyDomain::Spherical(frame) => RootSourceData::SphericalEdge { frame, points },
            }
        })
    }

    fn source_record(&self, _root: RootId) -> usize {
        0
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        root.index().wrapping_add(usize::from(end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geometry::ordinates::{RequestRowInput, resolve_request_rows};
    use crate::geometry::{CoordinateAxes, MOrdinate, Point, ZOrdinate};

    #[test]
    fn literal_forward_station_uses_the_original_coordinate_fraction() {
        let path = CoordSeq::try_from_points(&[
            Point::new_raw_axes(190.0, 50.0, ZOrdinate(Some(10.0)), MOrdinate(Some(7.0))),
            Point::new_raw_axes(210.0, 60.0, ZOrdinate(Some(90.0)), MOrdinate(Some(7.0))),
        ])
        .unwrap();
        let catalog = OriginalPath {
            path: &path,
            domain: TopologyDomain::Cartesian,
        };
        let mut requests = Vec::new();
        catalog
            .append_retained_fraction(0, ExactRational::from_f64(0.25), &mut requests)
            .unwrap();
        let fields = resolve_request_rows::<GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests,
            }],
            &catalog,
            None,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(fields[0].z_value(), Some(30.0));
        assert_eq!(fields[0].m_value(), Some(7.0));
    }

    #[test]
    fn literal_corner_does_not_merge_distinct_longitude_sheets() {
        let path = CoordSeq::try_from_points(&[
            Point::new_raw_axes(-30.0, 0.0, ZOrdinate(Some(0.0)), MOrdinate(Some(0.0))),
            Point::new_raw_axes(0.0, 0.0, ZOrdinate(Some(6.0)), MOrdinate(Some(12.0))),
            Point::new_raw_axes(360.0, 0.0, ZOrdinate(Some(18.0)), MOrdinate(Some(12.0))),
            Point::new_raw_axes(0.0, 30.0, ZOrdinate(Some(30.0)), MOrdinate(Some(24.0))),
        ])
        .unwrap();
        let catalog = OriginalPath {
            path: &path,
            domain: TopologyDomain::Cartesian,
        };
        let mut requests = Vec::new();
        catalog.append_vertex_group(1, &mut requests).unwrap();
        let fields = resolve_request_rows::<GeodesicMetric, _>(
            &[RequestRowInput {
                axes: CoordinateAxes::XYZM,
                requests,
            }],
            &catalog,
            None,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(fields[0].z_value(), Some(6.0));
        assert_eq!(fields[0].m_value(), Some(12.0));
    }
}
