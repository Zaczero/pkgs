//! Original-curve contacts with geographic poles, before optional sampling.
//!
//! Stored endpoint admission and genuine half-turn minor arcs determine these
//! contacts. A near-half-turn endpoint difference does not invent a pole.

use super::{SourceCurve, SourceCurveGeometry};
use crate::error::Result;
use crate::geographic::{ChartStep, EdgeDirection, Latitude};
use crate::geometry::{ChartMetric, GeometryErrorKind};

impl<M: ChartMetric> SourceCurve<'_, '_, M> {
    /// Native source latitudes of every pole reached by this original curve.
    ///
    /// Chart latitude is affine and can reach a pole only at an endpoint, or
    /// along a constant-pole edge. A nonconstant minor arc can additionally
    /// cross one pole when its longitudes have a genuine half-turn relation.
    /// This supplies domain contacts, not original-parameter inverse accuracy.
    pub(crate) fn geographic_pole_latitudes(&self) -> Result<[Option<f64>; 2]> {
        let frame = match &self.curve {
            SourceCurveGeometry::Chart(edge) => edge.frame(),
            SourceCurveGeometry::Spherical { frame, .. } => *frame,
            SourceCurveGeometry::Point | SourceCurveGeometry::Planar => return Ok([None; 2]),
        };
        let [start, end] = self.source;
        let latitudes = [start, end].map(|point| Latitude::from_admitted(frame, point.y).get());
        let poles = latitudes.map(|latitude| {
            (latitude.abs().to_bits() == frame.pole().to_bits()).then_some(latitude)
        });
        if poles.into_iter().any(|pole| pole.is_some())
            || !matches!(self.curve, SourceCurveGeometry::Spherical {
                arc: Some(_),
                ..
            })
        {
            return Ok(poles);
        }
        let step = frame
            .longitude()
            .chart_step(start.x, end.x)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        if matches!(step, ChartStep::Shortest(EdgeDirection::HalfTurn(_))) {
            // Only the sign matters; same-sign overflow preserves it. The
            // zero-sum half-turn would be antipodal and was rejected at ingress.
            Ok([
                Some(frame.pole().copysign(latitudes[0] + latitudes[1])),
                None,
            ])
        } else {
            Ok([None; 2])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{Point, SourceArcContext, TopologyDomain};

    #[test]
    fn near_half_turn_does_not_invent_an_interior_pole() {
        let frame = GeographicFrame::crs84();
        for longitude in [(-150.0_f64).next_down(), (-150.0_f64).next_up()] {
            let curve = SourceCurve::<GeodesicMetric>::new(
                [
                    Point::new_raw_xy(30.0, 70.0),
                    Point::new_raw_xy(longitude, 80.0),
                ],
                SourceArcContext::new(TopologyDomain::Spherical(frame), None),
            )
            .unwrap();
            assert_eq!(curve.geographic_pole_latitudes().unwrap(), [None; 2]);
        }
        let curve = SourceCurve::<GeodesicMetric>::new(
            [
                Point::new_raw_xy(30.0, 70.0),
                Point::new_raw_xy(-150.0, 80.0),
            ],
            SourceArcContext::new(TopologyDomain::Spherical(frame), None),
        )
        .unwrap();
        assert_eq!(curve.geographic_pole_latitudes().unwrap(), [
            Some(90.0),
            None
        ]);
    }
}
