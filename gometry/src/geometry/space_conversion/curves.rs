//! Original-curve domain admission and target coordinate-port identity.
//!
//! The shared selected-source controller owns construction and refinement.
//! These rules distinguish physical sites from incident Chart pole ports.

use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::{GeodeticPole, QuotientVertex};
use crate::geometry::{Point, SourceCurve, TopologyDomain, same_point};

/// Admit known singular source poles independently of positional sampling.
///
/// A non-dyadic interior pole must remain visible when no optional output slots
/// remain. The selected executor supplies the exclusion; the original curve
/// supplies the contact, before native image preparation.
pub(super) fn admit_fixed_pole_domain(
    curve: &SourceCurve<'_, '_, GeodesicMetric>,
    domain: TopologyDomain,
    both: bool,
    excluded: Option<GeodeticPole>,
) -> Result<()> {
    let frame = match domain {
        TopologyDomain::Cartesian => return Ok(()),
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
    };
    if !both && excluded.is_none() {
        return Ok(());
    }
    for latitude in curve.geographic_pole_latitudes()?.into_iter().flatten() {
        let outside = if both {
            latitude.abs().to_bits() == frame.pole().to_bits()
        } else {
            latitude.to_bits()
                == frame
                    .native_latitude_pole(excluded.expect("one fixed excluded pole"))
                    .to_bits()
        };
        if outside {
            return Err(crate::geometry::GeometryErrorKind::projection_domain(
                "to_space source curve reaches a pole outside the selected projection's domain",
            ));
        }
    }
    Ok(())
}

/// Coincident Chart poles retain distinct incident longitude ports.
pub(super) fn separate_chart_ports(domain: TopologyDomain, left: Point, right: Point) -> bool {
    let TopologyDomain::Chart(frame) = domain else {
        return false;
    };
    matches!(
        frame.quotient_vertex(left.x, left.y),
        QuotientVertex::ChartPole(_)
    ) && !same_point(left, right)
}

/// Physical output identity follows the target model, without a positional epsilon.
pub(super) fn same_site(domain: TopologyDomain, left: Point, right: Point) -> bool {
    match domain {
        TopologyDomain::Cartesian => same_point(left, right),
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
            frame.quotient_vertex(left.x, left.y) == frame.quotient_vertex(right.x, right.y)
        },
    }
}
