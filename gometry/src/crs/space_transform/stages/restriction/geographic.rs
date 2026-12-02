//! Common geographic target banks from complete, authentically observed pieces.
//!
//! Native directional paths own domain and mutual injectivity. Complete image
//! envelopes separately establish one target sheet and an actually excluded pole;
//! no discarded source-hull point is made a domain prerequisite.

use super::super::StageProgram;
use super::super::linear::source_box_input;
use super::super::path::interval_box_hull;
use super::super::ranges::finite_xy;
use crate::crs::{CoordinateObservation, SelectionPolicyReceipt, SpaceCoordinateRequest};
use crate::error::{ErrorKind, Result};
use crate::geographic::{GeodeticPole, GeographicFrame};
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, Point, TopologyDomain};

#[cfg(test)]
mod tests;

/// Complete pieces in one common geographic map with an excluded physical site.
///
/// This admits neither source membership, original fields nor target publication.
/// Ordinary proofs retain one injective longitude interval; polar inverse proofs can
/// include their represented pole and longitude cut using the physical quotient.
pub(crate) struct CoordinateGeographicBoxRegularity<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
    reversed: bool,
    images: Vec<[Interval; 2]>,
    excluded: Point,
}

impl CoordinateGeographicBoxRegularity<'_, '_> {
    fn check(&self) -> Result<()> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(())
    }

    /// Common geometric native-XY reversal, before source/target frame orientation.
    pub(crate) fn reversed(&self) -> Result<bool> {
        self.check()?;
        Ok(self.reversed)
    }

    /// Complete finite-success envelopes in piece order, not necessarily one
    /// injective longitude chart.
    pub(crate) fn images(&self) -> Result<&[[Interval; 2]]> {
        self.check()?;
        Ok(&self.images)
    }

    /// A target physical site absent from every complete supplied image.
    pub(crate) fn excluded_target_site(&self) -> Result<Point> {
        self.check()?;
        Ok(self.excluded)
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Qualify complete observed pieces on one common geographic image bank.
    ///
    /// Each observation must come from this same held request. Its actual native
    /// centers may tighten a family image, but do not prove domain, membership or
    /// common injectivity. Those remain directional family laws. Empty input and
    /// unavailable laws return `None`, including after a receipt recheck.
    pub(crate) fn coordinate_geographic_boxes_regularity<'observed, 'probe>(
        &self,
        pieces: impl Clone
        + IntoIterator<Item = (Bounds, &'probe CoordinateObservation<'observed, 'request>)>,
    ) -> Result<Option<crate::crs::CoordinateGeographicBoxRegularity<'_, 'request>>>
    where
        'request: 'observed,
        'observed: 'probe,
    {
        self.geographic_boxes_regularity(pieces, false)
    }

    /// Prove one common longitude-equivariant map on a native Chart source.
    ///
    /// Unlike an ordinary bank proof this is valid for the source's identified
    /// seam ports. The caller supplies complete covers in their execution
    /// spellings; neither endpoint agreement nor equal rounded periods suffice.
    pub(crate) fn coordinate_chart_quotient_regularity<'observed, 'probe>(
        &self,
        pieces: impl Clone
        + IntoIterator<Item = (Bounds, &'probe CoordinateObservation<'observed, 'request>)>,
    ) -> Result<Option<CoordinateGeographicBoxRegularity<'_, 'request>>>
    where
        'request: 'observed,
        'observed: 'probe,
    {
        if !matches!((self.source_domain(), self.target_domain()),
            (TopologyDomain::Chart(source), TopologyDomain::Chart(target))
                if source.longitude() == target.longitude()
                    && matches!(source.longitude().unit().recognized_period(), Some(360.0 | 400.0)))
        {
            return Ok(None);
        }
        self.geographic_boxes_regularity(pieces, true)
    }

    fn geographic_boxes_regularity<'observed, 'probe>(
        &self,
        pieces: impl Clone
        + IntoIterator<Item = (Bounds, &'probe CoordinateObservation<'observed, 'request>)>,
        quotient: bool,
    ) -> Result<Option<CoordinateGeographicBoxRegularity<'_, 'request>>>
    where
        'request: 'observed,
        'observed: 'probe,
    {
        let program = StageProgram::capture(self)?;
        let result = (|| {
            let frame = match self.target_domain() {
                TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
                TopologyDomain::Cartesian => return Ok(None),
            };
            let count = pieces.clone().into_iter().size_hint().0;
            let mut images = Vec::with_capacity(count);
            if self.is_coordinate_identity() {
                if quotient {
                    return Ok(None);
                }
                // Identity has no native occurrence walk. Its literal XY
                // image still needs a single ordinary quotient bank; do not
                // route it through native-program capture and lose the law.
                for (bounds, observation) in pieces {
                    if !observation.check_request(self)?
                        || !frame.bounds_certify_ordinary_support(bounds)
                    {
                        return Ok(None);
                    }
                    images.push([
                        Interval::from_bounds(bounds.minx(), bounds.maxx()),
                        Interval::from_bounds(bounds.miny(), bounds.maxy()),
                    ]);
                }
                let Some(excluded) = excluded_pole(frame, &images) else {
                    return Ok(None);
                };
                return Ok(Some(CoordinateGeographicBoxRegularity {
                    request: self,
                    receipt: program.receipt,
                    reversed: false,
                    images,
                    excluded,
                }));
            }
            if self.in_core_operation().is_some() {
                if quotient {
                    return Ok(None);
                }
                let mut sources = Vec::with_capacity(count);
                for (bounds, observation) in pieces.clone() {
                    if !observation.check_request(self)? {
                        return Ok(None);
                    }
                    let Some(image) = self.local_box_image(bounds) else {
                        return Ok(None);
                    };
                    if !image.domain_admitted {
                        return Ok(None);
                    }
                    sources.push(bounds);
                    images.push(image.xy);
                }
                let Some(reversed) = self.local_boxes_regularity(&sources) else {
                    return Ok(None);
                };
                let excluded = self
                    .polar_inverse_reference()
                    .map(|(pole, _)| Point::new_raw_xy(0.0, frame.native_latitude_pole(pole)))
                    .or_else(|| excluded_pole(frame, &images));
                let Some(excluded) = excluded else {
                    return Ok(None);
                };
                return Ok(Some(CoordinateGeographicBoxRegularity {
                    request: self,
                    receipt: program.receipt,
                    reversed,
                    images,
                    excluded,
                }));
            }
            let mut periodic = quotient;
            let mut lift: Option<super::super::affine::ExactAffine> = None;
            let paths = pieces.into_iter().map(|(bounds, observation)| {
                if !observation.check_request(self)? {
                    return Ok(None);
                }
                if ![bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                    .into_iter()
                    .all(f64::is_finite)
                    || bounds.minx() > bounds.maxx()
                    || bounds.miny() > bounds.maxy()
                {
                    return Ok(None);
                }
                if !self
                    .source_coordinate_sheet()
                    .keeps_longitude_endpoints([bounds.minx(), bounds.maxx()])?
                {
                    return Ok(None);
                }
                let product = super::super::linear::NativeInputProduct::new([
                    bounds.minx(),
                    bounds.miny(),
                    bounds.maxx(),
                    bounds.maxy(),
                ]);
                let path = program.observed_product_path(product, observation)?;
                let path = match path {
                    Some(path) => Some(path),
                    None => {
                        program.directional_path(source_box_input(bounds), Some(observation))?
                    },
                };
                let Some(path) = path else {
                    return Ok(None);
                };
                let Some(super::super::path::DirectionalImage {
                    bounds: image,
                    domain_admitted: true,
                    ..
                }) = path.image()?
                else {
                    return Ok(None);
                };
                // The directional law owns any genuine ancillary dependency.
                // Unprovided Z/time may remain unbounded on an ordinary XY map.
                if !finite_xy(image) {
                    return Ok(None);
                }
                if periodic {
                    periodic = if let Some(model) = path.exact_periodic_model()? {
                        if let Some(lift) = &lift {
                            lift.same_xy_map(model)?
                        } else {
                            lift = Some(model.clone());
                            true
                        }
                    } else {
                        false
                    };
                }
                images.push([image[0], image[1]]);
                Ok(Some(path))
            });
            let Some(reversed) = program.common_path_regularity(paths)? else {
                return Ok(None);
            };
            let excluded = if quotient {
                (periodic
                    && lift.is_some()
                    && images.iter().all(|image| {
                        image[1].lower() > -frame.pole() && image[1].upper() < frame.pole()
                    }))
                .then(|| Point::new_raw_xy(0.0, frame.native_latitude_pole(GeodeticPole::North)))
            } else {
                program
                    .polar_physical_law()?
                    .filter(|law| law.direction < 0)
                    .map(|law| Point::new_raw_xy(0.0, frame.native_latitude_pole(law.excluded)))
                    .or_else(|| excluded_pole(frame, &images))
            };
            let Some(excluded) = excluded else {
                return Ok(None);
            };
            Ok(Some(CoordinateGeographicBoxRegularity {
                request: self,
                receipt: program.receipt,
                reversed,
                images,
                excluded,
            }))
        })();
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

/// One nonpolar target interval shorter than a period embeds in the quotient.
/// Closed cut spellings are valid, but two complete opposite banks are not.
fn excluded_pole(frame: GeographicFrame, images: &[[Interval; 2]]) -> Option<Point> {
    let (first, rest) = images.split_first()?;
    let hull = rest.iter().copied().fold(*first, interval_box_hull);
    (hull
        .iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
        && Interval::exact(hull[0].upper())
            .sub(Interval::exact(hull[0].lower()))
            .upper()
            < frame.longitude().period()
        && hull[1].lower() > -frame.pole()
        && hull[1].upper() < frame.pole())
    .then(|| Point::new_raw_xy(0.0, frame.native_latitude_pole(GeodeticPole::North)))
}
