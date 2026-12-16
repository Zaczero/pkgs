//! Physical domains of the actual planar inverse, before a drawing is opened.
//!
//! The same directional walk that admits a whole sheet lends its meridian
//! partition. Never recapture a native program for each source segment.

use super::super::affine::ExactAffine;
use super::super::{linear, projection_range};
use super::{
    AngularSurface, Bounds, ErrorKind, GeodeticPole, GeographicFrame, Interval, LinearRun,
    NATIVE_LONGITUDE_LIMIT, NativePrograms, Projection, Result, SpaceCoordinateRequest, StageEvent,
    StageProgram, angular_walk, frame_reversed, mercator, plane_walk, projection_events,
};
use crate::crs::in_core::TmercDirectionalTerms;
use crate::crs::in_core::bounds::transverse;
use crate::geometry::Point;

/// Topology of one admitted planar support on the target physical surface.
#[derive(Clone, Copy)]
pub(crate) enum InverseDomain {
    Polar {
        excluded: GeodeticPole,
        origin: Point,
    },
    Mercator {
        quarter: f64,
    },
    Regional {
        reversed: bool,
    },
}

pub(in crate::crs::space_transform) struct InverseSurface {
    pub(in crate::crs::space_transform) domain: InverseDomain,
    meridians: Meridians,
}

enum Meridians {
    Rays,
    Periodic,
    FixedTransverse,
    NativeTransverse(Box<(ExactAffine, TmercDirectionalTerms)>),
}

impl InverseSurface {
    const fn polar((excluded, origin): (GeodeticPole, Point)) -> Self {
        Self {
            domain: InverseDomain::Polar { excluded, origin },
            meridians: Meridians::Rays,
        }
    }

    const fn mercator(quarter: f64) -> Self {
        Self {
            domain: InverseDomain::Mercator { quarter },
            meridians: Meridians::Periodic,
        }
    }

    /// Partition into monotone arcs shorter than half a turn. A straight
    /// polar span sweeps less than π once poles have their incident ports.
    /// A transverse sheet has positive cos(northing) throughout, hence total
    /// longitude range below π; only reversals require additional samples.
    pub(in crate::crs::space_transform) fn partitions(
        &self,
        request: &SpaceCoordinateRequest<'_>,
        source: impl FnOnce() -> Result<[Point; 2]>,
    ) -> Result<Vec<f64>> {
        Ok(match &self.meridians {
            Meridians::Rays => Vec::new(),
            Meridians::Periodic => vec![0.25, 0.5, 0.75],
            Meridians::FixedTransverse => request
                .prepared_fixed()
                .expect("fixed inverse")
                .inverse_longitude_turns(source()?),
            Meridians::NativeTransverse(held) => {
                let (prefix, terms) = &**held;
                let mut endpoints = [[Interval::exact(0.0); 2]; 2];
                for (point, out) in source()?.into_iter().zip(&mut endpoints) {
                    for (axis, ordinate) in out.iter_mut().enumerate() {
                        let coordinate = prefix
                            .coordinate(axis, [Some(point.x), Some(point.y), None, None])?
                            .expect("admitted horizontal prefix");
                        let (lo, hi) = coordinate.outward_bounds()?;
                        *ordinate = Interval::from_bounds(lo, hi);
                    }
                }
                transverse::longitude_turns(terms, endpoints)
            },
        })
    }
}

impl SpaceCoordinateRequest<'_> {
    /// The geometric sheet is independent of literal XY continuity. Original
    /// field execution and target publication still belong to this request.
    pub(in crate::crs::space_transform) fn inverse_surface(
        &self,
        source: Bounds,
    ) -> Result<Option<InverseSurface>> {
        let Some(target) = self.target_geographic_frame() else {
            return Ok(None);
        };
        if self.source_geographic_frame().is_some() {
            return Ok(None);
        }
        if self.in_core_operation().is_some() {
            if let Some(polar) = self.polar_inverse_reference() {
                return Ok(Some(InverseSurface::polar(polar)));
            }
            if let Some(quarter) = self.fixed_mercator_quarter() {
                return Ok(
                    mercator::bounded_quarter(quarter, source)?.map(InverseSurface::mercator)
                );
            }
            return Ok(self
                .prepared_fixed()
                .and_then(|fixed| fixed.inverse_sheet(source))
                .as_ref()
                .and_then(sheet_orientation)
                .map(|reversed| InverseSurface {
                    domain: InverseDomain::Regional { reversed },
                    meridians: Meridians::FixedTransverse,
                }));
        }
        let program = StageProgram::capture(self)?;
        let result = program.inverse_surface(source, target);
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

/// Neither pole nor two representatives of the same longitude can occur
/// in a lifted image strictly inside this strip.
fn sheet_orientation(image: &projection_range::ProjectionImage) -> Option<bool> {
    let [longitude, latitude] = image.xy;
    if image.domain_admitted
        && longitude.abs_upper() < NATIVE_LONGITUDE_LIMIT
        && longitude.sub(longitude).upper() < std::f64::consts::TAU
        && latitude.abs_upper() < std::f64::consts::FRAC_PI_2
    {
        image.reversed
    } else {
        None
    }
}

impl StageProgram<'_, '_> {
    fn inverse_surface(
        &self,
        source: Bounds,
        target: GeographicFrame,
    ) -> Result<Option<InverseSurface>> {
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        let mut projections = projection_events(events);
        let Some((index, stage, projection)) = projections.next() else {
            return Ok(None);
        };
        if self.external_motion
            || projections.next().is_some()
            || stage.key.direction != -1
            || events.iter().any(|event| {
                event.stage.has_longitude_wrap
                    || event.stage.has_directional_omission
                    || matches!(event.phase, StageEvent::Omitted)
            })
        {
            return Ok(None);
        }
        if matches!(projection, Projection::Polar(_)) {
            return Ok(self
                .inverse_polar_origin(source)?
                .map(InverseSurface::polar));
        }
        if !matches!(projection, Projection::Mercator(_) | Projection::Tmerc(_)) {
            return Ok(None);
        }
        let input = linear::source_box_input(source);
        let (before, after) = events.split_around(index);
        let mut plane = LinearRun::new(input);
        if !plane_walk(&mut plane, before)?
            || !plane.prepare_kernel(stage)?
            || !plane.native_xy_defined()
        {
            return Ok(None);
        }
        let Some(phase) = plane.into_affine() else {
            return Ok(None);
        };
        // The meridian sampler has only the original XY endpoints. Admit
        // exactly those prefixes whose horizontal rows need no Z or time.
        let Some(prefix) = phase.relation.xy_reversed()? else {
            return Ok(None);
        };
        let Some(image) = projection_range::image(stage, phase.bounds, None, None) else {
            return Ok(None);
        };
        let [longitude, latitude] = image.xy;
        if !image.domain_admitted || longitude.abs_upper() >= NATIVE_LONGITUDE_LIMIT {
            return Ok(None);
        }
        let mut angular = AngularSurface::radians();
        angular.axes[0].bounds = longitude;
        angular.axes[1].bounds = latitude;
        if !angular_walk(&mut angular, after)?
            || angular.latitude_reversed.is_none()
            || !angular.finishes(target)
            || !self
                .directional_path(input, None)?
                .is_some_and(|path| path.ordinary_success())
        {
            return Ok(None);
        }
        if let Projection::Mercator(math) = projection
            && !prefix
            && phase.native_axis_separable
            && image.reversed == Some(false)
            && target.orientation().longitude_east()
            && target.orientation().latitude_north()
            && !angular.reversed
            && angular.latitude_reversed == Some(false)
            && angular.axes[1].bounds.abs_upper() < target.pole()
            && let Some(quarter) = mercator::quarter_turn(&phase, math.scale(), source)?
        {
            return Ok(Some(InverseSurface::mercator(quarter)));
        }
        let Some(reversed) = sheet_orientation(&image) else {
            return Ok(None);
        };
        let reversed = prefix ^ reversed ^ angular.reversed ^ frame_reversed(target);
        let meridians = if let Projection::Tmerc(terms) = projection {
            Meridians::NativeTransverse(Box::new((phase.relation, *terms)))
        } else {
            Meridians::Periodic
        };
        Ok(Some(InverseSurface {
            domain: InverseDomain::Regional { reversed },
            meridians,
        }))
    }
}
