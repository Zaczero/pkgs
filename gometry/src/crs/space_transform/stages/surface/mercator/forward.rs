//! Open the longitude sheet of one shifted, wrapping native Mercator.

use super::super::{
    AngularSurface, ErrorKind, GeographicFrame, Interval, LinearRun, NativePrograms, OVER,
    Projection, RADIANS, Result, SKIP_FINALIZE, SKIP_PREPARE, SpaceCoordinateRequest, StageEvent,
    StageProgram, TopologyDomain, angular_walk, plane_walk, projection_events,
};
use crate::crs::space_transform::request::MercatorCut;

impl SpaceCoordinateRequest<'_> {
    /// A cut of this fixed executor, not a reconstruction from the target CRS.
    pub(in crate::crs::space_transform) fn forward_mercator_cut(
        &self,
        shape: &crate::geometry::Shape,
    ) -> Result<Option<MercatorCut>> {
        let (TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame)) =
            self.source_domain()
        else {
            return Ok(None);
        };
        if self.in_core_operation().is_some()
            || !matches!(self.target_domain(), TopologyDomain::Cartesian)
            || self.target_geographic_frame().is_some()
            || self.is_coordinate_identity()
        {
            return Ok(None);
        }
        let program = StageProgram::capture(self)?;
        let cut = program.shifted_mercator(frame, shape)?;
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(cut)
    }
}

impl StageProgram<'_, '_> {
    fn shifted_mercator(
        &self,
        frame: GeographicFrame,
        shape: &crate::geometry::Shape,
    ) -> Result<Option<MercatorCut>> {
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        let mut projections = projection_events(events);
        let Some((index, stage, Projection::Mercator(math))) = projections.next() else {
            return Ok(None);
        };
        if stage.key.direction <= 0
            || stage.flags & (OVER | SKIP_PREPARE) != 0
            || projections.next().is_some()
            || self.external_motion
            || !events.first().is_some_and(|root| {
                root.stage.invocation.is_some_and(|context| {
                    !context.requires_input_time
                        || context.coordinate_epoch.or(self.source_epoch).is_some()
                })
            })
            || events.iter().any(|event| {
                event.stage.has_longitude_wrap
                    || event.stage.has_directional_omission
                    || matches!(event.phase, StageEvent::Omitted)
            })
        {
            return Ok(None);
        }
        let offset = stage.frame.central_meridian + stage.frame.prime_meridian;
        if offset == 0.0 || !offset.is_finite() || offset.abs() > std::f64::consts::PI {
            return Ok(None);
        }
        let (before, after) = events.split_around(index);
        // A prefix that translates the geographical meridian needs its own
        // pullback. This law covers unit and axis changes into east/north.
        let mut angular = AngularSurface::new(frame);
        // A pipeline can repeat its child's longitude parameters even when
        // its own preparation and finalization are both skipped. Only an
        // executed angular shift changes the projection's source meridian.
        if before.iter().any(|event| {
            let prefix = event.stage;
            let translates = match event.phase {
                StageEvent::Kernel => {
                    prefix.key.direction > 0
                        && prefix.flags & SKIP_PREPARE == 0
                        && prefix.units[0] == RADIANS
                },
                StageEvent::KernelOutput => {
                    prefix.key.direction < 0
                        && prefix.flags & SKIP_FINALIZE == 0
                        && prefix.units[1] == RADIANS
                },
                StageEvent::Enter
                | StageEvent::Leave
                | StageEvent::Omitted
                | StageEvent::LookupEnter
                | StageEvent::LookupLeave => false,
            };
            translates
                && (prefix.frame.central_meridian != 0.0 || prefix.frame.prime_meridian != 0.0)
        }) || !angular_walk(&mut angular, before)?
            || !angular.prepare(stage)
            || !angular.radian_axes()
            || angular.reversed != super::super::frame_reversed(frame)
            || angular.latitude_reversed != Some(!frame.orientation().latitude_north())
        {
            return Ok(None);
        }
        // Carry both limiting callback values through the actual finalization,
        // including false easting, projected units and any affine suffix.
        let limit = math.scale() * std::f64::consts::PI;
        let mut plane = LinearRun::new([
            Interval::from_bounds(-limit, limit),
            Interval::exact(0.0),
            Interval::exact(0.0),
            Interval::exact(0.0),
        ]);
        if !plane_walk(&mut plane, after)? || plane.geometric_reversed() != Some(false) {
            return Ok(None);
        }
        let Some(phase) = plane.into_affine() else {
            return Ok(None);
        };
        if !phase.native_xy_defined || !phase.native_axis_separable {
            return Ok(None);
        }
        let mut banks = [0.0; 2];
        for (x, bank) in [-limit, limit].into_iter().zip(&mut banks) {
            let Some(value) = phase.relation.coordinate(0, [Some(x), None, None, None])? else {
                return Ok(None);
            };
            *bank = value.round()?;
        }
        let [west, east] = banks;
        if west >= east {
            return Ok(None);
        }
        let center = frame.longitude().degrees_to_native(offset.to_degrees())
            * frame.longitude_orientation_sign();
        // Limits are indexed by increasing original X, not by physical east.
        if !frame.orientation().longitude_east() {
            banks.reverse();
        }
        let seam = center - frame.longitude().half_period().copysign(center);
        let slack = super::super::super::affine::longitude::NATIVE_LONGITUDE_SLACK
            / frame.longitude().radians_per_unit();
        Ok(Some(MercatorCut::new(frame, seam, slack, banks, shape)))
    }
}
