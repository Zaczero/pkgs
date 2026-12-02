//! Complete held affine relations and exact source conditioning.
//!
//! Preparation reuses the actual stage program's affine owner. Pure construction
//! images do not admit records: authentic inputs still execute the held native
//! operation. Conditioning and Chart qualification never select another executor.

use super::affine::ExactAffine;
use super::linear::source_box_input;
use super::{Backend, Kernel, Projection, StageProgram};
use crate::crs::{SelectionPolicyReceipt, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::{Bounds, ExactRational, MOrdinate, Point, TopologyDomain, ZOrdinate};

#[cfg(test)]
mod chart_tests;

/// A whole fixed-affine relation borrowed from one held coordinate request.
///
/// Its source box qualifies preparation and coordinate-sheet decisions. The
/// relation supplies geometric construction coordinates, not bitwise equivalence
/// to separately rounded native steps, nonsingularity, or a domain/field
/// certificate. Keep the enclosing request's final reader guard after all
/// dependent XY and Z work.
pub(crate) struct FixedCoordinateAffine<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
    source_bounds: Bounds,
    relation: ExactAffine,
}

/// A nonsingular whole affine XY map between two ordinary Chart sheets.
///
/// Both the exact geometric image and the complete native affine range stay
/// within their declared nonpolar, unaliased frames on the supplied source box.
/// Directed source segments therefore retain their affine parameter and the
/// reported XY orientation. This is not bitwise native interpolation, original
/// endpoint/field admission, or a selected-region side decision. Native records
/// and fields still execute this same request, whose final guard remains required.
pub(crate) struct CoordinateChartAffine<'map, 'request> {
    coordinates: FixedCoordinateAffine<'map, 'request>,
    inverse: ExactAffine,
    source_frame: GeographicFrame,
    target_frame: GeographicFrame,
    reversed: bool,
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Prepare exact source conditioning for an entire supported affine map.
    ///
    /// The box is in actual source coordinates, not target coordinates or an
    /// inferred preimage. Only Cartesian source and target models participate.
    /// Unavailable inspection, nonlinear/local kernels, adaptive selection and
    /// unresolved sheets return `None`; ordinary execution is unaffected.
    ///
    /// # Errors
    ///
    /// Returns native inspection, coordinate-sheet or selection-policy errors.
    pub(crate) fn fixed_affine_coordinates(
        &self,
        source: Bounds,
    ) -> Result<Option<crate::crs::FixedCoordinateAffine<'_, 'request>>> {
        if !matches!(self.target_domain(), TopologyDomain::Cartesian)
            || !matches!(self.source_domain(), TopologyDomain::Cartesian)
            || !finite_ordered_box(source)
        {
            return Ok(None);
        }
        let program = StageProgram::capture(self)?;
        let Some(phase) = program.whole_affine(source_box_input(source))? else {
            return Ok(None);
        };
        Ok(Some(FixedCoordinateAffine {
            request: self,
            receipt: program.receipt,
            source_bounds: source,
            relation: phase.relation,
        }))
    }

    /// Lend an ordinary Chart-to-Cartesian law from this actual held request.
    /// `source` supplies the complete current support, including cut/guard inputs,
    /// and is not called for a known unavailable or nonlinear program.
    pub(crate) fn chart_to_cartesian_affine(
        &self,
        source: impl FnOnce() -> Result<Option<Bounds>>,
    ) -> Result<Option<FixedCoordinateAffine<'_, 'request>>> {
        let (TopologyDomain::Chart(frame), TopologyDomain::Cartesian) =
            (self.source_domain(), self.target_domain())
        else {
            return Ok(None);
        };
        Ok(self
            .fixed_chart_source(source, frame, None)?
            .map(|(affine, _)| affine))
    }

    /// Whether the held map literally preserves each finite Chart lift.
    /// A fixed raw noop has no angular normalization or branch dispatch;
    /// identical endpoint labels or a geometrically cancelled affine do not suffice.
    pub(crate) fn unchanged_chart_lift(&self) -> Result<bool> {
        let (TopologyDomain::Chart(source), TopologyDomain::Chart(target)) =
            (self.source_domain(), self.target_domain())
        else {
            return Ok(false);
        };
        if source != target
            || !matches!(
                self.source_coordinate_sheet(),
                crate::crs::SourceCoordinateSheet::Literal
            )
        {
            return Ok(false);
        }
        let program = StageProgram::capture(self)?;
        let unchanged = !program.external_motion
            && (matches!(&program.backend, Backend::Identity)
                || match program.native_programs() {
                    Some(super::program::NativePrograms::Fixed(events)) => {
                        events.first().is_some_and(|event| {
                            event.stage.invocation.is_some_and(|invocation| {
                                !invocation.requires_input_time
                                    || invocation
                                        .coordinate_epoch
                                        .or(program.source_epoch)
                                        .is_some()
                            })
                        }) && StageProgram::unchanged_xy_program(events)
                    },
                    _ => false,
                });
        if program.receipt != self.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(unchanged)
    }

    /// Qualify the complete held affine XY map on an actual original Chart box.
    ///
    /// Source and target must both be Chart models. The whole source box, its
    /// exact affine image and its native output range must fit ordinary sheets
    /// without a pole, seam or half-turn ambiguity; native preparation and
    /// finalization must retain affine ancestry. The returned relation is
    /// nonsingular and independent of unprovided Z/time. Unknown invocation
    /// obligations, adaptive or nonlinear maps and unavailable inspection return
    /// `None`, leaving the caller's existing Source route available.
    /// The caller owns complete curve containment in this box; a winding
    /// curve's endpoint hull does not establish that containment.
    /// Prepare once for that extent and reuse the loan for its directed images.
    ///
    /// No coordinate is executed to infer this law. Authentic records still use
    /// this held request and may fail their separate height/field obligations.
    /// The result cannot escape the request; its reads recheck selection policy.
    ///
    /// # Errors
    ///
    /// Propagates native inspection, exact arithmetic and selection-policy errors.
    pub(crate) fn coordinate_chart_affine(
        &self,
        source: Bounds,
    ) -> Result<Option<crate::crs::CoordinateChartAffine<'_, 'request>>> {
        let (TopologyDomain::Chart(source_frame), TopologyDomain::Chart(target_frame)) =
            (self.source_domain(), self.target_domain())
        else {
            return Ok(None);
        };
        let Some((coordinates, reversed)) =
            self.fixed_chart_source(|| Ok(Some(source)), source_frame, Some(target_frame))?
        else {
            return Ok(None);
        };
        let inverse = coordinates
            .relation
            .inverse_xy()?
            .expect("a nonsingular independent XY law has an inverse");
        coordinates.check_selection()?;
        Ok(Some(CoordinateChartAffine {
            coordinates,
            inverse,
            source_frame,
            target_frame,
            reversed,
        }))
    }

    /// Qualify the actual fixed program over one ordinary Chart input sheet.
    /// A Chart output must also stay in its ordinary target sheet under both
    /// execution and exact composition. Cartesian output has no such quotient.
    fn fixed_chart_source(
        &self,
        source: impl FnOnce() -> Result<Option<Bounds>>,
        source_frame: GeographicFrame,
        target_frame: Option<GeographicFrame>,
    ) -> Result<Option<(FixedCoordinateAffine<'_, 'request>, bool)>> {
        let program = StageProgram::capture(self)?;
        let result = (|| {
            if program.external_motion || matches!(program.backend, Backend::Local) {
                return Ok(None);
            }
            if matches!(&program.backend, Backend::Native { .. }) {
                let Some(super::program::NativePrograms::Fixed(events)) = program.native_programs()
                else {
                    return Ok(None);
                };
                let Some(root) = events.first().map(|event| event.stage) else {
                    return Ok(None);
                };
                let Some(context) = root.invocation else {
                    return Ok(None);
                };
                if context.requires_input_time
                    && context.coordinate_epoch.or(program.source_epoch).is_none()
                {
                    return Ok(None);
                }
                // Reject structurally unavailable kernels before visiting the
                // selected source. The actual box-dependent branch, direction,
                // preparation and suffix are still qualified by whole_affine.
                if events.stages_in_phase(crate::crs::StageEvent::Kernel).any(|(_, stage)| {
                    match &stage.kernel {
                        Kernel::Projection(projection) => !matches!(
                            projection.as_deref(),
                            Some(Projection::Cylindrical(profile)) if profile.affine_channels().is_some()
                        ),
                        Kernel::Cartesian | Kernel::Helmert(_) => true,
                        Kernel::Common => !matches!(stage.family, crate::crs::StageFamily::Identity | crate::crs::StageFamily::Pipeline),
                        Kernel::Affine(_) | Kernel::Axis(_) | Kernel::Units(_)
                        | Kernel::CoordinateSet(_) | Kernel::ZStack { .. } => false,
                    }
                }) {
                    return Ok(None);
                }
            }
            let Some(source) = source()? else {
                return Ok(None);
            };
            if !finite_ordered_box(source) || !source_frame.bounds_certify_ordinary_support(source)
            {
                return Ok(None);
            }
            let Some(phase) = program.whole_affine(source_box_input(source))? else {
                return Ok(None);
            };
            if !phase.native_xy_defined {
                return Ok(None);
            }
            let Some(reversed) = phase.relation.xy_reversed()? else {
                return Ok(None);
            };
            if let Some(target_frame) = target_frame {
                if !target_frame.bounds_certify_ordinary_support(Bounds::new_raw(
                    phase.bounds[0].lower(),
                    phase.bounds[1].lower(),
                    phase.bounds[0].upper(),
                    phase.bounds[1].upper(),
                )) {
                    return Ok(None);
                }
                let lower = [source.minx(), source.miny()].map(ExactRational::from_f64);
                let upper = [source.maxx(), source.maxy()].map(ExactRational::from_f64);
                let Some((image_lower, image_upper)) =
                    phase.relation.image_xy_box_exact(&lower, &upper)?
                else {
                    return Ok(None);
                };
                if !target_frame.bounds_certify_ordinary_support(Bounds::new_raw(
                    image_lower[0].outward_bounds()?.0,
                    image_lower[1].outward_bounds()?.0,
                    image_upper[0].outward_bounds()?.1,
                    image_upper[1].outward_bounds()?.1,
                )) {
                    return Ok(None);
                }
            }
            Ok(Some((
                FixedCoordinateAffine {
                    request: self,
                    receipt: program.receipt,
                    source_bounds: source,
                    relation: phase.relation,
                },
                reversed,
            )))
        })();
        if program.receipt != self.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

fn finite_ordered_box(bounds: Bounds) -> bool {
    [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
        .into_iter()
        .all(f64::is_finite)
        && bounds.minx() <= bounds.maxx()
        && bounds.miny() <= bounds.maxy()
}

impl<'map, 'request> FixedCoordinateAffine<'map, 'request> {
    /// Enclose an ordered source XY box through this prepared affine relation.
    ///
    /// Bounds remain exact in source and target units. An inverted box, a box
    /// outside the prepared source extent, or XY depending on unprovided Z/time
    /// returns `None`. No box corner is executed or admitted as an original
    /// record; the result qualifies only geometric positioning through this
    /// relation, not native rounding, domain, continuity, side or field eligibility.
    ///
    /// # Errors
    ///
    /// Returns exact-arithmetic or selection-policy errors. The enclosing held
    /// request retains its final guard after all dependent geometry and fields.
    pub(crate) fn image_xy_box_exact(
        &self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        self.check_selection()?;
        if !self.contains_source_box(lower, upper)? {
            return Ok(None);
        }
        let image = self.relation.image_xy_box_exact(lower, upper)?;
        self.check_selection()?;
        Ok(image)
    }

    fn contains_source_box(
        &self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<bool> {
        for ((lower, upper), (minimum, maximum)) in lower.iter().zip(upper).zip([
            (self.source_bounds.minx(), self.source_bounds.maxx()),
            (self.source_bounds.miny(), self.source_bounds.maxy()),
        ]) {
            if lower.try_cmp(upper)?.is_gt()
                || lower.try_cmp(&ExactRational::from_f64(minimum))?.is_lt()
                || upper.try_cmp(&ExactRational::from_f64(maximum))?.is_gt()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Invert a whole straight Chart fragment, only on this qualified source sheet.
    /// The returned orientation is from native Chart XY to Cartesian XY.
    pub(crate) fn chart_fragment_preimage(
        &self,
        target: &[[ExactRational; 2]; 2],
    ) -> Result<Option<([[ExactRational; 2]; 2], bool)>> {
        if !matches!(self.request.source_domain(), TopologyDomain::Chart(_)) {
            return Ok(None);
        }
        self.check_selection()?;
        let (Some(inverse), Some(reversed)) =
            (self.relation.inverse_xy()?, self.relation.xy_reversed()?)
        else {
            return Ok(None);
        };
        let source = |point| -> Result<_> {
            let Some((xy, _)) = inverse.image_xy_box_exact(point, point)? else {
                return Ok(None);
            };
            Ok(self.contains_source_box(&xy, &xy)?.then_some(xy))
        };
        let [a, b] = target.each_ref().map(source);
        let output = a?.zip(b?).map(|pair| (pair.into(), reversed));
        self.check_selection()?;
        Ok(output)
    }

    /// Orientation of this independently qualified exact XY relation.
    pub(crate) fn xy_reversed(&self) -> Result<Option<bool>> {
        self.check_selection()?;
        self.relation.xy_reversed()
    }

    /// Execute admitted geometry on this request, retaining its affine image.
    /// Outside the prepared extent, leave the ordinary evaluator to the caller
    /// without executing a probe. This admits neither physical Z nor fields.
    pub(crate) fn sample_geometry_exact(
        &self,
        source: &[ExactRational; 2],
    ) -> Result<Option<[ExactRational; 2]>> {
        let Some((point, _)) = self.image_xy_box_exact(source, source)? else {
            return Ok(None);
        };
        self.request
            .map_sample_xy(Point::new_raw_xy(source[0].round()?, source[1].round()?))?;
        self.check_selection()?;
        Ok(Some(point))
    }

    /// Sample constructed source XY after authentic native record admission.
    ///
    /// `Some` preserves rational source geometry through the complete affine
    /// composition. A record outside the prepared box, or one requiring an
    /// unavailable Z/time lane, returns `None` WITHOUT coordinate execution.
    /// The caller can then execute its ordinary native fallback exactly once.
    /// M is not a coordinate-operation input. Missing physical height is never
    /// invented, and geometric fractions gain no field endpoint qualification.
    ///
    /// # Errors
    ///
    /// Propagates genuine execution, exact-arithmetic and selection-policy errors.
    pub(crate) fn sample_exact(
        &self,
        source: &[ExactRational; 2],
        z: ZOrdinate,
    ) -> Result<Option<[ExactRational; 2]>> {
        self.check_selection()?;
        for (value, lower, upper) in [
            (
                &source[0],
                self.source_bounds.minx(),
                self.source_bounds.maxx(),
            ),
            (
                &source[1],
                self.source_bounds.miny(),
                self.source_bounds.maxy(),
            ),
        ] {
            if value.try_cmp(&ExactRational::from_f64(lower))?.is_lt()
                || value.try_cmp(&ExactRational::from_f64(upper))?.is_gt()
            {
                return Ok(None);
            }
        }
        let height =
            z.0.filter(|value| value.is_finite())
                .map(ExactRational::from_f64);
        let input = [Some(&source[0]), Some(&source[1]), height.as_ref(), None];
        let Some(x) = self.relation.coordinate_exact(0, input)? else {
            return Ok(None);
        };
        let Some(y) = self.relation.coordinate_exact(1, input)? else {
            return Ok(None);
        };
        let record =
            Point::new_raw_axes(source[0].round()?, source[1].round()?, z, MOrdinate(None));
        self.request.map_sample_record(record)?;
        self.check_selection()?;
        Ok(Some([x, y]))
    }

    /// Borrow the actual executor for independent original-field work.
    pub(crate) const fn coordinate_request(&self) -> &'map SpaceCoordinateRequest<'request> {
        self.request
    }

    fn check_selection(&self) -> Result<()> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(())
    }
}

impl<'map, 'request> CoordinateChartAffine<'map, 'request> {
    /// Original source frame, in the actual input coordinate units and directions.
    pub(crate) const fn source_frame(&self) -> GeographicFrame {
        self.source_frame
    }

    /// Original target frame, in the actual output coordinate units and directions.
    pub(crate) const fn target_frame(&self) -> GeographicFrame {
        self.target_frame
    }

    /// Reversal of the native-coordinate XY affine determinant.
    ///
    /// Physical normal-sphere orientation additionally depends on both frames.
    /// Selected sides and original field/endpoint receipts remain source-owned.
    pub(crate) fn reversed(&self) -> Result<bool> {
        self.coordinates.check_selection()?;
        Ok(self.reversed)
    }

    /// Exact geometric image of one constructed position inside the qualified box.
    ///
    /// This pure operation executes no record. `None` means outside that box,
    /// never empty geometry. Directed endpoints retain their input order.
    pub(crate) fn image_xy_exact(
        &self,
        source: &[ExactRational; 2],
    ) -> Result<Option<[ExactRational; 2]>> {
        Ok(self
            .coordinates
            .image_xy_box_exact(source, source)?
            .map(|(point, _)| point))
    }

    /// Exact geometric preimage within this same qualified source extent.
    ///
    /// This inverts the already captured nonsingular law, not a newly selected
    /// coordinate operation. `None` means the point has no preimage in that extent.
    /// It grants no original geometry address, sampler clock or field receipt.
    pub(crate) fn source_xy_exact(
        &self,
        target: &[ExactRational; 2],
    ) -> Result<Option<[ExactRational; 2]>> {
        self.coordinates.check_selection()?;
        let (source, _) = self
            .inverse
            .image_xy_box_exact(target, target)?
            .expect("a qualified XY inverse is independent of ancillary lanes");
        let inside = self.coordinates.contains_source_box(&source, &source)?;
        self.coordinates.check_selection()?;
        Ok(inside.then_some(source))
    }

    /// Same held request for original records, independent fields and final guards.
    pub(crate) const fn coordinate_request(&self) -> &'map SpaceCoordinateRequest<'request> {
        self.coordinates.coordinate_request()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{SpaceCoordinateTransform, TransformOptions};
    use crate::geometry::space::Space;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn fixed_native_unit_conversion_preserves_constructed_source_displacement() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=ft +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        let origin = 1e15;
        operation
            .with_request(|coordinates| {
                assert!(!coordinates.is_coordinate_identity());
                assert!(coordinates.in_core_operation().is_none());
                let affine = coordinates
                    .fixed_affine_coordinates(Bounds::new_raw(origin, 0.0, origin + 1.0, 1.0))?
                    .expect("the actual native operation is a complete unit conversion");
                assert!(std::ptr::eq(affine.coordinate_request(), coordinates));
                let fraction =
                    ExactRational::from_f64(2.0).try_quotient(&ExactRational::from_f64(3.0))?;
                let base = [ExactRational::from_f64(origin), ExactRational::one()];
                let point = [base[0].try_add(&fraction)?, base[1].clone()];
                let first = affine.sample_exact(&base, ZOrdinate(None))?.unwrap();
                let last = affine.sample_exact(&point, ZOrdinate(None))?.unwrap();
                let (minimum, maximum) = affine
                    .image_xy_box_exact(&base, &point)?
                    .expect("the exact source box is inside the prepared unit-conversion extent");
                assert_eq!(minimum, first);
                assert_eq!(maximum, last);
                let displacement_metres = last[0].try_subtract(&first[0])?.round()? * 0.3048;
                // International feet: 0.3048 metres. A few binary64 operations
                // on this small displacement need no absolute-origin allowance.
                approx::assert_abs_diff_eq!(
                    displacement_metres,
                    2.0 / 3.0,
                    epsilon = 8.0 * f64::EPSILON
                );
                let native_first = coordinates.map_sample_xy(Point::new_raw_xy(origin, 1.0))?;
                let native_last =
                    coordinates.map_sample_xy(Point::new_raw_xy(point[0].round()?, 1.0))?;
                let premature = (native_last.x - native_first.x) * 0.3048;
                assert!((premature - 2.0 / 3.0).abs() > 0.01);

                let outside = [
                    ExactRational::from_f64(f64::MAX).try_product(&ExactRational::from_f64(2.0))?,
                    ExactRational::zero(),
                ];
                assert!(
                    affine.sample_exact(&outside, ZOrdinate(None))?.is_none(),
                    "an inapplicable record is not narrowed or executed"
                );
                assert!(
                    affine.image_xy_box_exact(&outside, &outside)?.is_none(),
                    "box-image queries retain the prepared source extent",
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn a_nonlinear_native_suffix_is_not_a_whole_affine_map() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=gnom +lat_0=0 +lon_0=0 +R=6371000 +units=m +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|coordinates| {
                assert!(coordinates.in_core_operation().is_none());
                assert!(
                    coordinates
                        .fixed_affine_coordinates(Bounds::new_raw(-1.0, -1.0, 1.0, 1.0))?
                        .is_none()
                );
                let mapped = coordinates.map_sample_xy(Point::new_raw_xy(0.0, 0.0))?;
                assert_eq!([mapped.x, mapped.y], [0.0, 0.0]);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn affine_xy_still_requires_authentic_geocentric_record_height() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=geocent +ellps=WGS84 +units=m +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=geocent +ellps=WGS84 +units=km +type=crs",
        )));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|coordinates| {
                let affine = coordinates
                    .fixed_affine_coordinates(Bounds::new_raw(-10.0, -10.0, 10.0, 10.0))?
                    .expect("the actual geocentric operation only changes units");
                let source = [ExactRational::one(), ExactRational::from_f64(2.0)];
                let error = affine.sample_exact(&source, ZOrdinate(None)).unwrap_err();
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::Projection(_)
                    )
                ));
                assert!(
                    error.to_string().contains("present physical Z"),
                    "the affine caller preserves the record-height admission failure"
                );
                let image = affine
                    .sample_exact(&source, ZOrdinate(Some(3000.0)))?
                    .unwrap();
                approx::assert_abs_diff_eq!(image[0].round()?, 0.001, epsilon = f64::EPSILON);
                approx::assert_abs_diff_eq!(image[1].round()?, 0.002, epsilon = f64::EPSILON);
                Ok(())
            })
            .unwrap();
    }
}
