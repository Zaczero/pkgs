//! Source-coordinate covers and common-bank facts on the actual directional map.
//!
//! Pure queries can precede execution; observed queries reuse a successful
//! source probe. Both compose captured native affine portions with successive
//! family-owned nonlinear source covers. Source restriction and subsequent
//! domain/side admission remain geometry work.

use super::linear::{LinearRun, source_box_input};
use super::path::clip_source_cover;
use super::{Backend, StageProgram};
use crate::crs::in_core::bounds::{SourceCover, raw_mercator};
use crate::crs::{
    CoordinateObservation, SelectionPolicyReceipt, SourceCoordinateSheet, SpaceCoordinateRequest,
};
use crate::error::{ErrorKind, Result};
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, Point, TopologyDomain};

mod geographic;
mod selected;
pub(crate) use geographic::CoordinateGeographicBoxRegularity;
pub(crate) use selected::{
    CoordinateDomainRelation, CoordinateDomainRequirement, CoordinateMapDomain, CoordinateMapUse,
    CoordinateNormalArc,
};

/// An outer source cover scoped to one held operation and its selection policy.
///
/// Within the supplied original source box, every finite successful image in
/// the requested target box has a source position in this cover. It proves
/// neither total-domain admission nor that the whole cover is selected support.
pub(crate) struct CoordinateSourceCover<'map, 'request> {
    source: Option<Bounds>,
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
}

/// Complete source pieces in one common regular map of the request's source model.
///
/// The model image is finite and continuous; native execution, original record
/// ordinates and target-Space interpretation remain independently fallible.
/// Polar Chart/Spherical proofs use their physical quotient; this does not
/// identify different literal Cartesian longitudes at a coordinate pole.
pub(crate) struct CoordinateBoxRegularity<'map, 'request> {
    reversed: bool,
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
}

impl CoordinateBoxRegularity<'_, '_> {
    pub(crate) fn reversed(&self) -> Result<bool> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(self.reversed)
    }
}

impl CoordinateSourceCover<'_, '_> {
    /// Source-native coordinates, or a proved empty finite-success preimage.
    ///
    /// Empty is distinct from the unavailable outer query. Nonempty bounds
    /// include input and affine arithmetic narrowing.
    pub(crate) fn source_bounds(&self) -> Result<Option<Bounds>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(self.source)
    }

    /// Geometric XY orientation when this complete cover is one regular bank.
    ///
    /// This pure query neither executes a manufactured source seed nor grants
    /// endpoint/field or target-embedding admission. Source poles and unavailable
    /// pipeline families remain unresolved.
    #[cfg(test)]
    pub(crate) fn regularity(&self) -> Result<Option<bool>> {
        let Some(source) = self.source_bounds()? else {
            return Ok(None);
        };
        let regularity = self
            .request
            .coordinate_box_regularity(source)?
            .map(|proof| proof.reversed())
            .transpose()?;
        self.source_bounds()?;
        Ok(regularity)
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Qualify a regular complete source box without executing a source seed.
    ///
    /// This uses the same captured directional path owner as
    /// requested-image restriction. Unavailable families or singular/raw-pole
    /// source coordinates remain unknown. It issues no coordinate image box.
    pub(crate) fn coordinate_box_regularity(
        &self,
        source: Bounds,
    ) -> Result<Option<CoordinateBoxRegularity<'_, 'request>>> {
        self.coordinate_boxes_regularity(std::slice::from_ref(&source))
    }

    /// Qualify all complete pieces on a COMMON continuous injective family bank.
    ///
    /// Each complete piece is qualified through one captured program, followed
    /// by family-owned common branch/sheet evidence. Equal orientation alone
    /// cannot establish it; discarded hull points are not required to be in the
    /// domain. Empty input issues no bank proof. No manufactured point executes.
    pub(crate) fn coordinate_boxes_regularity(
        &self,
        sources: &[Bounds],
    ) -> Result<Option<CoordinateBoxRegularity<'_, 'request>>> {
        let Some((&first, rest)) = sources.split_first() else {
            return Ok(None);
        };
        let finite_piece = |bounds: Bounds| {
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                .into_iter()
                .all(f64::is_finite)
        };
        if !matches!(self.target_domain(), TopologyDomain::Cartesian) || !finite_piece(first) {
            return Ok(None);
        }
        for &next in rest {
            if !finite_piece(next) {
                return Ok(None);
            }
        }
        let program = StageProgram::capture(self)?;
        if !program.accepts_source_sheet(sources.iter().copied())? {
            return Ok(None);
        }
        let reversed = program.regularity(sources)?;
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(reversed.map(|reversed| CoordinateBoxRegularity {
            reversed,
            request: self,
            receipt: program.receipt,
        }))
    }

    /// Qualify complete Cartesian-target pieces using authentic native witnesses.
    ///
    /// Unlike the pure query, this can compose a stable nominated-first-success
    /// datum law. Every piece still supplies its complete source box; the same
    /// conditional family and common-bank owner establishes domain and mutual
    /// regularity. A successful witness alone cannot admit its interior.
    pub(crate) fn coordinate_boxes_regularity_observed(
        &self,
        pieces: &[(Bounds, &CoordinateObservation<'_, 'request>)],
    ) -> Result<Option<CoordinateBoxRegularity<'_, 'request>>> {
        if !matches!(self.target_domain(), TopologyDomain::Cartesian) {
            return Ok(None);
        }
        if self.in_core_operation().is_some() {
            let mut sources = Vec::with_capacity(pieces.len());
            for &(source, observation) in pieces {
                if !observation.check_request(self)? {
                    return Ok(None);
                }
                sources.push(source);
            }
            return self.coordinate_boxes_regularity(&sources);
        }
        let program = StageProgram::capture(self)?;
        let paths = pieces.iter().map(|&(source, observation)| {
            if !observation.check_request(self)?
                || ![source.minx(), source.miny(), source.maxx(), source.maxy()]
                    .into_iter()
                    .all(f64::is_finite)
            {
                return Ok(None);
            }
            if !program.accepts_source_sheet(std::iter::once(source))? {
                return Ok(None);
            }
            program.directional_path(source_box_input(source), Some(observation))
        });
        let reversed = program.common_path_regularity(paths)?;
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(reversed.map(|reversed| CoordinateBoxRegularity {
            reversed,
            request: self,
            receipt: program.receipt,
        }))
    }

    /// Cover source positions which can contribute to one finite target work box.
    ///
    /// `source` is a complete source-coordinate box, not a target preimage or
    /// sampled boundary hull. The pure capability performs NO coordinate
    /// execution, including at an original endpoint behind a projection horizon.
    /// Native affine arithmetic and successive supported directional nonlinear
    /// families compose their complete outer covers. Unavailable paths retain
    /// `None`; this is not an unsupported-input or empty-image conclusion.
    pub(crate) fn coordinate_source_cover(
        &self,
        source: Bounds,
        target: Bounds,
    ) -> Result<Option<CoordinateSourceCover<'_, 'request>>> {
        self.source_cover_from_observation(source, target, None)
    }

    /// Cover contributing source positions using an authentic successful probe.
    ///
    /// The observation must belong to this exact held request with a live
    /// selection-policy receipt, checked before every eligibility or fast path.
    /// A successful source-only probe can enter through `into_successful`;
    /// failed probes cannot lend terminal coordinates from their earlier phases.
    /// No coordinate execution, trace copy or opposite-direction executor occurs.
    /// The returned cover borrows the held request, not the observation.
    ///
    /// This shares the pure query's finite-success outer-preimage owners.
    /// An observation can qualify an existing conditional native family, but
    /// does not itself prove the complete source box's domain, common map,
    /// selected membership or original-field admission.
    pub(crate) fn coordinate_source_cover_observed(
        &self,
        source: Bounds,
        target: Bounds,
        observation: &CoordinateObservation<'_, '_, Point>,
    ) -> Result<Option<CoordinateSourceCover<'_, 'request>>> {
        if !observation.check_request(self)? {
            return Ok(None);
        }
        self.source_cover_from_observation(source, target, Some(observation))
    }

    /// One validation and directional-cover owner for pure and observed queries.
    fn source_cover_from_observation(
        &self,
        source: Bounds,
        target: Bounds,
        observation: Option<&CoordinateObservation<'_, '_>>,
    ) -> Result<Option<CoordinateSourceCover<'_, 'request>>> {
        // Targets are coordinate rectangles, including geographic caps or
        // ordinary Chart sheets. Their region/field meaning belongs to Source;
        // the same directional provider owns finite-success preimages.
        if source.minx() > source.maxx()
            || source.miny() > source.maxy()
            || target.minx() > target.maxx()
            || target.miny() > target.maxy()
        {
            return Ok(None);
        }
        let input = source_box_input(source);
        let target = [
            Interval::from_bounds(target.minx(), target.maxx()),
            Interval::from_bounds(target.miny(), target.maxy()),
        ];
        if !finite([input[0], input[1]]) || !finite(target) {
            return Ok(None);
        }
        if !self
            .source_coordinate_sheet()
            .keeps_longitude_endpoints([source.minx(), source.maxx()])?
            && !self.polar_forward_range()?
        {
            return Ok(None);
        }
        let program = StageProgram::capture(self)?;
        let bounds = match &program.backend {
            Backend::Identity => LinearRun::with_preimage(input)
                .into_preimage()
                .and_then(|path| path.source_input_box(target))
                .map(SourceCover::Bounds),
            Backend::Local if self.is_raw_web_mercator_forward() => {
                let cover = raw_mercator::source_cover(target);
                if cover
                    .iter()
                    .any(|axis| axis.lower().is_nan() || axis.upper().is_nan())
                {
                    return Ok(None);
                }
                let [x, y, ..] = input;
                Some(clip_source_cover(cover, [x, y]))
            },
            Backend::Local => self.local_source_cover(
                source,
                Bounds::new_raw(
                    target[0].lower(),
                    target[1].lower(),
                    target[0].upper(),
                    target[1].upper(),
                ),
            ),
            Backend::Native { .. } => {
                if let Some(cover) = program.polar_source_cover(input, target)? {
                    Some(cover)
                } else {
                    program
                        .directional_path(input, observation)?
                        .and_then(|path| path.source_cover(target))
                }
            },
        };
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        let source = match bounds {
            Some(SourceCover::Bounds([x, y])) if finite([x, y]) => {
                Some(Bounds::new_raw(x.lower(), y.lower(), x.upper(), y.upper()))
            },
            Some(SourceCover::Empty) => None,
            Some(SourceCover::Bounds(_)) | None => return Ok(None),
        };
        Ok(Some(CoordinateSourceCover {
            source,
            request: self,
            receipt: program.receipt,
        }))
    }
}

impl StageProgram<'_, '_> {
    /// Admit literal input sheets using this captured program's periodic law.
    ///
    /// Native aliases need a physical polar law; ordinary boxes retain their
    /// unchanged source-chart spelling. This query never captures another walk.
    fn accepts_source_sheet(&self, sources: impl IntoIterator<Item = Bounds>) -> Result<bool> {
        let request = self.request;
        let sheet = request.source_coordinate_sheet();
        if let SourceCoordinateSheet::Geographic(_) = sheet {
            let mut periodic_polar = None;
            for source in sources {
                if sheet.keeps_longitude_endpoints([source.minx(), source.maxx()])? {
                    continue;
                }
                let periodic = if let Some(periodic) = periodic_polar {
                    periodic
                } else {
                    let periodic = if let Some(operation) = request.in_core_operation() {
                        operation.planar_map_excluded_pole().is_some()
                    } else {
                        self.polar_physical_law()?
                            .is_some_and(|law| law.direction > 0)
                    };
                    periodic_polar = Some(periodic);
                    periodic
                };
                if !periodic {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn regularity(&self, sources: &[Bounds]) -> Result<Option<bool>> {
        Ok(match &self.backend {
            Backend::Identity => {
                let Some((&first, rest)) = sources.split_first() else {
                    return Ok(None);
                };
                let source = rest.iter().fold(first, |hull, next| {
                    Bounds::new_raw(
                        hull.minx().min(next.minx()),
                        hull.miny().min(next.miny()),
                        hull.maxx().max(next.maxx()),
                        hull.maxy().max(next.maxy()),
                    )
                });
                self.request.identity_box_regularity(source)
            },
            Backend::Local if self.request.is_raw_web_mercator_forward() => {
                raw_mercator::regularity(sources)
            },
            Backend::Local => self.request.local_boxes_regularity(sources),
            Backend::Native { .. } => self.common_regularity(sources)?,
        })
    }
}

fn finite(xy: [Interval; 2]) -> bool {
    xy.iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::cache::cache_info;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::{
        CoordinateBoxDomain, NativePhaseKind, SpaceCoordinateTransform, TransformOptions,
    };
    use crate::geometry::Point;
    use crate::geometry::space::Space;

    #[rstest::rstest]
    #[case::identity("EPSG:4326", "EPSG:4326", Point::new_raw_xy(3.0, 0.0), false)]
    #[case::fixed("EPSG:4326", "EPSG:32631", Point::new_raw_xy(3.0, 0.0), false)]
    #[case::native(
        "+proj=merc +R=3 +k=0.8 +type=crs",
        "+proj=gnom +R=3 +type=crs",
        Point::new_raw_xy(0.0, 0.0),
        true
    )]
    #[cfg_attr(miri, ignore = "Miri cannot resolve or execute native CRS operations")]
    fn observed_source_covers_require_the_issuing_held_request_before_fast_paths(
        #[case] source: &str,
        #[case] target: &str,
        #[case] seed: Point,
        #[case] native: bool,
    ) {
        let source = Space::planar(Frame::Crs(source.into()));
        let target = Space::planar(Frame::Crs(target.into()));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        SpaceCoordinateTransform::with_requests(&[&operation, &operation], |held| {
            let [first_held, second_held] = held else {
                unreachable!("one loan per requested fixture operation");
            };
            let observation = match first_held.observe_source_execution(seed)?.into_successful() {
                Ok(observation) => observation,
                Err(failed) => panic!(
                    "the ordinary source probe must succeed: {:?}",
                    failed.outcome()
                ),
            };
            if native {
                assert!(observation.trace().horizontal_stages().next().is_some());
            } else if !first_held.is_coordinate_identity() {
                assert_eq!(
                    cache_info().last_transform_engine,
                    Some("in_core"),
                    "the fixed case must exercise its actual descriptor fast path",
                );
            }
            let source_box =
                Bounds::new_raw(seed.x - 0.1, seed.y - 0.1, seed.x + 0.1, seed.y + 0.1);
            let mapped = observation.mapped();
            let target_box = Bounds::new_raw(
                mapped.x - 0.01,
                mapped.y - 0.01,
                mapped.x + 0.01,
                mapped.y + 0.01,
            );
            let cover = first_held
                .coordinate_source_cover_observed(source_box, target_box, &observation)?
                .expect("the issuing request can reuse its actual successful source probe")
                .source_bounds()?
                .unwrap();
            assert!(cover.minx() <= seed.x && seed.x <= cover.maxx());
            assert!(cover.miny() <= seed.y && seed.y <= cover.maxy());
            assert!(
                second_held
                    .coordinate_source_cover_observed(source_box, target_box, &observation)?
                    .is_none(),
                "equal operations and shared PJ/cache entries do not share held observations",
            );
            let invalid = Bounds::new_raw(f64::NAN, 0.0, 1.0, 1.0);
            assert!(
                first_held
                    .coordinate_source_cover_observed(invalid, target_box, &observation)?
                    .is_none()
            );
            assert!(
                first_held
                    .coordinate_source_cover_observed(source_box, invalid, &observation)?
                    .is_none()
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot inspect or execute native PROJ")]
    fn inverse_mercator_regularity_retains_native_preparation_and_its_output_sheet() {
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=merc +R=3 +x_0=7 +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static("+proj=longlat +R=3 +type=crs")));
        let transform =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        transform
            .with_request(|held| {
                let proof = held
                    .coordinate_box_regularity(Bounds::new_raw(12.0, 0.0, 12.125, 0.125))?
                    .expect(
                        "the actual inverse preparation and one ordinary output sheet are known",
                    );
                assert!(!proof.reversed()?);
                assert!(
                    held.coordinate_box_regularity(Bounds::new_raw(7.0, 0.0, 24.0, 1.0))?
                        .is_none(),
                    "conditional longitude wrapping cannot inherit an affine scratch initializer",
                );
                let observation = held.observe_sample(Point::new_raw_xy(12.0, 0.0))?;
                let phases = observation.phases(NativePhaseKind::PreparedInput);
                let phase = phases
                    .iter()
                    .find(|phase| {
                        phase.mapping.method() == Some("merc") && phase.mapping.direction() == -1
                    })
                    .expect("the actual inverse Mercator has one prepared native input");
                assert_eq!(phase.point.x, 1.666_666_666_666_666_5);
                assert_ne!(phase.point.x, 5.0 / 3.0);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native CRS metadata or coordinates"
    )]
    fn bounded_gnomonic_source_cover_precedes_undefined_original_execution() {
        let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
        for (definition, target_bounds) in [
            (
                "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs",
                Bounds::new_raw(-100_000.0, -100_000.0, 100_000.0, 100_000.0),
            ),
            (
                "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +x_0=1000000 +y_0=-2000000 +units=km +type=crs",
                Bounds::new_raw(900.0, -2100.0, 1100.0, -1900.0),
            ),
        ] {
            let target = Space::planar(Frame::Crs(definition.into()));
            let transform =
                SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                    .unwrap();
            transform
                .with_request(|held| {
                    // The source cover must be issued without executing the
                    // horizon-crossing original or using its invalid endpoint
                    // as a seed for another otherwise unrelated preparation.
                    let cover = held
                        .coordinate_source_cover(
                            Bounds::new_raw(-2.0, -2.0, 100.0, 2.0),
                            target_bounds,
                        )?
                        .expect("the actual WGS84 kernel and complete affine frame are available");
                    let source_bounds = cover.source_bounds()?.expect("this preimage is nonempty");
                    assert_eq!(
                        cover.regularity()?,
                        Some(false),
                        "the same source cover is a regular bank before any endpoint execution",
                    );
                    let failure = held
                        .map_sample_xy(Point::new_raw_xy(100.0, 0.0))
                        .unwrap_err();
                    assert!(matches!(
                        failure.kind(),
                        ErrorKind::Geometry(crate::geometry::GeometryErrorKind::ProjectionDomain(
                            _
                        ))
                    ));
                    assert!(source_bounds.maxx() < 100.0);
                    let regular = held
                        .coordinate_box_image(source_bounds, Point::new_raw_xy(0.0, 0.0))?
                        .expect("the restricted neighborhood has a complete finite image bound");
                    assert_eq!(regular.domain, CoordinateBoxDomain::AdmittedXY);
                    for point in [
                        Point::new_raw_xy(0.0, 0.0),
                        Point::new_raw_xy(0.8, 0.0),
                        Point::new_raw_xy(0.0, 0.8),
                        Point::new_raw_xy(0.8, 0.8),
                    ] {
                        let image = held.map_sample_xy(point)?;
                        assert!(
                            target_bounds.minx() <= image.x
                                && image.x <= target_bounds.maxx()
                                && target_bounds.miny() <= image.y
                                && image.y <= target_bounds.maxy(),
                            "the native image is inside this requested work rectangle",
                        );
                        assert!(
                            source_bounds.minx() <= point.x
                                && point.x <= source_bounds.maxx()
                                && source_bounds.miny() <= point.y
                                && point.y <= source_bounds.maxy(),
                            "the complete source cover retains the contributing native input",
                        );
                    }
                    Ok(())
                })
                .unwrap();
        }
    }
}
