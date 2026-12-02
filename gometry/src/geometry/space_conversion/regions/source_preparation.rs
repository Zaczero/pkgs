//! One source-admission and mapping lifecycle for native and rational images.
//!
//! A preparation lends the existing mapper in its actual representation. Source
//! replacement discards that attempt's samples and applicability together; live
//! image resumption remains with its existing phase owner.

use super::admission::{RegionAdmissionInput, RequestedAdmission, SourceAdmission};
use super::coordinates::RegionPosition;
use super::{
    ConversionPrecision, GeodesicMetric, MappedRegionState, RegionAccounts, RegionGeometry,
    RegionMapping, RegionPlan, RegionProposal, RegionSource, RegionSourceSeed, SourceArcContext,
    SpaceCoordinateRequest,
};
use crate::error::{Error, Result};
use crate::geometry::space_conversion::sampling::PreparedCoordinateSampling;
use crate::geometry::{Point, TileGrid};

/// Source-bound sampling setup for one fresh attempt of the existing mapper.
///
/// The mapper borrows this setup. A discarded source image drops the setup too;
/// image stages move the successful setup into their existing owned phase.
pub(super) trait SourcePreparation<'pass, 'request>: Sized {
    type Position: RegionPosition;
    type Mapping<'setup>: RegionMapping<Position = Self::Position, Error = Error>
    where
        Self: 'setup;

    fn new<C: RegionSource>(
        seed: &RegionSourceSeed<'pass, 'request, C>,
        precision: &'pass ConversionPrecision,
    ) -> Result<Self>;

    fn geometry(&self) -> Self::Mapping<'_>;
}

/// Ordinary native-coordinate setup, retaining optional existing tile conditioning.
pub(super) struct NativePreparation<'pass, 'request> {
    coordinates: &'pass SpaceCoordinateRequest<'request>,
    sampling: Option<(PreparedCoordinateSampling<'pass, 'request>, &'pass TileGrid)>,
}

impl<'pass, 'request> NativePreparation<'pass, 'request> {
    /// Prepare once for a native source, including the point-only fast consumer.
    ///
    /// Applicability belongs to this source attempt. The result borrows only the
    /// held request and precision/grid; moving the source into its image is safe.
    pub(super) fn for_source(
        source: &impl RegionSource,
        coordinates: &'pass SpaceCoordinateRequest<'request>,
        precision: &'pass ConversionPrecision,
    ) -> Result<Self> {
        Ok(Self {
            coordinates,
            sampling: super::prepare_tile_sampling(source, coordinates, precision)?,
        })
    }

    /// SAME held executor for all native image and original-field phases.
    pub(super) const fn coordinate_request(&self) -> &'pass SpaceCoordinateRequest<'request> {
        self.coordinates
    }
}

impl<'pass, 'request> SourcePreparation<'pass, 'request> for NativePreparation<'pass, 'request> {
    type Position = Point;
    type Mapping<'setup>
        = RegionGeometry<'setup, 'request>
    where
        Self: 'setup;

    fn new<C: RegionSource>(
        seed: &RegionSourceSeed<'pass, 'request, C>,
        precision: &'pass ConversionPrecision,
    ) -> Result<Self> {
        Self::for_source(&seed.complex, seed.coordinates, precision)
    }

    fn geometry(&self) -> Self::Mapping<'_> {
        RegionGeometry::operation(
            self.coordinates,
            self.sampling
                .as_ref()
                .map(|(prepared, grid)| prepared.tile(grid)),
        )
    }
}

/// A staged proposal and the exact source-specific setup that produced it.
pub(super) struct PreparedSourceImage<C, F, P> {
    pub(super) proposal: RegionPlan<C, RegionProposal, P>,
    pub(super) preparation: F,
}

/// Discharge actual source obligations and stage ONE admitted-representation image.
///
/// Native and tile consumers select only their setup. This loop owns source
/// replacement, staging retirement and the transition to concrete admission.
/// It never substitutes a native Point image for a rational consumer's input.
pub(super) fn prepare_source<'pass, 'request, C, F>(
    mut seed: RegionSourceSeed<'pass, 'request, C>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &'pass ConversionPrecision,
    budget: &mut impl RegionAccounts,
) -> Result<PreparedSourceImage<C, F, F::Position>>
where
    C: RegionSource,
    F: SourcePreparation<'pass, 'request>,
{
    loop {
        let preparation = F::new(&seed, precision)?;
        match seed.qualify(preparation, context, precision, budget)? {
            SourceQualification::Admitted(ready) => {
                return ready.map(context, precision, budget);
            },
            SourceQualification::Replaced(replacement) => seed = replacement,
        }
    }
}

/// The same source and setup which completed mandatory coordinate qualification.
struct SourceReady<F> {
    admission: super::TargetAdmission,
    preparation: F,
}

/// A consuming attempt either retains its admitted setup or owns a fresh source.
enum SourceQualification<'pass, 'request, C, F> {
    Admitted(RegionSourceSeed<'pass, 'request, C, SourceReady<F>>),
    Replaced(RegionSourceSeed<'pass, 'request, C>),
}

impl<'pass, 'request, C: RegionSource> RegionSourceSeed<'pass, 'request, C> {
    /// Bind qualification to this source before any mapper can consume it.
    fn qualify<F: SourcePreparation<'pass, 'request>>(
        self,
        preparation: F,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &'pass ConversionPrecision,
        budget: &mut impl RegionAccounts,
    ) -> Result<SourceQualification<'pass, 'request, C, F>> {
        let RegionSourceSeed { admission, .. } = self;
        let outcome = {
            let geometry = preparation.geometry();
            super::admission::admit_requested(
                admission,
                RegionAdmissionInput {
                    source: &self.complex,
                    layout: &self.layout,
                    reference: &self.reference,
                    fields: (!self.recipients.fields.is_empty()).then_some(&self.recipients.fields),
                },
                self.coordinates,
                self.requested_image,
                geometry,
                context,
                precision,
                budget,
            )?
        };
        let (replacement, admission) = match outcome {
            SourceAdmission::Admitted(admission) => {
                return Ok(SourceQualification::Admitted(RegionSourceSeed {
                    admission: SourceReady {
                        admission,
                        preparation,
                    },
                    ..self
                }));
            },
            SourceAdmission::Replace {
                replacement,
                admission,
            } => (replacement, Some(admission)),
            SourceAdmission::Reinspect { replacement } => (replacement, None),
        };
        // Discard all old applicability and staged source uses before building
        // the replacement. No old image or setup can resume against the new view.
        drop(preparation);
        let RegionSourceSeed {
            coordinates,
            requested_image,
            field_demand,
            complex,
            layout,
            recipients,
            reference,
            live,
            requests,
            paths,
            axes,
            ..
        } = self;
        drop((layout, recipients, reference, paths, live, requests));
        let derived = replacement.build(complex, axes, context, precision, budget)?;
        let admission = admission.unwrap_or_else(|| {
            RequestedAdmission::Deferred(super::admission::SourceObligations::Inspect {
                support: Vec::new(),
                selection: derived.selected_cells(),
            })
        });
        RegionSourceSeed::from_banks(
            derived,
            admission,
            axes,
            coordinates,
            requested_image,
            field_demand,
        )
        .map(SourceQualification::Replaced)
    }
}

impl<'pass, 'request, C, F> RegionSourceSeed<'pass, 'request, C, SourceReady<F>>
where
    C: RegionSource,
    F: SourcePreparation<'pass, 'request>,
{
    /// Consume the qualified source and its own setup into one staged image.
    fn map(
        self,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &'pass ConversionPrecision,
        budget: &mut impl RegionAccounts,
    ) -> Result<PreparedSourceImage<C, F, F::Position>> {
        let RegionSourceSeed {
            complex,
            layout,
            recipients,
            reference,
            admission:
                SourceReady {
                    admission,
                    preparation,
                },
            live,
            requests,
            paths,
            axes,
            ..
        } = self;
        let (image, walks) = {
            let geometry = preparation.geometry();
            let mut mapped = MappedRegionState::start(
                &complex,
                paths.as_ref(),
                Some(&recipients),
                geometry,
                context,
                precision,
                budget,
                live,
                requests,
                axes,
            )?;
            let walks = mapped.output_walks(&layout, reference.reverse_native())?;
            mapped.materialize_guards(&reference);
            (mapped.suspend(), walks)
        };
        Ok(PreparedSourceImage {
            proposal: RegionPlan {
                assignment: super::RegionAssignment {
                    complex,
                    layout,
                    recipients,
                    reference,
                    admission,
                    image,
                    paths,
                },
                phase: RegionProposal { walks },
            },
            preparation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::Frame;
    use crate::geometry::ExactRational;
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::{SpaceShapeTransform, TileSampling};

    #[rstest::rstest]
    #[case::affine("EPSG:3857", GeometryModel::Planar, "EPSG:3857")]
    #[case::nonlinear(
        "EPSG:4326",
        GeometryModel::Chart,
        "+proj=gnom +lat_0=0 +lon_0=0 +datum=WGS84 +units=m +type=crs"
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn native_tile_geometry_publishes_upward_from_both_source_representations(
        #[case] source_crs: &str,
        #[case] model: GeometryModel,
        #[case] target_crs: &str,
    ) {
        let source = Space::new(Frame::Crs(source_crs.into()), model).unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(target_crs.into())),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let grid = TileGrid::custom([-100_000.0, -100_000.0, 100_000.0, 100_000.0], 256).unwrap();
        transform
            .coordinates
            .with_request(|held| {
                let sampling = TileSampling::new(held, &grid);
                let geometry = RegionGeometry::operation(held, Some(sampling));
                let source = [ExactRational::zero(), ExactRational::zero()];
                let position = sampling.sample_geometry_position(&source)?;
                assert_eq!(
                    position.tile_coordinates(),
                    &[
                        ExactRational::from_f64(128.0),
                        ExactRational::from_f64(128.0)
                    ],
                    "rational tile consumers retain downward-positive coordinates"
                );
                for point in [
                    geometry.map_sample_xy(Point::new_raw_xy(0.0, 0.0))?,
                    geometry.map_exact_xy(&source)?,
                ] {
                    assert_eq!([point.x, point.y], [128.0, -128.0]);
                }
                Ok(())
            })
            .unwrap();
    }
}
