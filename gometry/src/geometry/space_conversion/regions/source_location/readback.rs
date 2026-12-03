//! Source-only export of image sampling and genuine node intent.
//!
//! The canonical source correspondence supplies aliases and completeness.
//! Readback neither resumes coordinate execution nor infers geometry from field
//! requests, target points or scalar station labels.

use super::{
    OriginalGeometryIntents, OriginalGeometryLocation, OriginalGeometryProjection,
    OriginalSampleProjection, OriginalSampleSet, SourceSampleParameter,
};
use crate::error::Result;
use crate::geometry::OriginalSource;
use crate::geometry::graph::try_forward_dart;
use crate::geometry::space_conversion::regions::{SpanImage, SpanSampling};

/// Export immutable original locations from this SAME source/image namespace.
pub(in crate::geometry::space_conversion::regions) fn original_samples(
    source: &impl OriginalGeometryProjection,
    images: &[Option<SpanImage>],
    intents: &OriginalGeometryIntents,
    original: &OriginalSource,
) -> Result<OriginalSampleSet> {
    let mut samples = OriginalSampleSet::default();
    for (span, image) in images.iter().enumerate() {
        let Some(image) = image else { continue };
        let mut unresolved = false;
        let mut record = |parameter: &SourceSampleParameter| -> Result<()> {
            // A source Event executes through its actual node recipe, not
            // through the span's numerical Root sampler. A clipped boundary
            // can share the working fraction with a distinct original point.
            if parameter.event().is_none()
                && let SpanSampling::Original(root) = image.sampling
            {
                samples.locations.push(OriginalGeometryLocation::Root {
                    root,
                    parameter: parameter.parameter().clone(),
                });
            }
            unresolved |= matches!(
                source.visit_sample_originals(
                    original,
                    span,
                    image.sampling,
                    parameter,
                    &mut |location| {
                        samples.locations.push(location);
                        Ok(())
                    },
                )?,
                OriginalSampleProjection::Unresolved
            );
            Ok(())
        };
        for sample in &image.samples {
            // Existing original bindings already name this station. Do not
            // regenerate microscopic inverse variants on each readback pass.
            if intents.port_addresses(sample.port).next().is_none() {
                record(&sample.parameter)?;
            }
        }
        for event in &image.events {
            record(&SourceSampleParameter::Parameter(event.clone()))?;
        }
        if unresolved {
            let dart = try_forward_dart(span)?;
            samples.unresolved_roots.extend(
                source
                    .source_ranges(dart)?
                    .into_iter()
                    .map(|(root, _)| root),
            );
        }
    }
    intents.append_samples(&mut samples);
    intents.append_node_originals(source, original, &mut samples)?;
    samples.normalize()?;
    Ok(samples)
}
