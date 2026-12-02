//! Exact producer-edge locations with their endpoint-image meaning.
//!
//! Retained locations preserve inherited source bindings. New local projections
//! force generated samples without weakening an inherited parameter bound.
//! This metadata composes source ranges; it never supplies output geometry.

use std::borrow::Borrow;

use crate::error::Result;
use crate::geometry::ordinates::{RootRange, RootRequest};
use crate::geometry::tessellation::exact::ExactRational;
use crate::work::Work;

/// One exact position on a producer edge, independent of original root identity.
#[derive(Clone, Debug)]
pub(in crate::geometry) enum TraceParameter<T = ExactRational> {
    /// The producer retains this source location's actual image.
    Retained(T),
    /// A certified exact local projection, including a clamped zero or one.
    ///
    /// Inexact numerical projections must carry their uncertainty through an
    /// original-root request instead of using this exact-local descriptor.
    Projected(T),
}

impl<T: Borrow<ExactRational>> TraceParameter<T> {
    pub(in crate::geometry) fn parameter(&self) -> &ExactRational {
        match self {
            Self::Retained(parameter) | Self::Projected(parameter) => parameter.borrow(),
        }
    }

    pub(in crate::geometry) const fn is_retained(&self) -> bool {
        matches!(self, Self::Retained(_))
    }

    pub(in crate::geometry) fn as_ref(&self) -> TraceParameter<&ExactRational> {
        match self {
            Self::Retained(parameter) => TraceParameter::Retained(parameter.borrow()),
            Self::Projected(parameter) => TraceParameter::Projected(parameter.borrow()),
        }
    }

    /// Map this location through an eligible original-source range.
    pub(in crate::geometry) fn request_at(
        &self,
        range: &RootRange,
        work: &mut impl Work,
    ) -> Result<Option<RootRequest>> {
        if !self.is_retained() && range.is_point_support_with_work(work)? {
            return Ok(None);
        }
        Ok(range
            .request_at_with_work(self.parameter(), work)?
            .map(|request| {
                if self.is_retained() {
                    request
                } else {
                    request.into_projected()
                }
            }))
    }

    /// Append this directed producer interval's inherited original-source support.
    ///
    /// Constant projected source intervals are valid for distinct routed sites.
    /// Point-only donors survive only at retained images, not at a projection
    /// that happens to clamp to the same parameter.
    pub(in crate::geometry) fn append_composed(
        &self,
        end: &Self,
        parent: &RootRange,
        output: &mut Vec<RootRange>,
        work: &mut impl Work,
    ) -> Result<()> {
        let start_parameter = self.parameter();
        let end_parameter = end.parameter();
        let constant = start_parameter
            .try_cmp_with_work(end_parameter, work)?
            .is_eq();
        let retained = self.is_retained() && end.is_retained();
        if !constant && retained {
            if let Some(child) = parent.compose_with_work(start_parameter, end_parameter, work)? {
                output.push(child);
            }
            return Ok(());
        }
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        if parent.is_point_support_with_work(work)? {
            for (local, producer) in [(self, &zero), (end, &one)] {
                if local.is_retained()
                    && let Some(request) = local.request_at(parent, work)?
                {
                    output.push(
                        request.point_range_with_work(producer.try_clone_with_work(work)?, work)?,
                    );
                }
            }
            return Ok(());
        }
        if constant {
            if let (Some(start), Some(end)) = (
                self.request_at(parent, work)?,
                end.request_at(parent, work)?,
            ) {
                output.push(RootRange::from_requests_with_work(
                    &start, &end, zero, one, work,
                )?);
            }
            return Ok(());
        }
        let Some(child) = parent.compose_with_work(start_parameter, end_parameter, work)? else {
            return Ok(());
        };
        let start_producer = child.producer_start().try_clone_with_work(work)?;
        let end_producer = child.producer_end().try_clone_with_work(work)?;
        let keep = |producer: &ExactRational| {
            (producer.is_zero() && self.is_retained()) || (producer.is_one() && end.is_retained())
        };
        let start = child
            .request_at_with_work(&start_producer, work)?
            .expect("composed source range contains its start");
        let end_request = child
            .request_at_with_work(&end_producer, work)?
            .expect("composed source range contains its end");
        let start = if keep(&start_producer) {
            start
        } else {
            start.into_projected()
        };
        let end_request = if keep(&end_producer) {
            end_request
        } else {
            end_request.into_projected()
        };
        output.push(RootRange::from_requests_with_work(
            &start,
            &end_request,
            start_producer,
            end_producer,
            work,
        )?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ordinates::{RootId, SourceParameterUncertainty};
    use crate::work::Unmetered;

    #[test]
    fn constant_source_interval_preserves_mixed_endpoint_images() {
        let root = RootId::from_index(0);
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let parent = RootRange::whole(root);
        let mut output = Vec::new();
        TraceParameter::Retained(&zero)
            .append_composed(
                &TraceParameter::Projected(&zero),
                &parent,
                &mut output,
                &mut Unmetered,
            )
            .unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(
            output[0]
                .request_at_with_work(&zero, &mut Unmetered)
                .unwrap()
                .unwrap(),
            RootRequest::new_with_work(root, zero.clone(), &mut Unmetered).unwrap(),
        );
        let projected = RootRequest::projected_with_work(
            root,
            zero,
            SourceParameterUncertainty::Exact,
            &mut Unmetered,
        )
        .unwrap();
        for parameter in [ExactRational::from_f64(0.5), one] {
            assert_eq!(
                output[0]
                    .request_at_with_work(&parameter, &mut Unmetered)
                    .unwrap()
                    .unwrap(),
                projected,
            );
        }
    }

    #[test]
    fn exact_local_projection_keeps_inherited_parameter_uncertainty() {
        let root = RootId::from_index(0);
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let uncertainty = SourceParameterUncertainty::Bounded(0.125);
        let start =
            RootRequest::projected_with_work(root, zero.clone(), uncertainty, &mut Unmetered)
                .unwrap();
        let end = RootRequest::new_with_work(root, one.clone(), &mut Unmetered).unwrap();
        let parent = RootRange::from_requests_with_work(
            &start,
            &end,
            zero.clone(),
            one.clone(),
            &mut Unmetered,
        )
        .unwrap();
        let mut output = Vec::new();
        TraceParameter::Projected(&zero)
            .append_composed(
                &TraceParameter::Projected(&one),
                &parent,
                &mut output,
                &mut Unmetered,
            )
            .unwrap();
        let half = ExactRational::from_f64(0.5);
        assert_eq!(
            output[0]
                .request_at_with_work(&half, &mut Unmetered)
                .unwrap()
                .unwrap(),
            RootRequest::projected_with_work(root, half, uncertainty, &mut Unmetered).unwrap(),
        );
    }

    #[test]
    fn projected_clamp_does_not_extend_a_point_only_donor() {
        let root = RootId::from_index(0);
        let zero = ExactRational::zero();
        let parent = RootRange::point(root, zero.clone(), zero.clone()).unwrap();
        let mut output = Vec::new();
        TraceParameter::Retained(&zero)
            .append_composed(
                &TraceParameter::Projected(&zero),
                &parent,
                &mut output,
                &mut Unmetered,
            )
            .unwrap();
        assert_eq!(output.len(), 1);
        assert!(
            output[0]
                .request_at_with_work(&zero, &mut Unmetered)
                .unwrap()
                .is_some()
        );
        assert!(
            output[0]
                .request_at_with_work(&ExactRational::one(), &mut Unmetered)
                .unwrap()
                .is_none()
        );
        assert!(
            TraceParameter::Projected(&zero)
                .request_at(&parent, &mut Unmetered)
                .unwrap()
                .is_none()
        );
    }
}
