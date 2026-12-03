//! Point and constant-edge occurrences in one projection phase.
//!
//! Original endpoint receipts identify semantic native point inputs. Their
//! incident native intervals nominate current span and singleton uses, while
//! current original-node correspondence independently retains isolated points.
//! Candidates grant neither field eligibility nor an original geometry clock.

use std::collections::BTreeMap;

use super::{NativeProjectionCandidate, OriginalGeometryPreparation, SurvivingNativeUse};
use crate::error::{ResourceError, Result};
use crate::geometry::graph::CellSelection;
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::space_conversion::regions::RegionSource;
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryLocation, OriginalGeometryProjection, OriginalSampleProjection,
    SurvivingNativeSpan,
};
use crate::geometry::{CoordinateAxes, ExactRational, OriginalSource, TopologyDomain};

/// Complete point-locus candidates for this current loan, without clock equivalence.
pub(super) struct PointLocusFacts {
    inputs: BTreeMap<RootId, PointInputs>,
}

/// Candidate cells retain each distinct current bank, without sampler authority.
#[derive(Default)]
struct PointInputs {
    /// Semantic native contacts of genuine original point endpoint images.
    contacts: Vec<(usize, bool)>,
    /// Independent point occurrences and unresolved Cartesian node nominees.
    ///
    /// Unknown Cartesian nodes use the ordinary matcher's Root-name predicate;
    /// neither kind supplies endpoint identity or a parameter alias.
    nodes: Vec<usize>,
}

/// Classify point-locus geometry independently of original clocks and field identity.
///
/// Literal constant edges share one XY candidate family at every parameter.
/// Spherical constant paths can retain different endpoint spellings; their
/// evaluator uses those endpoint inputs rather than an intervening arc.
/// Physical quotient coincidence and the actual normal-arc constructor must
/// agree before those spellings can lend a constant candidate family.
/// A retained Chart turn is not constant merely because its endpoint records
/// agree. The canonical matcher still distinguishes edge clocks; only genuine
/// Point roots have parameter-independent original-location identity.
pub(super) fn supports_root(data: Option<RootSourceData<'_>>) -> Result<bool> {
    Ok(match data {
        Some(RootSourceData::Point(_)) => true,
        Some(RootSourceData::PlanarEdge(points)) => points[0].to_xy() == points[1].to_xy(),
        Some(RootSourceData::SphericalEdge { frame, points }) => {
            points[0].to_xy() == points[1].to_xy()
                || (frame.same_physical_site(points[0], points[1])?
                    && crate::geographic::NormalArc::from_admitted(*frame, &points)?.is_none())
        },
        Some(RootSourceData::ChartEdge {
            points, longitude, ..
        }) => {
            points[0].to_xy() == points[1].to_xy()
                && longitude.is_none_or(|branch| branch.periods() == 0)
        },
        None => false,
    })
}

impl PointLocusFacts {
    /// Compose this root's native contacts only when it actually has carriers.
    ///
    /// Empty complete candidates establish exclusion. Span and node nominees
    /// still pass through the ordinary original-geometry correspondence.
    pub(super) fn cells<C: OriginalGeometryProjection>(
        &self,
        preparation: &OriginalGeometryPreparation<'_, C>,
        root: RootId,
    ) -> Result<(Vec<usize>, Vec<usize>)> {
        let Some(inputs) = self.inputs.get(&root) else {
            return Ok((Vec::new(), Vec::new()));
        };
        let mut spans = Vec::new();
        let mut nodes = inputs.nodes.clone();
        // The unchanged arena already retains these genuine original point
        // nodes. Only a derived view can move their occurrences into spans.
        if !inputs.contacts.is_empty()
            && !super::same_native_drawing(preparation.source(), preparation.original())
        {
            let native = preparation.native_domain()?;
            for &(span, end) in &inputs.contacts {
                let parameter = if end {
                    ExactRational::one()
                } else {
                    ExactRational::zero()
                };
                for use_ in native.uses(span) {
                    match use_ {
                        SurvivingNativeUse::Span(SurvivingNativeSpan {
                            current_span,
                            interval,
                        }) => {
                            if interval.contains(&parameter)? {
                                spans.push(*current_span);
                            }
                        },
                        SurvivingNativeUse::Point {
                            current_node,
                            parameter: actual,
                        } if *actual == parameter => nodes.push(*current_node as usize),
                        SurvivingNativeUse::SphericalPoint {
                            current_node,
                            station,
                        } if native.spherical_point_against(station, &parameter)?.is_eq() => {
                            nodes.push(*current_node as usize);
                        },
                        SurvivingNativeUse::Point { .. }
                        | SurvivingNativeUse::SphericalPoint { .. } => {},
                    }
                }
            }
            // Unknown clocks cannot exclude a contact's current carrier family.
            // These names lend candidates only; the ordinary matcher still owns
            // genuine point identity and the requested Root parameter.
            for candidate in inputs
                .contacts
                .iter()
                .flat_map(|(span, _)| native.unresolved_candidates(*span))
                .chain(native.unnamed_candidates())
            {
                match candidate {
                    NativeProjectionCandidate::Span(span) => spans.push(*span),
                    NativeProjectionCandidate::Node(node) => nodes.push(*node as usize),
                }
            }
        }
        spans.sort_unstable();
        spans.dedup();
        nodes.sort_unstable();
        nodes.dedup();
        Ok((spans, nodes))
    }
}

/// Prepare complete candidate families, retaining unresolved Cartesian nominees.
///
/// Cartesian node correspondence first checks the same requested Root names.
/// Angular endpoint candidacy instead uses geometric endpoint receipts, so
/// incomplete angular correspondence cannot be bounded by those field names.
pub(super) fn collect(
    source: &impl OriginalGeometryProjection,
    original: &OriginalSource,
    selection: &CellSelection,
) -> Result<Option<PointLocusFacts>> {
    #[cfg(test)]
    super::ProjectionWork::record(|work| &mut work.root_preparations);
    let mut facts = PointLocusFacts {
        inputs: BTreeMap::new(),
    };
    // The same arena lends its original node names directly. Derived views
    // require the independent current correspondence below.
    let native_selection = super::same_native_drawing(source, original).then_some(selection);
    let complete = match original {
        OriginalSource::Planar(original) => {
            original_points(original.as_ref(), &mut facts, native_selection)?
        },
        OriginalSource::Chart(original) => {
            original_points(original.as_ref(), &mut facts, native_selection)?
        },
        OriginalSource::Spherical(original) => {
            original_points(original.as_ref(), &mut facts, native_selection)?
        },
    };
    if !complete {
        return Ok(None);
    }
    if native_selection.is_none() {
        for (node, selected) in selection.nodes.iter().copied().enumerate() {
            #[cfg(test)]
            super::ProjectionWork::record(|work| &mut work.candidates);
            if !selected {
                continue;
            }
            let current = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
            let state = source.visit_node_originals(original, current, &mut |location| {
                if let OriginalGeometryLocation::Root { root, .. } = location
                    && supports_root(original.catalog().source_root(root))?
                {
                    facts.inputs.entry(root).or_default().nodes.push(node);
                }
                Ok(())
            })?;
            if !matches!(state, OriginalSampleProjection::Complete) {
                if !matches!(original.catalog().domain, TopologyDomain::Cartesian) {
                    return Ok(None);
                }
                for root in source
                    .request_nodes(&[current], CoordinateAxes::XY)?
                    .into_iter()
                    .flat_map(|row| row.requests.into_iter().map(|request| request.root()))
                {
                    if supports_root(original.catalog().source_root(root))? {
                        facts.inputs.entry(root).or_default().nodes.push(node);
                    }
                }
            }
        }
    }
    for inputs in facts.inputs.values_mut() {
        inputs.contacts.sort_unstable();
        inputs.contacts.dedup();
        inputs.nodes.sort_unstable();
        inputs.nodes.dedup();
    }
    Ok(Some(facts))
}

/// Retain native contact names of genuine original point-locus endpoint images.
fn original_points(
    original: &impl RegionSource,
    facts: &mut PointLocusFacts,
    native_selection: Option<&CellSelection>,
) -> Result<bool> {
    for node in 0..original.node_count() {
        #[cfg(test)]
        super::ProjectionWork::record(|work| &mut work.candidates);
        let node = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
        let mut roots = original
            .request_nodes(&[node], CoordinateAxes::XY)?
            .into_iter()
            .flat_map(|row| row.requests.into_iter().map(|request| request.root()))
            .collect::<Vec<_>>();
        roots.sort_unstable();
        roots.dedup();
        for root in roots {
            if !supports_root(original.source_catalog().source_root(root))? {
                continue;
            }
            if !original
                .original_endpoints(node, root)?
                .into_iter()
                .any(std::convert::identity)
            {
                return Ok(false);
            }
            let inputs = facts.inputs.entry(root).or_default();
            if native_selection.is_some_and(|selection| selection.node_selected(node as usize)) {
                inputs.nodes.push(node as usize);
            }
            for dart in original.incident_darts(node) {
                let span = (dart / 2) as usize;
                for (end, endpoint) in original.span_nodes(span).into_iter().enumerate() {
                    if endpoint != node {
                        continue;
                    }
                    inputs.contacts.push((span, end != 0));
                }
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{GeographicFrame, RetainedChartDisplacement};
    use crate::geometry::{Point, SourceCurve};

    #[test]
    fn retained_chart_lap_keeps_its_curve_despite_equal_endpoint_records() {
        let frame = GeographicFrame::crs84();
        let longitude = frame.longitude().canonicalize(0.0).unwrap();
        let root = RootSourceData::ChartEdge {
            frame: &frame,
            points: [Point::new_raw_xy(0.0, 0.0); 2],
            longitude: Some(RetainedChartDisplacement::from_native_endpoints(
                [longitude; 2],
                1,
            )),
        };
        let sampler = SourceCurve::<crate::crs::GeodesicMetric>::from_root(root, None).unwrap();
        assert_eq!(
            sampler.sample_xy(0.25).unwrap(),
            Point::new_raw_xy(90.0, 0.0),
            "the actual held branch moves through a quarter turn"
        );
        assert!(
            !supports_root(Some(root)).unwrap(),
            "equal records cannot restrict a complete lap to endpoint candidates"
        );
    }
}
