//! Consume current source restrictions over the same original authority.
//!
//! Each piece is clipped in its own current domain. Contacts and opposite sides
//! compose the current sewn fibers, never coincident coordinates or original IDs.

use std::collections::{BTreeMap, BTreeSet};

use super::super::sampling::geometry_use_position_bounds;
use super::super::source_location::SourceSampleParameter;
use super::super::window::WindowSourceSite;
use super::parameters::InputParameterSampler;
use super::restriction::CurrentPieceRestriction;
use super::{
    BankAssembly, BankDart, BankNode, BankPiece, BankSite, DerivedBankView, ExactRational,
    GuardSiteSample, RegionSource, SourcePositionBounds, SourceSiteSampler as _, SourceView,
    SpanSampling, WindowSource,
};
use crate::collections::{HashMap, collection_hash_state};
use crate::error::Result;
#[cfg(test)]
use crate::geometry::Bounds;
use crate::geometry::GeometryErrorKind;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::segments::ordering::try_sort_by;

/// A contact belongs to an existing current node or the interior of its span.
#[derive(PartialEq, Eq, Hash)]
enum Contact {
    /// Existing current incidence, including already-sewn aliases.
    Node(u32),
    /// A genuine exact interior parameter on one current sewn carrier.
    Span(usize, ExactRational),
}

/// A retained portion of one old EVEN input span, in that span's exact gauge.
struct Fragment {
    /// New local EVEN dart before restoring the old paired-side orientation.
    output: BankDart,
    /// Directed limits on the old EVEN input carrier.
    limits: [ExactRational; 2],
}

impl<C: RegionSource> DerivedBankView<C> {
    /// Restrict current straight pieces and compose their existing sewing program.
    ///
    /// All immediate ancestry is flattened before attaching the same C. Surviving
    /// sparse endpoint bindings move intact; new guards carry only geometry and
    /// complete source positioning. This operation performs no target execution.
    #[cfg(test)]
    pub(super) fn restrict_windows(self, windows: &[Bounds]) -> Result<Self> {
        self.restrict_piece_windows(|_| CurrentPieceRestriction::Cartesian(windows.to_vec()))
    }

    /// Consume only issued straight or native-interval restriction laws.
    pub(super) fn restrict_piece_windows(
        self,
        mut action: impl FnMut(usize) -> CurrentPieceRestriction,
    ) -> Result<Self> {
        let Self {
            source,
            pieces,
            cells,
            node_images,
            node_uses,
        } = self;
        drop(node_uses);
        let input_images = cells.input_span_images();
        let mut fragments: Vec<Vec<Fragment>> = std::iter::repeat_with(Vec::new)
            .take(input_images.len())
            .collect();
        let mut assembly = BankAssembly::disjoint(Vec::with_capacity(pieces.len()));
        let mut contacts = HashMap::with_hasher(collection_hash_state()?.clone());
        for (piece_index, part) in pieces.into_iter().enumerate() {
            let old = part.piece;
            #[expect(
                clippy::indexing_slicing,
                reason = "piece ancestry and local nodes map to this bank assembly's retained input node column"
            )]
            let node_image = |node: u32| node_images[part.offset.node.wrapping_add(node) as usize];
            let action = action(piece_index);
            if matches!(action, CurrentPieceRestriction::Preserve) {
                for node in 0..old.view.node_count() {
                    let node = node as u32;
                    let current = node_image(node);
                    let site = BankNode {
                        piece: piece_index,
                        node,
                    };
                    contacts
                        .entry(Contact::Node(current))
                        .and_modify(|first| {
                            assembly.nodes.push([*first, site]);
                        })
                        .or_insert(site);
                }
                let first = part.offset.span as usize;
                let inputs = first..first.wrapping_add(old.view.span_count());
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the piece's admitted global span range names both the input images and aligned fragment rows"
                )]
                let (images, retained) = (&input_images[inputs.clone()], &mut fragments[inputs]);
                for (span, (image, row)) in images.iter().zip(retained).enumerate() {
                    let output = BankDart {
                        piece: piece_index,
                        dart: (span as u32).wrapping_mul(2),
                    };
                    if image.is_some() {
                        row.push(Fragment {
                            output,
                            limits: [ExactRational::zero(), ExactRational::one()],
                        });
                    } else {
                        // The unchanged input still belongs to the same named node fiber.
                        assembly.collapsed.push(output);
                    }
                }
                assembly.pieces.push(old);
                continue;
            }
            if let CurrentPieceRestriction::Native(drawing) = action {
                let SourceView::Banked(view) = old.view else {
                    unreachable!("the current native source owner issued this replacement");
                };
                let (view, previous) = view.restrict_current(drawing);
                for (node, previous) in previous.into_iter().enumerate() {
                    if let Some(previous) = previous {
                        let current = node_image(previous);
                        let site = BankNode {
                            piece: piece_index,
                            node: node as u32,
                        };
                        contacts
                            .entry(Contact::Node(current))
                            .and_modify(|first| {
                                assembly.nodes.push([*first, site]);
                            })
                            .or_insert(site);
                    }
                }
                assembly.pieces.push(BankPiece {
                    view: SourceView::Banked(view),
                    bindings: BTreeMap::new(),
                    approach_spans: BTreeSet::new(),
                });
                continue;
            }
            let SourceView::Native(view) = &old.view else {
                return Err(GeometryErrorKind::message(
                    "a current straight restriction requires its issued source law",
                ));
            };
            let selection = old.project_original_support(old.view.selected_cells());
            let requested = match &action {
                CurrentPieceRestriction::Discard => &[][..],
                CurrentPieceRestriction::Cartesian(windows) => windows,
                CurrentPieceRestriction::Preserve => unreachable!("preserved above"),
                CurrentPieceRestriction::Native(_) => unreachable!("restricted above"),
            };
            let clipped = view.restrict_windows(requested, &selection)?;
            let mut bindings = std::collections::BTreeMap::new();
            let mut retained = Vec::new();
            for node in 0..clipped.node_count() {
                let node = node as u32;
                let location = clipped.source_site_location(node)?;
                let contact = match &location {
                    WindowSourceSite::Node(parent) => Some(Contact::Node(node_image(*parent))),
                    WindowSourceSite::Span { dart, parameter } => {
                        let input = part.offset.span.wrapping_add(dart / 2) as usize;
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the retained straight source issues its original piece-local span"
                        )]
                        let image = input_images[input];
                        let Some(image) = image else {
                            return Err(GeometryErrorKind::message(
                                "a straight input restriction must name a surviving source span",
                            ));
                        };
                        let span = image.span();
                        let parameter = if image.reversed() ^ (dart & 1 != 0) {
                            ExactRational::one().try_subtract(parameter)?
                        } else {
                            parameter.clone()
                        };
                        let ends = cells.span_nodes(span);
                        Some(if parameter.is_zero() {
                            Contact::Node(ends[0])
                        } else if parameter.is_one() {
                            Contact::Node(ends[1])
                        } else {
                            Contact::Span(span, parameter)
                        })
                    },
                    WindowSourceSite::Guard => None,
                };
                if let Some(contact) = contact {
                    let site = BankNode {
                        piece: piece_index,
                        node,
                    };
                    contacts
                        .entry(contact)
                        .and_modify(|first| {
                            assembly.nodes.push([*first, site]);
                        })
                        .or_insert(site);
                }
                match location {
                    WindowSourceSite::Node(parent) => retained.push((node, parent)),
                    WindowSourceSite::Span { dart, parameter }
                        if old.approach_spans.contains(&((dart / 2) as usize))
                            || old.view.source_span_cell((dart / 2) as usize).is_none() =>
                    {
                        let parameter = SourceSampleParameter::Parameter(parameter);
                        let sampler = InputParameterSampler {
                            piece: &old,
                            source: source.as_ref(),
                            dart,
                            sampling: SpanSampling::Native,
                            parameter: &parameter,
                        };
                        bindings.insert(
                            node,
                            BankSite::Guard(GuardSiteSample::at(
                                sampler.sample_exact_xy()?,
                                geometry_use_position_bounds(&sampler)?,
                            )),
                        );
                    },
                    WindowSourceSite::Span { .. } => {},
                    WindowSourceSite::Guard => {
                        let point = clipped.source_exact_site(node)?;
                        bindings.insert(
                            node,
                            BankSite::Guard(GuardSiteSample::at(
                                point.clone(),
                                Some(SourcePositionBounds {
                                    lower: point.clone(),
                                    upper: point,
                                }),
                            )),
                        );
                    },
                }
            }
            let mut approach_spans = std::collections::BTreeSet::new();
            for span in 0..clipped.span_count() {
                if let Some((parent, mut limits)) = clipped.source_span_interval(span)? {
                    let old_span = (parent / 2) as usize;
                    if old.approach_spans.contains(&old_span) {
                        approach_spans.insert(span);
                    }
                    if parent & 1 != 0 {
                        for parameter in &mut limits {
                            *parameter = ExactRational::one().try_subtract(parameter)?;
                        }
                    }
                    let input = part.offset.span.wrapping_add(parent / 2) as usize;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the restriction's parent span is in the same bank input census as these fragment rows"
                    )]
                    let row = &mut fragments[input];
                    row.push(Fragment {
                        output: BankDart {
                            piece: piece_index,
                            dart: (span as u32).wrapping_mul(2),
                        },
                        limits,
                    });
                } else {
                    // A new closure connects actual current endpoint recipes.
                    approach_spans.insert(span);
                }
            }
            let (_, drawing) = clipped.into_drawing();
            let BankPiece {
                view,
                bindings: mut old_bindings,
                approach_spans: old_approaches,
            } = old;
            let SourceView::Native(view) = view else {
                unreachable!("the current straight piece was borrowed above");
            };
            let (_, parent) = view.into_drawing();
            let drawing = drawing.flatten_ancestry(
                &parent,
                |node| old_bindings.contains_key(&node),
                |span| old_approaches.contains(&span),
            );
            for (node, parent) in retained {
                if let Some(binding) = old_bindings.remove(&parent) {
                    bindings.insert(node, binding);
                }
            }
            drop((parent, old_bindings, old_approaches));
            assembly.pieces.push(BankPiece {
                view: SourceView::Native(WindowSource::from_drawing(
                    std::sync::Arc::clone(&source),
                    drawing,
                )),
                bindings,
                approach_spans,
            });
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "paired sides name original input darts in the same span census as the fragments"
        )]
        let fragment_row = |dart: u32| fragments[(dart / 2) as usize].as_slice();
        for &[first, last] in cells.paired_sides() {
            let left = directed_fragments(fragment_row(first), first, false)?;
            let right = directed_fragments(fragment_row(last), last, true)?;
            if left.len() != right.len()
                || left
                    .iter()
                    .zip(&right)
                    .any(|(a, b)| a.0 != b.0 || a.1 != b.1)
            {
                return Err(GeometryErrorKind::message(
                    "current source restriction lost an aligned paired-side fiber",
                ));
            }
            assembly
                .spans
                .extend(left.into_iter().zip(right).map(|(a, b)| [a.2, b.2]));
        }
        drop((contacts, fragments, input_images, node_images, cells));
        Self::build_shared(source, |_| Ok(assembly))
    }
}

/// Match opposite sides in one old directed gauge without changing side identity.
fn directed_fragments(
    fragments: &[Fragment],
    dart: u32,
    opposite: bool,
) -> Result<Vec<(ExactRational, ExactRational, BankDart)>> {
    let mut result = Vec::with_capacity(fragments.len());
    for fragment in fragments {
        let increasing = fragment.limits[0].try_cmp(&fragment.limits[1])?.is_lt();
        let mut limits = fragment.limits.clone();
        if (dart & 1 != 0) ^ opposite {
            for parameter in &mut limits {
                *parameter = ExactRational::one().try_subtract(parameter)?;
            }
        }
        if limits[0].try_cmp(&limits[1])?.is_gt() {
            limits.reverse();
        }
        result.push((limits[0].clone(), limits[1].clone(), BankDart {
            piece: fragment.output.piece,
            dart: fragment.output.dart ^ u32::from(!increasing) ^ (dart & 1),
        }));
    }
    try_sort_by(&mut result, |a, b| {
        Ok(a.0.try_cmp(&b.0)?.then(a.1.try_cmp(&b.1)?))
    })?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::GeographicFrame;
    use crate::geometry::space_conversion::regions::ConversionPrecision;
    use crate::geometry::space_conversion::regions::source_view::{
        SourceRestrictionDrawing, WindowClosure,
    };
    use crate::geometry::space_conversion::regions::spherical_window::SphericalWindowSource;
    use crate::geometry::topology::RetainedSphericalSource;
    use crate::geometry::{CoordinateAxes, ExpansionBudget, Polygon, Shape, SourceArcContext};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn preserving_a_closed_polar_piece_keeps_its_collapsed_input_spans() {
        let frame = GeographicFrame::crs84();
        let original = Arc::new(
            RetainedSphericalSource::build(&[Shape::Polygon(Polygon::full())], frame, None)
                .unwrap(),
        );
        let view = SphericalWindowSource::build(
            Arc::clone(&original),
            &[Bounds::new_raw(-180.0, 80.0, 180.0, 90.0)],
            CoordinateAxes::XY,
            &SourceArcContext::<GeodesicMetric>::cartesian(),
            &ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            },
            &mut ExpansionBudget::new("polar cap", "current window bank"),
        )
        .unwrap();
        let sewn = SourceRestrictionDrawing::Spherical(view)
            .into_banks(original, WindowClosure::CommonBank)
            .unwrap();
        let images = sewn.cells.input_span_images();
        assert!(
            images.iter().any(Option::is_none),
            "the actual source bank collapses pole guards"
        );
        let topology = (sewn.node_count(), sewn.span_count(), sewn.face_count());
        let rebuilt = sewn
            .restrict_piece_windows(|_| CurrentPieceRestriction::Preserve)
            .unwrap();
        assert_eq!(
            (
                rebuilt.node_count(),
                rebuilt.span_count(),
                rebuilt.face_count()
            ),
            topology
        );
        assert_eq!(
            rebuilt
                .cells
                .input_span_images()
                .iter()
                .filter(|image| image.is_none())
                .count(),
            images.iter().filter(|image| image.is_none()).count()
        );
    }
}
