//! Source-owned execution-input versus logical-drawing restriction.
//!
//! Declared Cartesian affine sampler laws carry a correlated displacement collar
//! into logical restriction. A complete input cover can exclude a whole piece;
//! unavailable laws retain their pieces and named paired interfaces. Every result
//! still needs actual-input admission. Unpaired native sources lend clear
//! selected-face rectangles or surviving meridian intervals through their owner.

use super::super::sampling::geometry_use_position_bounds;
use super::super::sewing::SewnSpanImage;
use super::super::source_location::SourceSampleParameter;
use super::restriction::{CurrentPieceRestriction, CurrentSourceWindows};
use super::{
    BankSite, Bounds, DerivedBankView, LocatedPiece, RegionSource, SourceSiteSampler as _,
    SourceView, SpanSampling, hull_bounds,
};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::{CoordinateAxes, ExactRational, SourceCurve, TopologyDomain};

/// An execution-input request never grants domain, branch or guard admission.
pub(in crate::geometry::space_conversion::regions) enum CurrentInputRestriction {
    /// No source drawing needs replacement. Inspect its actual input uses.
    ///
    /// In particular, this retains a displaced component whose logical support
    /// cannot yet be trimmed by the input windows. It proves neither absence nor
    /// that its input images fit the requested target.
    Unchanged,
    /// A conservative candidate over the SAME current bank.
    ///
    /// Rebuild common source preparation with deferred actual-input obligations;
    /// inspect all resulting geometry, independent fields and newly made guards
    /// before eager mapping. Input-window regularity alone is insufficient.
    Replace(CurrentSourceWindows),
}

/// Actual-input relation while a connected component's clipping collar is joined.
enum PieceInputLaw {
    /// An unavailable affine law keeps the component's existing drawing.
    Preserve,
    /// Whole-piece Cartesian displacement before adding execution rounding.
    Cartesian(ExactRational),
    /// A complete actual-input cover misses every requested window.
    Discard,
}

/// Phase-local law and adjacency of one admitted pre-sewing piece.
struct PieceInputState {
    law: PieceInputLaw,
    adjacent: Vec<usize>,
    visited: bool,
}

impl PieceInputState {
    /// Read one entry in the same pre-sewing order as the issuing piece directory.
    #[expect(
        clippy::indexing_slicing,
        reason = "piece ordinals are issued by that directory or by this same scratch column"
    )]
    const fn at(states: &mut [Self], piece: usize) -> &mut Self {
        &mut states[piece]
    }
}

impl<C: RegionSource> SourceView<C> {
    /// Restrict execution-input demand without treating it as logical coordinates.
    ///
    /// A whole-carrier Cartesian affine law permits conservative logical clipping.
    /// Unknown pieces, and pieces paired to them by actual sewn spans,
    /// remain intact unless a complete actual-input cover proves exclusion. A
    /// missing chart or position never excludes a use. None denotes an ordinary native
    /// view, whose existing original-source restriction owner remains responsible.
    pub(in crate::geometry::space_conversion::regions) fn current_input_restriction(
        &self,
        windows: &[Bounds],
    ) -> Result<Option<CurrentInputRestriction>> {
        let Self::Banked(source) = self else {
            return Ok(None);
        };
        // Only the Cartesian cover below consumes straight input images.
        let images = matches!(
            source.source.source_catalog().domain,
            TopologyDomain::Cartesian
        )
        .then(|| source.cells.input_span_images());
        let mut states = Vec::with_capacity(source.pieces.len());
        for part in &source.pieces {
            let cover = images
                .as_deref()
                .map(|images| source.piece_input_cover(part, images))
                .transpose()?
                .flatten();
            let excluded = cover.is_some_and(|cover| {
                windows.iter().all(|window| {
                    cover.maxx() < window.minx()
                        || cover.minx() > window.maxx()
                        || cover.maxy() < window.miny()
                        || cover.miny() > window.maxy()
                })
            });
            let law = if excluded {
                PieceInputLaw::Discard
            } else if let Some(displacement) = source.piece_input_displacement(part)? {
                PieceInputLaw::Cartesian(displacement)
            } else {
                PieceInputLaw::Preserve
            };
            states.push(PieceInputState {
                law,
                adjacent: Vec::new(),
                visited: false,
            });
        }
        // A preserved side cannot be paired with a newly shortened counterpart.
        // These are actual named pairs, never reader or coordinate components.
        for &[first, last] in source.cells.paired_sides() {
            let [left, right] = [first, last]
                .map(|dart| LocatedPiece::span_ordinal(&source.pieces, (dart / 2) as usize));
            PieceInputState::at(&mut states, left).adjacent.push(right);
            PieceInputState::at(&mut states, right).adjacent.push(left);
            // The sewing program already identifies this pair. Coordinate
            // equality only checks that its two *declared* affine gauges agree;
            // it never discovers a pair or transfers another side's parameter.
            let ends = |dart| -> Result<_> {
                let (part, dart) = DerivedBankView::input_dart_piece(&source.pieces, dart);
                let nodes = part.piece.view.span_nodes((dart / 2) as usize);
                let first = part.piece.view.source_exact_site(nodes[0])?;
                let last = part.piece.view.source_exact_site(nodes[1])?;
                Ok(if dart & 1 == 0 {
                    [first, last]
                } else {
                    [last, first]
                })
            };
            if ends(first)? != ends(last ^ 1)? {
                PieceInputState::at(&mut states, left).law = PieceInputLaw::Preserve;
                PieceInputState::at(&mut states, right).law = PieceInputLaw::Preserve;
            }
        }
        // One collar and one window schedule per connected named interface.
        // Taking the union before clipping makes both sides nominate the same
        // source contacts; no discarded side can silently erase its peer's tie.
        let mut component = Vec::new();
        let mut pending = Vec::new();
        for start in 0..states.len() {
            if PieceInputState::at(&mut states, start).visited {
                continue;
            }
            pending.push(start);
            let mut preserve = false;
            let mut has_cartesian = false;
            let mut displacement = ExactRational::zero();
            while let Some(piece) = pending.pop() {
                let state = PieceInputState::at(&mut states, piece);
                if std::mem::replace(&mut state.visited, true) {
                    continue;
                }
                component.push(piece);
                match &state.law {
                    PieceInputLaw::Preserve => preserve = true,
                    PieceInputLaw::Cartesian(collar) => {
                        has_cartesian = true;
                        if displacement.try_cmp(collar)?.is_lt() {
                            displacement = collar.clone();
                        }
                    },
                    PieceInputLaw::Discard => {},
                }
                pending.extend(state.adjacent.iter().copied());
            }
            preserve |= displaced_windows(windows, &displacement)?.is_none();
            for &piece in &component {
                PieceInputState::at(&mut states, piece).law = if preserve {
                    PieceInputLaw::Preserve
                } else if !has_cartesian {
                    PieceInputLaw::Discard
                } else {
                    PieceInputLaw::Cartesian(displacement.clone())
                };
            }
            component.clear();
        }
        let mut actions = states
            .iter_mut()
            .map(|state| {
                Ok(
                    match std::mem::replace(&mut state.law, PieceInputLaw::Preserve) {
                        PieceInputLaw::Preserve => CurrentPieceRestriction::Preserve,
                        PieceInputLaw::Discard => CurrentPieceRestriction::Discard,
                        PieceInputLaw::Cartesian(displacement) => {
                            CurrentPieceRestriction::Cartesian(
                                displaced_windows(windows, &displacement)?
                                    .expect("nonfinite collars preserve their named component"),
                            )
                        },
                    },
                )
            })
            .collect::<Result<Vec<_>>>()?;
        for ((part, action), state) in source.pieces.iter().zip(&mut actions).zip(states) {
            if !matches!(action, CurrentPieceRestriction::Preserve)
                || !state.adjacent.is_empty()
                || !part.piece.bindings.is_empty()
                || !part.piece.approach_spans.is_empty()
            {
                continue;
            }
            let shared_node = (0..part.piece.view.node_count()).any(|node| {
                #[expect(clippy::indexing_slicing, reason = "the piece offset maps its admitted node into this bank's pre-sewing image column")]
                let current = source.node_images[part.input_node(node as u32) as usize];
                source.node_origins(current).len() > 1
            });
            if shared_node {
                continue;
            }
            if let SourceView::Banked(view) = &part.piece.view
                && let Some(drawing) = view.prepare_current_windows(windows)?
            {
                *action = CurrentPieceRestriction::Native(drawing);
            }
        }
        let mut changed = false;
        for (part, action) in source.pieces.iter().zip(&actions) {
            match action {
                CurrentPieceRestriction::Preserve => {},
                CurrentPieceRestriction::Discard => {
                    changed |= part.piece.view.node_count() != 0
                        || part.piece.view.span_count() != 0
                        || part.piece.view.face_count() != 1;
                },
                CurrentPieceRestriction::Native(_) => changed = true,
                CurrentPieceRestriction::Cartesian(logical) => {
                    let SourceView::Native(view) = &part.piece.view else {
                        unreachable!("a declared affine Cartesian chart was proved");
                    };
                    changed |= !view.domains_within_windows(logical)?;
                },
            }
        }
        Ok(Some(if changed {
            CurrentInputRestriction::Replace(CurrentSourceWindows::new(actions))
        } else {
            CurrentInputRestriction::Unchanged
        }))
    }
}

impl<C: RegionSource> DerivedBankView<C> {
    /// Complete Cartesian input cover for exclusion, including independent fields.
    ///
    /// Native logical boundaries also enclose bounded source-face interiors.
    /// Existing whole-interval recipe covers include every authentic sewn use and
    /// one-sided endpoint band; literal field positions remain separate. Unknown
    /// or nonfinite covers retain the piece, never establish empty support.
    fn piece_input_cover(
        &self,
        part: &super::LocatedPiece<C>,
        images: &[Option<SewnSpanImage>],
    ) -> Result<Option<Bounds>> {
        if part.piece.view.selected_face(0) || !matches!(&part.piece.view, SourceView::Native(_)) {
            return Ok(None);
        }
        let mut cover = None;
        for node in 0..part.piece.view.node_count() {
            let node = node as u32;
            let logical = part.piece.view.source_exact_site(node)?;
            if !include_exact_box(&mut cover, &logical, &logical)? {
                return Ok(None);
            }
            let sampler = part.piece.site_sampler(self.source.as_ref(), node);
            let Some(bounds) = geometry_use_position_bounds(&sampler)? else {
                return Ok(None);
            };
            if !include_exact_box(&mut cover, &bounds.lower, &bounds.upper)? {
                return Ok(None);
            }
            match part.piece.bindings.get(&node) {
                Some(BankSite::Carrier(binding)) => {
                    for field in &binding.fields {
                        if !include_exact_box(&mut cover, &field.position, &field.position)? {
                            return Ok(None);
                        }
                    }
                },
                Some(BankSite::Guard(_)) => {},
                None => {
                    let row = part
                        .piece
                        .view
                        .request_nodes(&[node], CoordinateAxes::XY)?
                        .pop()
                        .expect("one current node supplies one source request row");
                    let mut complete = true;
                    part.piece.view.visit_node_field_sources(
                        node,
                        &row.requests,
                        |_, position| {
                            let position = [position.x, position.y].map(ExactRational::from_f64);
                            complete &= include_exact_box(&mut cover, &position, &position)?;
                            Ok(())
                        },
                    )?;
                    if !complete {
                        return Ok(None);
                    }
                },
            }
        }
        let first = part.offset.span as usize;
        let count = part.piece.view.span_count();
        #[expect(
            clippy::indexing_slicing,
            reason = "the located piece owns this contiguous pre-sewing span range in the image column"
        )]
        let images = &images[first..first.wrapping_add(count)];
        for image in images {
            let Some(image) = image else {
                // Without a positive input image this cover cannot authorize exclusion.
                return Ok(None);
            };
            let dart = (image.span() as u32).wrapping_mul(2);
            let mut include_family = |sampling,
                                      parameters: [super::ExactRational; 2]|
             -> Result<bool> {
                let limits = [
                    SourceSampleParameter::Event {
                        end: false,
                        parameter: parameters[0].clone(),
                    },
                    SourceSampleParameter::Event {
                        end: true,
                        parameter: parameters[1].clone(),
                    },
                ];
                let Some(bounds) = self
                    .source_interval_coordinate_cover(dart, sampling, [&limits[0], &limits[1]])?
                else {
                    return Ok(false);
                };
                cover = Some(cover.map_or(bounds, |old| hull_bounds(old, bounds)));
                Ok(true)
            };
            if !include_family(SpanSampling::Native, [
                super::ExactRational::zero(),
                super::ExactRational::one(),
            ])? {
                return Ok(None);
            }
            for (root, _) in self.source_intervals(dart)? {
                let Some(RootSourceData::PlanarEdge(_)) = self.source_catalog().source_root(root)
                else {
                    return Ok(None);
                };
                let Some(first) = self.span_endpoint_parameter(dart, false, root)? else {
                    return Ok(None);
                };
                let Some(last) = self.span_endpoint_parameter(dart, true, root)? else {
                    return Ok(None);
                };
                if !include_family(SpanSampling::Original(root), [first, last])? {
                    return Ok(None);
                }
            }
        }
        Ok(cover)
    }

    /// Bound displacement under declared affine laws, never by whole-span subtraction.
    ///
    /// Cartesian native carriers and derived straight guards are affine in their
    /// own fractions. Original PlanarEdge recipes are affine in exact root
    /// parameters. Their admitted directed endpoint parameters determine those
    /// whole laws. Each endpoint enclosure is compared with *its own* logical
    /// site. An approach's nearest projection is nonexpansive: distance to its
    /// segment is at most the endpoint L1 collar. A representative may first move
    /// by D, then project onto another named side at distance at most 2D, so 3D
    /// encloses every independently evaluated side. Face interiors retain the
    /// native source domain; this does not interpolate a face map from endpoints.
    fn piece_input_displacement(
        &self,
        part: &super::LocatedPiece<C>,
    ) -> Result<Option<ExactRational>> {
        if !matches!(
            self.source.source_catalog().domain,
            TopologyDomain::Cartesian
        ) {
            return Ok(None);
        }
        let SourceView::Native(view) = &part.piece.view else {
            return Ok(None);
        };
        let mut displacement = ExactRational::zero();
        let mut include = |logical: &[ExactRational; 2],
                           point: &[ExactRational; 2]|
         -> Result<()> {
            let mut distance = ExactRational::zero();
            for (point, logical) in point.iter().zip(logical) {
                let difference = point.try_subtract(logical)?;
                distance =
                    distance.try_add(&if difference.try_cmp(&ExactRational::zero())?.is_lt() {
                        ExactRational::zero().try_subtract(&difference)?
                    } else {
                        difference
                    })?;
            }
            if displacement.try_cmp(&distance)?.is_lt() {
                displacement = distance;
            }
            Ok(())
        };
        for node in 0..view.node_count() {
            let node = node as u32;
            let logical = view.source_exact_site(node)?;
            let sampler = part.piece.site_sampler(self.source.as_ref(), node);
            let Some(bounds) = geometry_use_position_bounds(&sampler)? else {
                return Ok(None);
            };
            include(&logical, &bounds.lower)?;
            include(&logical, &bounds.upper)?;
            include(&logical, &[
                bounds.lower[0].clone(),
                bounds.upper[1].clone(),
            ])?;
            include(&logical, &[
                bounds.upper[0].clone(),
                bounds.lower[1].clone(),
            ])?;
            include(&logical, &sampler.sample_exact_xy()?)?;
            match part.piece.bindings.get(&node) {
                Some(BankSite::Carrier(binding)) => {
                    for field in &binding.fields {
                        include(&logical, &field.position)?;
                    }
                },
                Some(BankSite::Guard(_)) => {},
                None => {
                    let row = view
                        .request_nodes(&[node], CoordinateAxes::XY)?
                        .pop()
                        .expect("one current node supplies one source request row");
                    view.visit_node_field_sources(node, &row.requests, |_, position| {
                        include(
                            &logical,
                            &[position.x, position.y].map(ExactRational::from_f64),
                        )
                    })?;
                },
            }
        }
        for span in 0..view.span_count() {
            let dart = (span as u32).wrapping_mul(2);
            let nodes = view.span_nodes(span);
            let logical = [
                view.source_exact_site(nodes[0])?,
                view.source_exact_site(nodes[1])?,
            ];
            if !part.piece.approach_spans.contains(&span) {
                let Some(super::super::source_placement::grid::SourceGridCurve::Literal(points)) =
                    view.native_grid_curve((span as u32).wrapping_mul(2))?
                else {
                    return Ok(None);
                };
                if points != logical {
                    return Ok(None);
                }
            }
            for (root, _) in view.source_intervals(dart)? {
                let Some(data @ RootSourceData::PlanarEdge(_)) =
                    self.source_catalog().source_root(root)
                else {
                    return Ok(None);
                };
                let Some(first) = view.span_endpoint_parameter(dart, false, root)? else {
                    return Ok(None);
                };
                let Some(last) = view.span_endpoint_parameter(dart, true, root)? else {
                    return Ok(None);
                };
                if first == last {
                    return Ok(None);
                }
                let curve = SourceCurve::<GeodesicMetric>::from_root(data, None)?;
                if curve.sample_exact_xy(&first)? != logical[0]
                    || curve.sample_exact_xy(&last)? != logical[1]
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(
            displacement.try_product(&ExactRational::from_f64(3.0))?,
        ))
    }
}

/// Pull input rectangles back through a proved pointwise Cartesian collar.
///
/// A scalar input is rounded before native execution. One neighbouring input
/// value on each side encloses that rounding cell; rational expansion then
/// preserves the correlated source displacement without cancellation.
pub(super) fn displaced_windows(
    windows: &[Bounds],
    displacement: &ExactRational,
) -> Result<Option<Vec<Bounds>>> {
    let mut result = Vec::with_capacity(windows.len());
    for window in windows {
        let lower = [window.minx(), window.miny()].map(f64::next_down);
        let upper = [window.maxx(), window.maxy()].map(f64::next_up);
        if !lower.into_iter().chain(upper).all(f64::is_finite) {
            return Ok(None);
        }
        let expand = |lower, upper| -> Result<_> {
            let lo = ExactRational::from_f64(lower)
                .try_subtract(displacement)?
                .outward_bounds()?
                .0;
            let hi = ExactRational::from_f64(upper)
                .try_add(displacement)?
                .outward_bounds()?
                .1;
            Ok([lo, hi])
        };
        let [lower_x, lower_y] = lower;
        let [upper_x, upper_y] = upper;
        let [min_x, max_x] = expand(lower_x, upper_x)?;
        let [min_y, max_y] = expand(lower_y, upper_y)?;
        if ![min_x, min_y, max_x, max_y].into_iter().all(f64::is_finite) {
            return Ok(None);
        }
        result.push(Bounds::new_raw(min_x, min_y, max_x, max_y));
    }
    Ok(Some(result))
}

/// Include exact source positioning without silently truncating an infinite bound.
fn include_exact_box(
    cover: &mut Option<Bounds>,
    lower: &[super::ExactRational; 2],
    upper: &[super::ExactRational; 2],
) -> Result<bool> {
    let limits = [
        lower[0].outward_bounds()?.0,
        lower[1].outward_bounds()?.0,
        upper[0].outward_bounds()?.1,
        upper[1].outward_bounds()?.1,
    ];
    if !limits.into_iter().all(f64::is_finite) {
        return Ok(false);
    }
    let bounds = Bounds::new_raw(limits[0], limits[1], limits[2], limits[3]);
    *cover = Some(cover.map_or(bounds, |old| hull_bounds(old, bounds)));
    Ok(true)
}
