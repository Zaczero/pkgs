//! Authentic native-input-piece sampling and straight source-guard corridors.
//!
//! Original curves approach a cut on their own carrier. Root-free guard samples
//! stay in the proved native source-input product, retain complete source
//! positioning bounds and never acquire original field or endpoint authority.

use super::super::coordinates::RegionPosition as _;
use super::super::sampling::{
    BankSiteSampler, GuardSiteSample, SourceBankSample, SourcePositionBounds, SourceSiteSampler,
};
use super::super::source_view::{BankPieceBindings, BankSite, BankSiteBinding, positioning_cover};
use super::super::window::WindowSource;
use super::super::{PositioningQuality, bank_accuracy, map_site_with_geometry};
use super::{ConversionPrecision, Error, RegionMapping, RegionSource, Result};
use crate::collections::iter_in_direction;
use crate::crs::{ForwardGridPartition, NativeInputProduct};
use crate::geometry::graph::CellTopology as _;
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::{Bounds, ExactRational, Point};

/// Exact source coordinates in the original Cartesian model's declared units.
type Position = [ExactRational; 2];

/// Source admission needs a guard's position in the actual target frame,
/// not a full mapper or its representation-specific image. Only a displaced
/// guard crosses this boundary; ordinary region mapping stays specialized.
pub(super) trait GuardProjection {
    fn project_guard(
        &self,
        guard: &dyn SourceSiteSampler,
        precision: &ConversionPrecision,
    ) -> Result<Position>;
    fn native_world_bounds(&self) -> bool;
}

impl<G: RegionMapping<Error = Error>> GuardProjection for G {
    fn project_guard(
        &self,
        guard: &dyn SourceSiteSampler,
        precision: &ConversionPrecision,
    ) -> Result<Position> {
        let quality = std::cell::Cell::new(PositioningQuality::default());
        map_site_with_geometry(&guard, *self, precision, &quality)?.positioning_coordinates()
    }

    fn native_world_bounds(&self) -> bool {
        G::Position::NATIVE_WORLD_BOUNDS && self.native_world_frame()
    }
}

/// The issued bank bounds this one-sided image, independently of the source carrier.
type ConditionalError<'a> = dyn Fn(Bounds, Point, &Position) -> Result<Option<ExactRational>> + 'a;

/// Native work which a smaller source motion can, or cannot yet, change.
#[derive(PartialEq)]
struct GuardSignature {
    input: [u64; 2],
    cover: [u64; 4],
    position: Position,
}

/// Whether positional refinement is useful before admitting the source motion.
#[expect(
    clippy::large_enum_variant,
    reason = "one local assessment returns its exact signature directly to the refinement owner without an intermediate allocation"
)]
enum GuardAssessment {
    /// The complete conditional image meets the requested positional objective.
    Qualified,
    /// A smaller source motion may narrow this native observation/enclosure.
    Refine(GuardSignature),
    /// This source recipe cannot currently lend its complete positioning cover.
    Unavailable,
}

/// Bind a complete issued source product with its reader's conditional range.
///
/// A coalesced product retains the same reader across independently qualified
/// C0 interfaces; the original partition still owns each stratum's domain.
pub(super) fn bind_grid<C: RegionSource>(
    source: &C,
    window: &WindowSource<impl RegionSource>,
    partition: &ForwardGridPartition<'_, '_>,
    product: NativeInputProduct,
    reader: Option<i32>,
    geometry: &dyn GuardProjection,
    precision: &ConversionPrecision,
) -> Result<Option<BankPieceBindings>> {
    bind(
        source,
        window,
        product,
        geometry,
        precision,
        &|cover, input, position| {
            // The source enclosure includes the logical cut's rounding cell,
            // whose closed endpoint can execute the neighboring stratum. This
            // is a conditional ONE-SIDED image query: only native inputs in
            // this issued product belong to the approached bank. Retain the
            // full source bracket on the sampler and in corridor clearance.
            let [west, south, east, north] = *product.bounds();
            let cover = Bounds::new_raw(
                cover.minx().max(west),
                cover.miny().max(south),
                cover.maxx().min(east),
                cover.maxy().min(north),
            );
            if cover.minx() > cover.maxx() || cover.miny() > cover.maxy() {
                return Ok(None);
            }
            let Some(local) = partition
                .coordinate_request()
                .forward_grid_partition(cover, input)?
            else {
                return Ok(None);
            };
            if !local.complete
                || local.lookup.identity() != partition.lookup.identity()
                || local.lookup.direction() != partition.lookup.direction()
                || local.lookup.candidate() != partition.lookup.candidate()
            {
                return Ok(None);
            }
            let mut maximum: Option<ExactRational> = None;
            for bound in local.cells.iter().filter(|bound| bound.reader == reader) {
                let Some(error) = bank_accuracy::squared_error(
                    position,
                    bound,
                    precision,
                    geometry.native_world_bounds(),
                )?
                else {
                    return Ok(None);
                };
                let replace = match &maximum {
                    Some(value) => error.try_cmp(value)?.is_gt(),
                    None => true,
                };
                if replace {
                    maximum = Some(error);
                }
            }
            Ok(maximum)
        },
    )
}

/// Bind one source product using its owner's conditional positioning enclosure.
///
/// The callback bounds this same one-sided bank; it supplies no coordinates or
/// original fields. Source motion, refinement and complete corridor clearance
/// have one owner for grid strata and native nomination products.
pub(super) fn bind<C: RegionSource>(
    source: &C,
    window: &WindowSource<impl RegionSource>,
    product: NativeInputProduct,
    geometry: &dyn GuardProjection,
    precision: &ConversionPrecision,
    conditional_error: &ConditionalError<'_>,
) -> Result<Option<BankPieceBindings>> {
    let mut result = BankPieceBindings::default();
    for node in 0..window.node_count() {
        let node = node as u32;
        let point = window.source_exact_site(node)?;
        let input = rounded(&point)?;
        if product.contains(input) {
            continue;
        }
        let mut binding: Option<BankSiteBinding> = None;
        for dart in window.incident_darts(node) {
            let Some(parent) = window.source_span_cell((dart / 2) as usize) else {
                continue;
            };
            let inside = window.sample_native_fraction(dart, &ExactRational::from_f64(0.5))?;
            if !product.contains(rounded(&inside)?) {
                // A constant-cut original cannot provide an off-root approach.
                // Its actual support is retained by its own native input bank.
                continue;
            }
            let parent = (parent as u32).wrapping_mul(2);
            let Some(approach) = carrier_approach(
                source,
                product,
                parent,
                &point,
                &inside,
                geometry,
                precision,
                conditional_error,
            )?
            else {
                return Ok(None);
            };
            if let Some(binding) = &mut binding {
                binding.include_original_uses(approach);
            } else {
                binding = Some(approach);
            }
        }
        let site = if let Some(binding) = binding {
            BankSite::Carrier(binding)
        } else {
            let input = product.guard_input(&point)?;
            let position = [input.x, input.y].map(ExactRational::from_f64);
            let bounds = SourcePositionBounds::from_points([point, position.clone()])?;
            let guard = GuardSiteSample::at(position, Some(bounds));
            BankSite::Guard(guard)
        };
        result.sites.insert(node, site);
    }

    for span in 0..window.span_count() {
        let dart = (span as u32).wrapping_mul(2);
        let midpoint = window.sample_native_fraction(dart, &ExactRational::from_f64(0.5))?;
        let original =
            window.source_span_cell(span).is_some() && product.contains(rounded(&midpoint)?);
        if !original {
            result.approach_spans.insert(span);
        }
    }

    let mut unresolved = std::collections::BTreeMap::new();
    loop {
        let mut refine = std::collections::BTreeSet::new();
        // Positioning of a shared geometry representative includes every
        // incident source use, not just the first carrier's earlier bound.
        for (&node, site) in &result.sites {
            let sampler = site.sampler(source);
            if !product.contains(sampler.sample_xy()?) {
                return Ok(None);
            }
            match assess_guard(&sampler, geometry, precision, conditional_error)? {
                GuardAssessment::Qualified => {
                    unresolved.remove(&node);
                },
                GuardAssessment::Refine(signature) => {
                    if unresolved.get(&node) == Some(&signature) {
                        // The native input/image enclosure no longer changes.
                        // This is unresolved positioning, not impossibility.
                        return Ok(None);
                    }
                    unresolved.insert(node, signature);
                    refine.insert(node);
                },
                GuardAssessment::Unavailable => return Ok(None),
            }
        }
        // Check every moved span, not only one edge or a moved endpoint. The
        // restriction contains all known original contacts on each boundary.
        for span in 0..window.span_count() {
            let nodes = window.span_nodes(span);
            if !nodes.iter().any(|node| result.sites.contains_key(node)) {
                continue;
            }
            let logical = [
                window.source_exact_site(nodes[0])?,
                window.source_exact_site(nodes[1])?,
            ];
            let approach = [
                sample_node(source, window, &result, nodes[0])?,
                sample_node(source, window, &result, nodes[1])?,
            ];
            let mut motions = Vec::new();
            for (node, logical) in nodes.into_iter().zip(&logical) {
                if let Some(site) = result.sites.get(&node) {
                    site.visit_approaches(source, |position| {
                        motions.push([logical.clone(), position]);
                        Ok(())
                    })?;
                }
            }
            if !clear_corridor(source, &logical, &approach, &motions)? {
                refine.extend(
                    nodes
                        .into_iter()
                        .filter(|node| result.sites.contains_key(node)),
                );
            }
        }
        if refine.is_empty() {
            return Ok(Some(result));
        }
        let mut advanced = false;
        for node in refine {
            let logical = window.source_exact_site(node)?;
            advanced |= result
                .sites
                .get_mut(&node)
                .expect("only an issued endpoint motion is refined")
                .narrow_approaches(source, &logical)?;
        }
        if !advanced {
            return Ok(None);
        }
    }
}

fn rounded(point: &Position) -> Result<Point> {
    Ok(Point::new_raw_xy(point[0].round()?, point[1].round()?))
}

fn sample_node(
    source: &impl RegionSource,
    window: &WindowSource<impl RegionSource>,
    bindings: &BankPieceBindings,
    node: u32,
) -> Result<Position> {
    bindings.sites.get(&node).map_or_else(
        || window.source_exact_site(node),
        |site| site.sampler(source).sample_exact_xy(),
    )
}

fn carrier_approach<C: RegionSource>(
    source: &C,
    product: NativeInputProduct,
    dart: u32,
    logical: &Position,
    inside: &Position,
    geometry: &dyn GuardProjection,
    precision: &ConversionPrecision,
    conditional_error: &ConditionalError<'_>,
) -> Result<Option<BankSiteBinding>> {
    let ends = [
        source.sample_native_fraction(dart, &ExactRational::zero())?,
        source.sample_native_fraction(dart, &ExactRational::one())?,
    ];
    let cut = project_rational_segment(&ends, logical)?;
    if interpolate_rational_segment(&ends, &cut)? != *logical {
        return Ok(None);
    }
    let mut parameter = project_rational_segment(&ends, inside)?;
    let lower = parameter.try_cmp(&cut)?.is_lt();
    let mut previous = None;
    loop {
        if parameter == cut {
            return Ok(None);
        }
        let sample = SourceBankSample {
            dart,
            cut: cut.clone(),
            parameter: parameter.clone(),
            bracket: if lower {
                [parameter.clone(), cut.clone()]
            } else {
                [cut.clone(), parameter.clone()]
            },
        };
        let sampler = BankSiteSampler {
            source,
            sample: &sample,
        };
        let input = sampler.sample_xy()?;
        if !product.contains(input) {
            return Ok(None);
        }
        match assess_guard(&sampler, geometry, precision, conditional_error)? {
            GuardAssessment::Qualified => {
                return BankSiteBinding::on_planar_carrier(source, sample);
            },
            GuardAssessment::Refine(signature) => {
                if previous.as_ref() == Some(&signature) {
                    return Ok(None);
                }
                previous = Some(signature);
            },
            GuardAssessment::Unavailable => return Ok(None),
        }
        parameter = parameter
            .try_add(&cut)?
            .try_product(&ExactRational::from_f64(0.5))?;
    }
}

fn assess_guard(
    guard: &impl SourceSiteSampler,
    geometry: &dyn GuardProjection,
    precision: &ConversionPrecision,
    conditional_error: &ConditionalError<'_>,
) -> Result<GuardAssessment> {
    let Some(cover) = positioning_cover(guard)? else {
        return Ok(GuardAssessment::Unavailable);
    };
    let position = geometry.project_guard(guard, precision)?;
    let input = guard.sample_xy()?;
    let tolerance = ExactRational::from_f64(precision.tolerance());
    let goal = tolerance.try_product(&tolerance)?;
    if let Some(error) = conditional_error(cover, input, &position)?
        && error.try_cmp(&goal)?.is_le()
    {
        return Ok(GuardAssessment::Qualified);
    }
    Ok(GuardAssessment::Refine(GuardSignature {
        input: [input.x.to_bits(), input.y.to_bits()],
        cover: [
            cover.minx().to_bits(),
            cover.miny().to_bits(),
            cover.maxx().to_bits(),
            cover.maxy().to_bits(),
        ],
        position,
    }))
}

/// Preserve all nonincident original constraints throughout the complete sweep.
///
/// The convex hull of the old and new ends encloses the complete linear sweep,
/// including nonconvex or crossing four-corner orderings. This is a clearance
/// enclosure, not a replacement guard. Original contacts may stay on the known
/// logical edge or named endpoint motions; unrelated constraints remain required.
fn clear_corridor(
    source: &impl RegionSource,
    logical: &[Position; 2],
    approach: &[Position; 2],
    motions: &[[Position; 2]],
) -> Result<bool> {
    if logical == approach {
        return Ok(true);
    }
    let corners = [
        logical[0].clone(),
        logical[1].clone(),
        approach[1].clone(),
        approach[0].clone(),
    ];
    let hull = sweep_hull(corners)?;
    if hull.len() < 3 {
        // Collinear motion stays on the SAME known source guard. Its existing
        // native subdivision already names every original contact there.
        for point in approach {
            if !on_segment(point, logical)? {
                return Ok(false);
            }
        }
        let parameters = approach
            .each_ref()
            .map(|point| project_rational_segment(logical, point));
        let [first, last] = parameters;
        return Ok(!first?.try_cmp(&last?)?.is_gt());
    }
    let allowed = [
        [logical[0].clone(), logical[1].clone()],
        [logical[0].clone(), approach[0].clone()],
        [logical[1].clone(), approach[1].clone()],
    ];
    for span in 0..source.span_count() {
        let nodes = source.span_nodes(span);
        let segment = [
            source.source_exact_site(nodes[0])?,
            source.source_exact_site(nodes[1])?,
        ];
        let Some(contact) = clip_hull(&hull, &segment)? else {
            continue;
        };
        let mut on_named_boundary =
            on_segment(&contact[0], &allowed[0])? && on_segment(&contact[1], &allowed[0])?;
        for edge in allowed[1..].iter().chain(motions) {
            if !on_named_boundary
                && on_segment(&edge[0], &segment)?
                && on_segment(&contact[0], edge)?
                && on_segment(&contact[1], edge)?
            {
                on_named_boundary = true;
            }
        }
        if !on_named_boundary {
            return Ok(false);
        }
    }
    for (node, _) in source.isolated_hosts() {
        let point = source.source_exact_site(node)?;
        if clip_hull(&hull, &[point.clone(), point.clone()])?.is_some()
            && !on_segment(&point, &allowed[0])?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Counterclockwise exact hull of the four sweep corners, retaining thin source
/// strips even when their nearest binary64 witnesses coincide.
fn sweep_hull(mut points: [Position; 4]) -> Result<Vec<Position>> {
    try_sort_by(&mut points, |a, b| {
        Ok(a[0].try_cmp(&b[0])?.then(a[1].try_cmp(&b[1])?))
    })?;
    let mut lower = Vec::<Position>::new();
    let mut upper = Vec::<Position>::new();
    for (chain, forward) in [(&mut lower, true), (&mut upper, false)] {
        for point in iter_in_direction(points.iter(), forward) {
            if chain.last() == Some(point) {
                continue;
            }
            while let [.., before, last] = chain.as_slice()
                && !cross(before, last, point)?
                    .try_cmp(&ExactRational::zero())?
                    .is_gt()
            {
                chain.pop();
            }
            chain.push(point.clone());
        }
    }
    lower.pop();
    upper.pop();
    lower.extend(upper);
    Ok(lower)
}

fn cross(origin: &Position, first: &Position, last: &Position) -> Result<ExactRational> {
    first[0]
        .try_subtract(&origin[0])?
        .try_product(&last[1].try_subtract(&origin[1])?)?
        .try_subtract(
            &first[1]
                .try_subtract(&origin[1])?
                .try_product(&last[0].try_subtract(&origin[0])?)?,
        )
}

fn on_segment(point: &Position, ends: &[Position; 2]) -> Result<bool> {
    if !cross(&ends[0], &ends[1], point)?.is_zero() {
        return Ok(false);
    }
    let [first, last] = ends;
    for ((value, first), last) in point.iter().zip(first).zip(last) {
        let a = value.try_cmp(first)?;
        let b = value.try_cmp(last)?;
        if (a.is_lt() && b.is_lt()) || (a.is_gt() && b.is_gt()) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Clip an original against the counterclockwise clearance hull's half-planes.
fn clip_hull(hull: &[Position], segment: &[Position; 2]) -> Result<Option<[Position; 2]>> {
    let mut lower = ExactRational::zero();
    let mut upper = ExactRational::one();
    let [first, last] = segment;
    for (start, end) in hull.iter().zip(hull.iter().skip(1).chain(hull.first())) {
        let a = cross(start, end, first)?;
        let b = cross(start, end, last)?;
        let first_outside = a.try_cmp(&ExactRational::zero())?.is_lt();
        let last_outside = b.try_cmp(&ExactRational::zero())?.is_lt();
        if first_outside && last_outside {
            return Ok(None);
        }
        if first_outside != last_outside {
            let parameter = a.try_quotient(&a.try_subtract(&b)?)?;
            if first_outside {
                if parameter.try_cmp(&lower)?.is_gt() {
                    lower = parameter;
                }
            } else if parameter.try_cmp(&upper)?.is_lt() {
                upper = parameter;
            }
        }
    }
    if lower.try_cmp(&upper)?.is_gt() {
        return Ok(None);
    }
    Ok(Some([
        interpolate_rational_segment(segment, &lower)?,
        interpolate_rational_segment(segment, &upper)?,
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{ExpansionBudget, OriginalSource, TopologyDomain};

    fn position(x: f64, y: f64) -> Position {
        [x, y].map(ExactRational::from_f64)
    }

    fn clearance(input: &str, logical: &[Position; 2], approach: &[Position; 2]) -> bool {
        let input = crate::io::parse_wkt(input).unwrap();
        let source = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[input],
            &mut ExpansionBudget::new("to_space", "source guard corridor"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = source else {
            panic!("literal source constraints retain the original planar construction");
        };
        clear_corridor(&source, logical, approach, &[]).unwrap()
    }

    #[test]
    fn every_source_guard_edge_retains_nonincident_original_constraints() {
        let outside = [
            position(0.0, 0.0),
            position(1.0, 0.0),
            position(1.0, 1.0),
            position(0.0, 1.0),
        ];
        let inside = [
            position(0.1, 0.1),
            position(0.9, 0.1),
            position(0.9, 0.9),
            position(0.1, 0.9),
        ];
        let crossings = [
            "LINESTRING(0.4 0.05,0.6 0.05)",
            "LINESTRING(0.95 0.4,0.95 0.6)",
            "LINESTRING(0.6 0.95,0.4 0.95)",
            "LINESTRING(0.05 0.6,0.05 0.4)",
        ];
        for edge in 0..4_usize {
            let next = edge.wrapping_add(1) % 4;
            for reverse in [false, true] {
                let mut logical = [outside[edge].clone(), outside[next].clone()];
                let mut approach = [inside[edge].clone(), inside[next].clone()];
                if reverse {
                    logical.reverse();
                    approach.reverse();
                }
                assert!(
                    !clearance(crossings[edge], &logical, &approach),
                    "edge {edge}"
                );
                assert!(clearance(
                    "LINESTRING(0.45 0.5,0.55 0.5)",
                    &logical,
                    &approach,
                ));
            }
        }
    }

    #[test]
    fn source_corridor_keeps_isolated_points_and_allows_its_named_boundary() {
        let logical = [position(0.0, 0.0), position(1.0, 0.0)];
        let approach = [position(0.1, 0.1), position(0.9, 0.1)];
        assert!(!clearance("POINT(0.5 0.05)", &logical, &approach));
        assert!(clearance("LINESTRING(0 0,1 0)", &logical, &approach));
        assert!(clearance("POINT(0.5 0.5)", &logical, &approach));
    }

    #[test]
    fn crossing_sweep_order_uses_a_conservative_clearance_hull() {
        let logical = [position(0.0, 0.0), position(0.0, 1.0)];
        let approach = [position(1.0, 0.0), position(-1.0, 1.0)];
        for reverse in [false, true] {
            let mut logical = logical.clone();
            let mut approach = approach.clone();
            if reverse {
                logical.reverse();
                approach.reverse();
            }
            assert!(clearance("POINT(3 3)", &logical, &approach));
            assert!(clearance("LINESTRING(0 0,0 1)", &logical, &approach));
            assert!(!clearance("POINT(0.25 0.25)", &logical, &approach));
            assert!(!clearance("POINT(-0.25 0.75)", &logical, &approach));
        }
    }

    #[test]
    fn nonincident_contacts_on_an_endpoint_motion_are_not_waived() {
        let logical = [position(0.0, 0.0), position(1.0, 0.0)];
        let approach = [position(0.0, 1.0), position(1.0, 1.0)];
        assert!(!clearance("LINESTRING(-1 0.5,0 0.5)", &logical, &approach));
        assert!(clearance("LINESTRING(0 0,0 2)", &logical, &approach));
    }

    #[test]
    fn a_subnormal_source_strip_keeps_its_exact_sweep() {
        let tiny = ExactRational::from_f64(f64::from_bits(57))
            .try_product(&ExactRational::from_f64(0.5))
            .unwrap();
        let x = ExactRational::zero().try_subtract(&tiny).unwrap();
        let low = ExactRational::from_f64(0.25_f64.next_down());
        let high = ExactRational::from_f64(0.25_f64.next_up());
        let logical = [[x.clone(), low.clone()], [x.clone(), high.clone()]];
        let approach = [[ExactRational::zero(), low], [
            x.try_subtract(&tiny).unwrap(),
            high,
        ]];
        assert!(clearance("POINT(1 1)", &logical, &approach));
        assert!(
            !clearance("LINESTRING(0 0,0 1)", &logical, &approach),
            "a new nonincident guard contact remains required even below ordinary floating precision"
        );
    }
}
