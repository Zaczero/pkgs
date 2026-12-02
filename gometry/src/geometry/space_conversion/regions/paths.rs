//! Original curve traversal over the shared canonical source geometry.
//!
//! Geometric contacts and subdivision remain shared, while each original edge
//! occurrence keeps its own field requests. Native selected-set walks cannot
//! supply this order: they can dissolve retraces and join unrelated occurrences.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use super::coordinates::RegionPosition as _;
use super::output::{FieldRows, Part, Port};
use super::{
    MappedRegion, MappedRegionState, RecipientKind, RecipientLayout, RegionAccounts, RegionMapping,
    RegionSource, RegionWalks,
};
use crate::error::{ResourceError, Result};
use crate::geometry::graph::{ArealLayout, try_forward_dart};
use crate::geometry::ordinates::{RequestRowInput, RootCatalog as _, RootId, RootRequest};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::sources::SourcePathKind;
use crate::geometry::{CoordinateAxes, ExactRational, GeometryErrorKind};
use crate::work::Unmetered;

/// One original edge's directed native piece, separated only at declared cuts.
pub(super) struct RootPath {
    pub(super) root: RootId,
    pub(super) geometry: PathGeometry,
    /// Literal original start/end, rather than a numerical inverse near zero/one.
    pub(super) literal: [bool; 2],
}

pub(super) enum PathGeometry {
    /// A collapsed original edge retains both original endpoint records.
    Point(u32),
    /// Nonempty, increasing original traversal in paired native-dart IDs.
    Darts(Vec<u32>),
}

/// One directed departure in a root's native image. Both orientations share
/// the same visit slot, even when they depart from the same node.
#[derive(Clone, Copy)]
struct Departure {
    visit: usize,
    dart: u32,
    arrival: u32,
}

/// The original root is unbranched: an occupied node has one or two departures.
enum Departures {
    /// One direction at an original or restricted endpoint.
    End(Departure),
    /// Both directions across an interior node, in insertion order.
    Through([Departure; 2]),
}

impl Departures {
    /// Record the next departure in storage order, refusing a branched root.
    fn insert(fans: &mut BTreeMap<u32, Self>, node: u32, departure: Departure) -> Result<()> {
        match fans.entry(node) {
            Entry::Vacant(slot) => {
                slot.insert(Self::End(departure));
            },
            Entry::Occupied(mut slot) => {
                let fan = slot.get_mut();
                let Self::End(first) = fan else {
                    return Err(path_error(
                        "an original edge has branched in its native source image",
                    ));
                };
                *fan = Self::Through([*first, departure]);
            },
        }
        Ok(())
    }

    /// Exclude both directions of each input visit already consumed by this root.
    #[expect(
        clippy::indexing_slicing,
        reason = "departure visits index the flags issued for this root's darts"
    )]
    fn unvisited<'a>(&'a self, visited: &'a [bool]) -> impl Iterator<Item = &'a Departure> {
        let departures = match self {
            Self::End(first) => std::slice::from_ref(first),
            Self::Through(pair) => pair.as_slice(),
        };
        departures
            .iter()
            .filter(|departure| !visited[departure.visit])
    }

    /// Select the earlier remaining arrival, with dart identity breaking parameter ties.
    /// Observe parameters in insertion order, even if only one departure remains.
    fn next_by_parameter(
        &self,
        visited: &[bool],
        mut parameter: impl FnMut(u32) -> Result<ExactRational>,
    ) -> Result<Option<Departure>> {
        let mut departures = self.unvisited(visited).copied();
        let Some(first) = departures.next() else {
            return Ok(None);
        };
        let first_parameter = parameter(first.arrival)?;
        if let Some(last) = departures.next() {
            let last_parameter = parameter(last.arrival)?;
            if first_parameter
                .try_cmp(&last_parameter)?
                .then(first.dart.cmp(&last.dart))
                .is_gt()
            {
                return Ok(Some(last));
            }
        }
        Ok(Some(first))
    }
}

/// One additional serialized occurrence of this admitted native span.
#[expect(
    clippy::indexing_slicing,
    reason = "path darts were issued by the graph that owns this span multiplicity column"
)]
const fn count_dart(multiplicity: &mut [usize], dart: u32) {
    let count = &mut multiplicity[(dart / 2) as usize];
    *count = count.wrapping_add(1);
}

/// Ordered requests for this original root, as emitted by the request bank.
fn root_requests(row: &[RootRequest], root: RootId) -> impl Iterator<Item = &RootRequest> {
    let first = row.partition_point(|request| request.root() < root);
    row.iter()
        .skip(first)
        .take_while(move |request| request.root() == root)
}

/// Path occurrence ownership retained alongside, but outside, geometric incidence.
pub(in crate::geometry::space_conversion) struct CurvePaths {
    paths: Vec<RootPath>,
    /// Original recipients partition the stored traversal without rescanning it.
    row_offsets: Vec<usize>,
    /// Serialized traversals, including original retraces and independent regions.
    multiplicity: Vec<usize>,
}

impl CurvePaths {
    /// Recover each original edge's path from its actual native source spans.
    ///
    /// A straight or minor-arc original edge is a path, or a single Chart turn.
    /// Original endpoint images choose its start; directed adjacency retains the
    /// order independently of numerical field-parameter ties.
    pub(super) fn build(
        source: &impl RegionSource,
        layouts: &[RecipientLayout],
        live: &[u32],
        requests: &[RequestRowInput],
    ) -> Result<Self> {
        let mut multiplicity = vec![0_usize; source.span_count()];
        for row in layouts
            .iter()
            .filter(|row| row.kind == RecipientKind::Region)
        {
            let boundaries = match &row.layout.areal {
                ArealLayout::Boundaries(walks) => walks.as_slice(),
                ArealLayout::Empty | ArealLayout::Full => &[],
            };
            for walk in boundaries
                .iter()
                .map(|(_, walk)| walk)
                .chain(&row.layout.lines)
            {
                for &dart in walk.darts() {
                    count_dart(&mut multiplicity, dart);
                }
            }
        }
        if !layouts.iter().any(|row| row.kind == RecipientKind::Curve) {
            return Ok(Self {
                paths: Vec::new(),
                row_offsets: vec![0; layouts.len().wrapping_add(1)],
                multiplicity,
            });
        }
        // Restriction can retain different banks for different original rows.
        // Source eligibility at a native site is broader than that row's
        // surviving support, so index the actual sparse recipient walks once.
        let restricts = source.restricts_original_support();
        let restricted = restricts.then(|| {
            layouts
                .iter()
                .map(|row| {
                    let mut spans = Vec::new();
                    let mut nodes = Vec::new();
                    if row.kind == RecipientKind::Curve {
                        for walk in &row.layout.lines {
                            spans.extend(walk.darts().iter().map(|dart| (dart / 2) as usize));
                            nodes.extend(walk.nodes(source));
                        }
                        nodes.extend_from_slice(&row.layout.points);
                        spans.sort_unstable();
                        spans.dedup();
                        nodes.sort_unstable();
                        nodes.dedup();
                    }
                    (spans, nodes)
                })
                .collect::<Vec<_>>()
        });
        #[expect(
            clippy::indexing_slicing,
            reason = "original source rows identity-align with recipient support rows"
        )]
        let restriction = |row: usize| restricted.as_ref().map(|rows| &rows[row]);
        let mut roots = std::iter::repeat_with(Vec::<u32>::new)
            .take(source.source_catalog().edge_count())
            .collect::<Vec<_>>();
        let mut selected = vec![false; source.span_count()];
        for walk in layouts
            .iter()
            .filter(|row| row.kind == RecipientKind::Curve)
            .flat_map(|row| &row.layout.lines)
        {
            for &dart in walk.darts() {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "recipient walk darts use the admitted native span census"
                )]
                let retained = &mut selected[(dart / 2) as usize];
                *retained = true;
            }
        }
        for (span, &selected) in selected.iter().enumerate() {
            if !selected {
                continue;
            }
            let dart = try_forward_dart(span)?;
            let mut owners = source.source_intervals(dart)?;
            owners.sort_unstable_by_key(|&(root, _)| root);
            owners.dedup_by_key(|entry| entry.0);
            for (root, _) in owners {
                let Some((_, path)) = source.source_catalog().original_edge_path(root.index())
                else {
                    continue;
                };
                let SourcePathKind::Line { row, .. } = path.kind else {
                    continue;
                };
                if restriction(row).is_some_and(|(spans, _)| spans.binary_search(&span).is_err()) {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a source interval accepted as an original edge names this root column"
                )]
                let root_darts = &mut roots[root.index()];
                root_darts.push(dart);
            }
        }
        let parameter = |node: u32, root: RootId| -> Result<ExactRational> {
            let row = live
                .binary_search(&node)
                .expect("a selected path site is live");
            #[expect(
                clippy::indexing_slicing,
                reason = "the request bank has one row for each ordered live node"
            )]
            let row = &requests[row].requests;
            root_requests(row, root)
                .map(RootRequest::parameter)
                .try_fold(ExactRational::one(), |minimum, parameter| {
                    Ok(if parameter.try_cmp(&minimum)?.is_lt() {
                        parameter.clone()
                    } else {
                        minimum
                    })
                })
        };
        let order_components = |paths: &mut Vec<RootPath>, first: usize, root| -> Result<()> {
            if paths.len().saturating_sub(first) < 2 {
                return Ok(());
            }
            let start = |path: &RootPath| match &path.geometry {
                PathGeometry::Point(node) => *node,
                PathGeometry::Darts(darts) => {
                    let first = *darts.first().expect("a directed path has a departure");
                    let [start, _] = source.dart_nodes(first);
                    start
                },
            };
            let mut ordered = paths
                .drain(first..)
                .map(|path| {
                    let node = start(&path);
                    parameter(node, root).map(|parameter| (parameter, node, path))
                })
                .collect::<Result<Vec<_>>>()?;
            try_sort_by(&mut ordered, |a, b| {
                Ok(a.0.try_cmp(&b.0)?.then(a.1.cmp(&b.1)))
            })?;
            paths.extend(ordered.into_iter().map(|(_, _, path)| path));
            Ok(())
        };
        // Collapsed edges can be absorbed by another curve's geometric support.
        // Index their literal images once rather than scanning every live node
        // for each original occurrence.
        let mut endpoints = vec![None; roots.len()];
        // A restricted root can retain ordinary darts AND isolated support on
        // another bank. Keep those candidates independently of its first endpoint.
        let mut point_candidates = Vec::new();
        for (&node, row) in live.iter().zip(requests) {
            for request in &row.requests {
                let root = request.root();
                if restricts {
                    let row = source.source_catalog().source_row(root);
                    if restriction(row)
                        .is_some_and(|(_, nodes)| nodes.binary_search(&node).is_err())
                    {
                        continue;
                    }
                    if root.index() < roots.len() {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "an original source row names its corresponding recipient layout"
                        )]
                        let recipient = &layouts[row];
                        if recipient.kind == RecipientKind::Curve {
                            point_candidates.push((root, node));
                        }
                    }
                }
                if let Some(endpoint) = endpoints.get_mut(root.index())
                    && endpoint.is_none()
                    && (restricts
                        || source
                            .original_endpoints(node, root)?
                            .into_iter()
                            .any(std::convert::identity))
                {
                    *endpoint = Some(node);
                }
            }
        }
        drop(restricted);
        point_candidates.sort_unstable();
        point_candidates.dedup();
        let candidates = point_candidates.as_slice();
        let points_of = move |root| {
            let first = candidates.partition_point(|&(owner, _)| owner < root);
            candidates
                .iter()
                .skip(first)
                .take_while(move |&&(owner, _)| owner == root)
                .map(|&(_, point)| point)
        };
        let mut paths = Vec::new();
        for (root, (darts, endpoint)) in roots.into_iter().zip(endpoints).enumerate() {
            let root =
                RootId::from_index(u32::try_from(root).map_err(|_| ResourceError::SizeOverflow)?);
            if !matches!(
                source
                    .source_catalog()
                    .original_edge_path(root.index())
                    .map(|(_, path)| path.kind),
                Some(SourcePathKind::Line { .. })
            ) {
                continue;
            }
            if darts.is_empty() {
                if restricts {
                    let first_path = paths.len();
                    for point in points_of(root) {
                        paths.push(RootPath {
                            root,
                            geometry: PathGeometry::Point(point),
                            literal: source.original_endpoints(point, root)?,
                        });
                    }
                    order_components(&mut paths, first_path, root)?;
                    continue;
                }
                let Some(point) = endpoint else {
                    return Err(path_error("a collapsed original edge has no native image"));
                };
                paths.push(RootPath {
                    root,
                    geometry: PathGeometry::Point(point),
                    literal: source.original_endpoints(point, root)?,
                });
                continue;
            }
            let mut outgoing = BTreeMap::new();
            for (visit, &dart) in darts.iter().enumerate() {
                let [a, b] = source.dart_nodes(dart);
                for (node, departure) in [
                    (a, Departure {
                        visit,
                        dart,
                        arrival: b,
                    }),
                    (b, Departure {
                        visit,
                        dart: dart ^ 1,
                        arrival: a,
                    }),
                ] {
                    Departures::insert(&mut outgoing, node, departure)?;
                }
            }
            let first_path = paths.len();
            let mut visited = vec![false; darts.len()];
            let mut pending = darts.len();
            let has_start = outgoing.keys().copied().try_fold(false, |found, node| {
                Ok::<_, crate::error::Error>(found || source.original_endpoints(node, root)?[0])
            })?;
            let mut first = true;
            while pending != 0 {
                let mut candidates = Vec::new();
                for (&node, edges) in &outgoing {
                    let remaining = edges.unvisited(&visited).count();
                    if remaining == 0 {
                        continue;
                    }
                    let ends = source.original_endpoints(node, root)?;
                    if first && ends[0]
                        || (!first || !has_start && restricts) && remaining == 1 && !ends[1]
                    {
                        candidates.push((parameter(node, root)?, node));
                    }
                }
                try_sort_by(&mut candidates, |a, b| {
                    Ok(a.0.try_cmp(&b.0)?.then(a.1.cmp(&b.1)))
                })?;
                let start = candidates.first().map(|&(_, node)| node).ok_or_else(|| {
                    path_error("an original native path has no admitted start or cut endpoint")
                })?;
                let mut node = start;
                let mut route = Vec::new();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "every outgoing arrival was inserted into the same root's fan map"
                )]
                let fan = |node: u32| &outgoing[&node];
                while let Some(departure) =
                    fan(node).next_by_parameter(&visited, |arrival| parameter(arrival, root))?
                {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "departures share the admitted visit ordinals of this root's darts"
                    )]
                    let visit = &mut visited[departure.visit];
                    *visit = true;
                    pending = pending.wrapping_sub(1);
                    let dart = departure.dart;
                    route.push(dart);
                    count_dart(&mut multiplicity, dart);
                    node = departure.arrival;
                    if source.original_endpoints(node, root)?[1] {
                        break;
                    }
                }
                debug_assert!(!route.is_empty());
                paths.push(RootPath {
                    root,
                    geometry: PathGeometry::Darts(route),
                    literal: [
                        first && source.original_endpoints(start, root)?[0],
                        source.original_endpoints(node, root)?[1],
                    ],
                });
                first = false;
            }
            for point in points_of(root) {
                if !outgoing.contains_key(&point) {
                    paths.push(RootPath {
                        root,
                        geometry: PathGeometry::Point(point),
                        literal: source.original_endpoints(point, root)?,
                    });
                }
            }
            // Isolated native ties occur at their own original traversal
            // position, not after all surviving continuous parts of the root.
            if paths
                .iter()
                .skip(first_path)
                .any(|path| matches!(path.geometry, PathGeometry::Point(_)))
            {
                order_components(&mut paths, first_path, root)?;
            }
        }
        let mut row_offsets = vec![0_usize; source.source_catalog().row_count.wrapping_add(1)];
        for path in &paths {
            let end = source
                .source_catalog()
                .source_row(path.root)
                .wrapping_add(1);
            #[expect(
                clippy::indexing_slicing,
                reason = "the source catalogue issues recipient rows in this offset census"
            )]
            let count = &mut row_offsets[end];
            *count = count.wrapping_add(1);
        }
        let mut end = 0_usize;
        for count in row_offsets.iter_mut().skip(1) {
            end = end.wrapping_add(*count);
            *count = end;
        }
        Ok(Self {
            paths,
            row_offsets,
            multiplicity,
        })
    }

    /// Paths belonging to one original recipient in original traversal order.
    #[expect(
        clippy::indexing_slicing,
        reason = "adjacent offsets partition these paths by the admitted recipient row"
    )]
    fn paths_for(&self, row: usize) -> &[RootPath] {
        let start = self.row_offsets[row];
        let end = self.row_offsets[row.wrapping_add(1)];
        &self.paths[start..end]
    }

    /// Actual occurrence count of one newly published interior span sample.
    #[expect(
        clippy::indexing_slicing,
        reason = "the span was issued by the graph owning this multiplicity column"
    )]
    pub(super) fn copies(&self, span: usize) -> usize {
        self.multiplicity[span]
    }

    fn ports<C: RegionSource, G: RegionMapping, Accounts: RegionAccounts>(
        path: &RootPath,
        mapped: &mut MappedRegionState<'_, '_, '_, '_, C, G, Accounts>,
    ) -> std::result::Result<Vec<usize>, G::Error> {
        match &path.geometry {
            PathGeometry::Point(node) => Ok(vec![mapped.node(*node)]),
            PathGeometry::Darts(darts) => mapped.walk(darts),
        }
    }

    /// Count the same ordered records that publication will serialize.
    pub(super) fn walks<C: RegionSource, G: RegionMapping, Accounts: RegionAccounts>(
        &self,
        mapped: &mut MappedRegionState<'_, '_, '_, '_, C, G, Accounts>,
    ) -> std::result::Result<RegionWalks, G::Error> {
        let mut lines = Vec::<Vec<usize>>::new();
        let mut previous_record = None;
        for path in &self.paths {
            let record = mapped.complex.source_catalog().source_record(path.root);
            let ports = Self::ports(path, mapped)?;
            let shared = if let Some((&last, &first)) = lines
                .last()
                .filter(|_| previous_record == Some(record))
                .and_then(|previous| previous.last())
                .zip(ports.first())
            {
                let (last, first) = (mapped.image.point(last), mapped.image.point(first));
                let domain = mapped.geometry.target_domain();
                last.same_site(first, domain)?
                    .then(|| usize::from(!last.separate_ports(first, domain)))
            } else {
                None
            };
            if let Some(skip) = shared {
                lines
                    .last_mut()
                    .expect("shared curve part")
                    .extend(ports.into_iter().skip(skip));
            } else {
                lines.push(ports);
            }
            previous_record = Some(record);
        }
        Ok(RegionWalks {
            rings: Vec::new(),
            lines,
            points: Vec::new(),
        })
    }

    /// Stage one original recipient's visits after shared geometric admission.
    ///
    /// Only consecutive coincident records share a recipient. Native crossings
    /// or retraces at nonconsecutive positions never combine their field rows.
    pub(super) fn prepare<C: RegionSource>(
        &self,
        row: usize,
        axes: CoordinateAxes,
        mapped: &MappedRegion<'_, '_, '_, '_, '_, C>,
        sources: &super::output::FieldSources<'_, C>,
        fields: &mut FieldRows,
    ) -> Result<Vec<Part>> {
        let mut parts = Vec::<Vec<Port>>::new();
        let target = mapped.geometry.target_domain();
        for path in self.paths_for(row) {
            let ports = match &path.geometry {
                PathGeometry::Point(node) => vec![mapped.node(*node)],
                PathGeometry::Darts(darts) => mapped.image_walk(darts, |_| {})?,
            };
            let count = ports.len();
            for (index, port) in ports.into_iter().enumerate() {
                let point = *mapped.image.point(port);
                let originals = &mapped.image.port_request_row(port).requests;
                let mut requests = if axes == CoordinateAxes::XY {
                    Vec::new()
                } else {
                    root_requests(originals, path.root)
                        .cloned()
                        .collect::<Vec<_>>()
                };
                let endpoint = if count == 1 && path.literal == [true; 2] {
                    Some(&[false, true][..])
                } else if index == 0 && path.literal[0] {
                    Some(&[false][..])
                } else if index.wrapping_add(1) == count && path.literal[1] {
                    Some(&[true][..])
                } else {
                    None
                };
                if let Some(ends) = endpoint
                    && axes != CoordinateAxes::XY
                {
                    requests.clear();
                    for &end in ends {
                        requests.push(RootRequest::new_with_work(
                            path.root,
                            if end {
                                ExactRational::one()
                            } else {
                                ExactRational::zero()
                            },
                            &mut Unmetered,
                        )?);
                    }
                }
                debug_assert!(axes == CoordinateAxes::XY || !requests.is_empty());
                let samples = sources.samples(port, &requests)?;
                let previous = parts.last().and_then(|part| part.last());
                if let Some(previous) = previous
                    && super::super::curves::same_site(target, previous.point, point)
                {
                    let field = previous.field;
                    let separate =
                        super::super::curves::separate_chart_ports(target, previous.point, point);
                    fields.extend(field, samples);
                    if separate {
                        parts
                            .last_mut()
                            .expect("previous part")
                            .push(Port { point, field });
                    }
                } else {
                    if index == 0 {
                        parts.push(Vec::new());
                    }
                    let field = fields.append(axes, samples);
                    parts
                        .last_mut()
                        .expect("a curve part")
                        .push(Port { point, field });
                }
            }
        }
        Ok(parts.into_iter().map(Part::Line).collect())
    }
}

fn path_error(detail: &'static str) -> crate::error::Error {
    GeometryErrorKind::UnrepresentableOutput {
        operation: "to_space",
        detail: format!(": {detail}").into(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::super::{CanonicalRegion, WindowSource};
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::Frame;
    use crate::geometry::Bounds;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::SpaceShapeTransform;

    #[test]
    fn restricted_original_keeps_isolated_parts_alongside_its_remaining_darts() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING Z(-1 -1 7,2 2 37)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("one unchanged Cartesian source owns the original traversal");
        };
        let left = Bounds::new_raw(-1.0, 0.0, 0.0, 1.0);
        let middle = Bounds::new_raw(0.25, 0.0, 0.75, 1.0);
        let right = Bounds::new_raw(1.0, 0.0, 2.0, 1.0);
        for (windows, has_line) in [
            (vec![left, middle, right], true),
            (vec![left, right], false),
        ] {
            let view = WindowSource::build_windows(
                std::sync::Arc::clone(original),
                &windows,
                &original.row_selection(0).unwrap(),
            )
            .unwrap();
            let layout = view.selected_layout();
            assert_eq!(layout.points.len(), 2);
            assert_eq!(layout.lines.len(), usize::from(has_line));
            let mut live = layout.points.clone();
            for walk in &layout.lines {
                live.extend(walk.nodes(&view));
            }
            live.sort_unstable();
            live.dedup();
            let requests = view.request_nodes(&live, CoordinateAxes::XYZ).unwrap();
            let rows = [RecipientLayout {
                kind: RecipientKind::Curve,
                layout,
            }];
            let paths = CurvePaths::build(&view, &rows, &live, &requests).unwrap();
            assert_eq!(paths.paths.len(), if has_line { 3 } else { 2 });
            let ends = [paths.paths.first().unwrap(), paths.paths.last().unwrap()];
            for (path, expected) in ends.into_iter().zip([(0.0, 0.0), (1.0, 1.0)]) {
                let PathGeometry::Point(node) = path.geometry else {
                    panic!("the original's isolated support remains a point component");
                };
                let point = view.source_site(node).unwrap();
                assert_eq!((point.x, point.y), expected);
                assert_eq!(path.literal, [false; 2]);
            }
            if has_line {
                let PathGeometry::Darts(darts) = &paths.paths[1].geometry else {
                    panic!("the middle continuous part remains between the two point components");
                };
                let first = darts[0];
                let last = *darts.last().unwrap();
                let a = view.source_site(view.dart_endpoint(first, false)).unwrap();
                let b = view.source_site(view.dart_endpoint(last, true)).unwrap();
                assert_eq!((a.x, a.y), (0.25, 0.25));
                assert_eq!((b.x, b.y), (0.75, 0.75));
            }
        }
    }
}
