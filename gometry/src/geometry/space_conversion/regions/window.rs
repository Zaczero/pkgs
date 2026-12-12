//! Closed rectangle-union restrictions of an unchanged planar source drawing.
//!
//! Only named contacts with and between prescribed window sides are introduced.
//! The source supplies span incidence, selected cells, face ancestry and original
//! fields. Window guards close the restriction; their source hosts come from a
//! batched ray query against that same drawing, never from mapped membership.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use super::{PublicationCause, RegionSource};
use crate::collections::csr::CsrRows;
use crate::collections::{
    HashMap, iter_in_direction, try_hash_map, try_hash_set, try_partition_point,
};
use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::points::ExactPoints;
use crate::geometry::embedding_completion::rounding::{KnownPlanarCells, PlanarInputCells as _};
use crate::geometry::graph::support::PolygonFaces;
use crate::geometry::graph::{
    CellSelection, CellTopology, SelectedLayout, SourceCell, forward_dart, restricted_row_layouts,
    selected_layout, shoot_left, try_forward_dart,
};
use crate::geometry::ordinates::{
    RequestRowInput, RootCatalog as _, RootId, RootRequest, RootSourceData,
};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::topology::{
    ExactChartPoint, RetainedSphericalSource, SphericalCarrierStation,
};
use crate::geometry::{Bounds, CoordinateAxes, ExactRational, GeometryErrorKind, Point};
use crate::work::Unmetered;

mod limits;
use limits::{WindowDomain, WindowLimits};

/// Original source identity of a restricted coordinate.
#[derive(Clone, Copy)]
enum Origin {
    Native(u32),
    Span { dart: u32, sides: u8 },
    Guard,
}

/// Exact immediate-source location established by this literal restriction.
///
/// IDs belong to the source passed to construction, not necessarily the frozen
/// original. A generated guard has no fabricated source carrier or field use.
pub(super) enum WindowSourceSite {
    /// An unchanged immediate node, preserving its current sewn fiber.
    Node(u32),
    /// A new cut on an actual directed immediate carrier.
    Span { dart: u32, parameter: ExactRational },
    /// New source-face closure with no original field use.
    Guard,
}

/// A known directed input's original side ancestry, in importer endpoint order.
#[derive(Clone, Copy)]
struct Input {
    source: Option<u32>,
    faces: [Option<u32>; 2],
    selected: bool,
}

impl Input {
    /// Apply the importer's direction to both source witnesses together.
    fn orient(mut self, reversed: bool) -> Self {
        if reversed {
            self.source = self.source.map(|dart| dart ^ 1);
            self.faces.reverse();
        }
        self
    }
}

/// Resolve the exact importer's ordered uses in their canonical span direction.
#[expect(
    clippy::indexing_slicing,
    reason = "the literal importer retained ordinals into this input ancestry column"
)]
fn oriented_uses<'a>(
    cells: &'a KnownPlanarCells,
    inputs: &'a [Input],
    span: usize,
) -> impl Iterator<Item = Input> + 'a {
    cells
        .input_uses(span)
        .iter()
        .map(|item| inputs[item.input].orient(item.reversed))
}

/// Directed literal edges and their ancestry in the same importer input order.
/// Keep the edge projection contiguous for `KnownPlanarCells` without copying it.
struct WindowCarriers {
    edges: Vec<[u32; 2]>,
    inputs: Vec<Input>,
}

impl WindowCarriers {
    fn with_capacity(capacity: usize) -> Self {
        let edges = Vec::with_capacity(capacity);
        let inputs = Vec::with_capacity(edges.capacity());
        Self { edges, inputs }
    }

    fn push(&mut self, ends: [u32; 2], input: Input) {
        self.edges.push(ends);
        self.inputs.push(input);
    }

    /// Close each rectangle with directed sides through its exact contacts. Append
    /// a host query for each new carrier, in carrier order; a coincident carrier
    /// only contributes its direction to the union winding.
    fn close_window_sides(
        &mut self,
        contacts: Vec<WindowContacts<'_>>,
        exact: &[ExactChartPoint],
        queries: &mut GuardQueries,
        separated: bool,
    ) -> Result<Option<Vec<i64>>> {
        // Rectangle winding is construction scratch, not retained source state.
        let mut window_deltas = (!separated).then(|| vec![0_i64; self.inputs.len()]);
        let mut source_edges = self
            .edges
            .iter()
            .copied()
            .enumerate()
            .map(|(input, mut ends)| {
                ends.sort_unstable();
                (ends, input)
            })
            .collect::<BTreeMap<_, _>>();
        for mut window in contacts {
            window.sites.sort_unstable();
            window.sites.dedup();
            let [west, south, east, north] = rectangle_sides(&window.domain.limits);
            for (side, increasing) in [(south, true), (east, true), (north, false), (west, false)] {
                let mut boundary = window
                    .sites
                    .iter()
                    .copied()
                    .filter_map(|node| side.contact(node, exact_site(exact, node)))
                    .collect::<Vec<_>>();
                try_sort_by(&mut boundary, |a, b| {
                    let order = a.along.try_cmp(b.along)?;
                    Ok(if increasing { order } else { order.reverse() })
                })?;
                for &[a, b] in boundary.array_windows::<2>() {
                    let ends = [a.node, b.node];
                    let mut key = ends;
                    key.sort_unstable();
                    if let Some(&input) = source_edges.get(&key) {
                        if let Some(deltas) = &mut window_deltas {
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "source-edge lookup names the actual carrier and its aligned window delta slot"
                            )]
                            let (edge, delta) = (self.edges[input], &mut deltas[input]);
                            let step = if edge == ends { 1 } else { -1 };
                            *delta = delta.wrapping_add(step);
                        }
                        continue;
                    }
                    let pair = ends.map(|node| exact_site(exact, node));
                    let midpoint = interpolate(pair, &ExactRational::from_f64(0.5))?;
                    queries.push(|| midpoint)?;
                    let input = self.inputs.len();
                    source_edges.insert(key, input);
                    self.push(ends, Input {
                        source: None,
                        faces: [None; 2],
                        selected: false,
                    });
                    if let Some(deltas) = &mut window_deltas {
                        deltas.push(1);
                    }
                }
            }
        }
        Ok(window_deltas)
    }
}

/// Root-free guards append one contiguous run of query sites after the source bank.
struct GuardQueries {
    points: Vec<ExactChartPoint>,
    first: usize,
}

impl GuardQueries {
    const fn new(points: Vec<ExactChartPoint>) -> Self {
        let first = points.len();
        Self { points, first }
    }

    /// Check the query ordinal before appending another site.
    fn push<P: FnOnce() -> ExactChartPoint>(&mut self, point: P) -> Result<()> {
        u32::try_from(self.points.len()).map_err(|_| ResourceError::SizeOverflow)?;
        self.points.push(point());
        Ok(())
    }

    fn prepare(self) -> Result<(ExactPoints, Vec<u32>)> {
        let queries = (self.first..self.points.len())
            .map(|id| id as u32)
            .collect();
        Ok((
            ExactPoints::from_exact(self.points, &mut Unmetered)?,
            queries,
        ))
    }
}

/// Source ancestry and closed support of an interned exact site.
struct SiteState {
    origin: Origin,
    selected: bool,
}

/// Restriction coordinates, interned without identifying distinct exact events.
/// Coordinates are kept separately for direct import into the literal cell owner.
struct Sites {
    exact: Vec<ExactChartPoint>,
    state: Vec<SiteState>,
    keys: HashMap<[ExactRational; 2], u32>,
}

impl Sites {
    fn new() -> Result<Self> {
        Ok(Self {
            exact: Vec::new(),
            state: Vec::new(),
            keys: try_hash_map()?,
        })
    }

    fn intern(&mut self, point: ExactChartPoint, origin: Origin, selected: bool) -> Result<u32> {
        let key = [point.x.clone(), point.y.clone()];
        match self.keys.entry(key) {
            Entry::Occupied(entry) => {
                let node = *entry.get();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "interned keys were issued together with their exact point and source state"
                )]
                let state = &mut self.state[node as usize];
                state.selected |= selected;
                if matches!(origin, Origin::Native(_)) {
                    state.origin = origin;
                }
                Ok(node)
            },
            Entry::Vacant(entry) => {
                let node =
                    u32::try_from(self.exact.len()).map_err(|_| ResourceError::SizeOverflow)?;
                entry.insert(node);
                self.exact.push(point);
                self.state.push(SiteState { origin, selected });
                Ok(node)
            },
        }
    }
}

/// Additional named contacts for a one-rectangle restriction. A plain union
/// uses only geometry named by the source and the rectangles themselves.
#[derive(Clone, Copy)]
enum WindowBoundary<'a> {
    /// No externally prescribed side contacts.
    Plain,
    /// One exact rectangle aligned with the caller's prescribed adjacent banks.
    Aligned {
        /// Isolated source nodes already owned by another bank.
        excluded_isolated: &'a BTreeSet<u32>,
        /// Known exact sites to add to the rectangle boundary.
        alignment: &'a [ExactChartPoint],
    },
    /// Copy each named longitude-side contact to the opposite side of one sheet.
    PairedLongitude,
}

impl WindowBoundary<'_> {
    fn excludes_isolated(&self, node: u32) -> bool {
        match self {
            Self::Plain | Self::PairedLongitude => false,
            Self::Aligned {
                excluded_isolated, ..
            } => excluded_isolated.contains(&node),
        }
    }
}

/// One rectangle's filter, authoritative exact limits, and known site IDs.
struct WindowContacts<'a> {
    domain: &'a WindowDomain,
    sites: Vec<u32>,
}

/// Reuse the same cut buffer across the original carriers of one restriction.
struct WindowClip<'a, 'domain> {
    original: &'a [ExactChartPoint],
    selection: &'a CellSelection,
    separated: bool,
    contacts: &'a mut [WindowContacts<'domain>],
    sites: &'a mut Sites,
    cuts: Vec<(ExactRational, u32, i64)>,
}

impl WindowClip<'_, '_> {
    /// Clip a single original carrier against the union. Only endpoint and
    /// face lookup depend on the source; all drawings use the same cut order.
    fn clip_span(
        &mut self,
        dart: u32,
        nodes @ [start, end]: [u32; 2],
        faces: [u32; 2],
        selected: bool,
        carriers: &mut WindowCarriers,
    ) -> Result<()> {
        self.cuts.clear();
        let points @ [first_point, last_point] = nodes.map(|node| exact_site(self.original, node));
        let original_input = Input {
            source: Some(dart),
            faces: faces.map(Some),
            selected,
        };

        let closed = boundary_closed(original_input, self.selection);
        let (a, b) = (first_point.x.round()?, last_point.x.round()?);
        let bounds = self.separated.then_some([a.min(b), a.max(b)]);
        for window in contact_candidates(self.contacts, bounds) {
            let limits = &window.domain.limits;
            let Some([low, high]) = clip_extents(points, limits.extents())? else {
                continue;
            };
            let mut intern_end = |parameter: &ExactRational| -> Result<u32> {
                let (event, origin) = if parameter.is_zero() {
                    (first_point.clone(), Origin::Native(start))
                } else if parameter == &ExactRational::one() {
                    (last_point.clone(), Origin::Native(end))
                } else {
                    let event = interpolate(points, parameter)?;
                    let sides = side_mask(&event, limits);
                    (event, Origin::Span { dart, sides })
                };
                self.sites.intern(event, origin, closed)
            };
            let start = intern_end(&low)?;
            let end = intern_end(&high)?;
            window.sites.extend_from_slice(&[start, end]);
            self.cuts.push((low, start, 1_i64));
            self.cuts.push((high, end, -1_i64));
        }
        // Every rectangle boundary supplies its known source cut, but a
        // carrier is emitted once through the union, never once per cover.
        try_sort_by(&mut self.cuts, |a, b| a.0.try_cmp(&b.0))?;
        let mut depth = 0_i64;
        let mut previous = None;
        for group in self.cuts.chunk_by(|a, b| a.0 == b.0) {
            let [(_, node, _), ..] = group else {
                unreachable!("a group begins with its first cut");
            };
            let node = *node;
            if depth > 0
                && let Some(previous) = previous
                && previous != node
            {
                carriers.push([previous, node], Input {
                    selected: closed,
                    ..original_input
                });
            }
            for &(_, _, change) in group {
                depth = depth.wrapping_add(change);
            }
            previous = Some(node);
        }
        Ok(())
    }
}

/// Restrict a sorted, separated filter walk to the supplied rounded X cover.
/// With no such certificate, visit every rectangle in original order.
fn contact_candidates<'rows, 'domains>(
    windows: &'rows mut [WindowContacts<'domains>],
    separated_cover: Option<[f64; 2]>,
) -> impl Iterator<Item = &'rows mut WindowContacts<'domains>> {
    let skip = separated_cover.map_or(0, |[lo, _]| {
        windows.partition_point(|window| window.domain.filter.maxx() < lo)
    });
    windows.iter_mut().skip(skip).take_while(move |window| {
        separated_cover.is_none_or(|[_, hi]| {
            window.domain.filter.minx().partial_cmp(&hi) != Some(std::cmp::Ordering::Greater)
        })
    })
}

#[expect(
    clippy::indexing_slicing,
    reason = "node IDs are issued by the supplied original or restricted exact point bank"
)]
const fn exact_site(sites: &[ExactChartPoint], node: u32) -> &ExactChartPoint {
    &sites[node as usize]
}

/// A known-incidence window view retaining its unchanged source authority.
pub(in crate::geometry::space_conversion) struct WindowSource<C> {
    source: C,
    drawing: WindowDrawing,
}

/// Owned source-indexed incidence and ancestry, independent of a sampler borrow.
///
/// Source admission can build this drawing while borrowing an unchanged native
/// source, end that borrow, then attach the same construction's owned authority.
/// It contains no mapped target image, field values or coordinate executor.
pub(in crate::geometry::space_conversion) struct WindowDrawing {
    cells: KnownPlanarCells,
    /// Exact prescribed events in the literal cell owner's node order.
    exact: Vec<ExactChartPoint>,
    origins: Vec<Origin>,
    inputs: Vec<Input>,
    /// Bounded faces retain their original source parent; Exterior0 has none.
    parents: Vec<Option<u32>>,
    selection: CellSelection,
    /// Whether the prescribed windows make both declared opening banks available.
    both_banks: bool,
    /// Exact closed construction domain, including gaps between its rectangles.
    ///
    /// A subsequent restriction intersects this domain before creating closure;
    /// otherwise the previous generated exterior could become a bounded face.
    domains: Vec<WindowLimits>,
    /// Source-face closure at root-free sites, including isolated point windows.
    guard_faces: BTreeMap<u32, Vec<u32>>,
}

impl<C> std::ops::Deref for WindowSource<C> {
    type Target = WindowDrawing;

    fn deref(&self) -> &Self::Target {
        &self.drawing
    }
}

impl<C: RegionSource> WindowSource<C> {
    /// The unchanged native view whose carriers and original records are restricted.
    pub(super) const fn source_view(&self) -> &C {
        &self.source
    }

    /// End a temporary sampler borrow while retaining its source-native drawing.
    pub(super) fn into_drawing(self) -> (C, WindowDrawing) {
        (self.source, self.drawing)
    }

    /// Attach the SAME native construction whose indices the drawing retains.
    ///
    /// This is an ownership transition, not source reconstruction or readmission.
    /// The caller preserves source identity and rederives request-bound staging.
    pub(super) const fn from_drawing(source: C, drawing: WindowDrawing) -> Self {
        Self { source, drawing }
    }

    /// Restrict one unchanged source to the closed union of native rectangles.
    ///
    /// Periodic viewport preimages share a latitude interval. Their original
    /// contacts, guards and face parents enter one known-incidence drawing and
    /// one publication owner; no mapped pieces are stitched afterward.
    /// `selection` belongs to `source`, whose carriers are literal straight
    /// segments. Spherical small-circle restrictions use their native producer.
    pub(super) fn build_windows(
        source: C,
        windows: &[Bounds],
        selection: &CellSelection,
    ) -> Result<Self> {
        let mut windows = windows.to_vec();
        windows.sort_unstable_by(|a, b| {
            a.minx()
                .total_cmp(&b.minx())
                .then_with(|| a.maxx().total_cmp(&b.maxx()))
                .then_with(|| a.miny().total_cmp(&b.miny()))
                .then_with(|| a.maxy().total_cmp(&b.maxy()))
        });
        windows.dedup();
        Self::build_regions(
            source,
            windows.into_iter().map(WindowDomain::from_bounds).collect(),
            selection,
            WindowBoundary::Plain,
        )
    }

    /// Intersect THIS drawing's exact domain before constructing fresh closure.
    ///
    /// The temporary view refers to the current source. Its ancestry must be
    /// flattened before it is attached to an older original authority.
    pub(super) fn restrict_windows(
        &self,
        windows: &[Bounds],
        selection: &CellSelection,
    ) -> Result<WindowSource<&Self>> {
        let mut limits = Vec::new();
        for &window in windows {
            let window = WindowLimits::from_bounds(window);
            for domain in &self.domains {
                if let Some(intersection) = domain.intersection(&window)? {
                    limits.push(intersection);
                }
            }
        }
        try_sort_by(&mut limits, WindowLimits::compare)?;
        limits.dedup();
        let domains = limits
            .into_iter()
            .map(WindowDomain::from_exact)
            .collect::<Result<_>>()?;
        WindowSource::build_regions(self, domains, selection, WindowBoundary::Plain)
    }

    /// Every retained exact domain is already inside one supplied logical window.
    ///
    /// This only avoids unchanged construction; it is not an execution-input law
    /// or an assertion that a union with a hole covers an old rectangle.
    pub(super) fn domains_within_windows(&self, windows: &[Bounds]) -> Result<bool> {
        for domain in &self.domains {
            let mut contained = false;
            for &window in windows {
                if WindowLimits::from_bounds(window).contains(domain)? {
                    contained = true;
                    break;
                }
            }
            if !contained {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Restrict one rational native rectangle without narrowing its cut lines.
    ///
    /// Outward floating boxes are candidate filters only. Source contacts, guard
    /// closure and field ancestry retain the supplied rational coordinates.
    pub(super) fn build_exact_window(
        source: C,
        limits: [ExactRational; 4],
        selection: &CellSelection,
    ) -> Result<Self> {
        Self::build_exact_window_aligned(source, limits, selection, &BTreeSet::new(), &[])
    }

    /// Align named source-boundary contacts before incidence and field staging.
    ///
    /// `alignment` contains only known points on this rectangle's boundary.
    /// These points acquire an original carrier binding only when they actually
    /// subdivide that carrier; they never borrow an omitted isolated point's
    /// original identity. The caller separately qualifies any later sewing.
    pub(super) fn build_exact_window_aligned(
        source: C,
        limits: [ExactRational; 4],
        selection: &CellSelection,
        excluded: &BTreeSet<u32>,
        alignment: &[ExactChartPoint],
    ) -> Result<Self> {
        debug_assert!(excluded.iter().all(|&node| {
            (node as usize) < source.node_count() && source.incident_darts(node).next().is_none()
        }));
        let domain = WindowDomain::from_exact(WindowLimits::from_extents(limits))?;
        Self::build_regions(source, vec![domain], selection, WindowBoundary::Aligned {
            excluded_isolated: excluded,
            alignment,
        })
    }

    /// Restrict a fundamental longitude sheet and align its paired side events.
    ///
    /// Every contact on either longitude side also subdivides the opposite
    /// side. The following prescribed quotient can therefore sew matching
    /// intervals without inventing contacts or changing the original source.
    pub(super) fn fundamental_domain(
        source: C,
        bounds: Bounds,
        selection: &CellSelection,
    ) -> Result<Self> {
        Self::build_regions(
            source,
            vec![WindowDomain::from_bounds(bounds)],
            selection,
            WindowBoundary::PairedLongitude,
        )
    }

    /// Candidate filters and exact source limits serve distinct responsibilities.
    fn build_regions(
        source: C,
        domains: Vec<WindowDomain>,
        selection: &CellSelection,
        boundary: WindowBoundary<'_>,
    ) -> Result<Self> {
        debug_assert_eq!(selection.nodes.len(), source.node_count());
        debug_assert_eq!(selection.spans.len(), source.span_count());
        debug_assert_eq!(selection.faces.len(), source.face_count());
        let separated = domains
            .array_windows::<2>()
            .all(|[left, right]| left.filter.maxx() < right.filter.minx());
        let original = (0..source.node_count())
            .map(|node| {
                source
                    .source_exact_site(node as u32)
                    .map(|[x, y]| ExactChartPoint { x, y })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut sites = Sites::new()?;
        let mut contacts = domains
            .iter()
            .map(|domain| WindowContacts {
                domain,
                sites: Vec::new(),
            })
            .collect::<Vec<_>>();
        for (node, (point, &selected)) in original.iter().zip(&selection.nodes).enumerate() {
            if boundary.excludes_isolated(node as u32) {
                continue;
            }
            let x = point.x.round()?;
            for window in contact_candidates(&mut contacts, separated.then_some([x, x])) {
                if !window.domain.limits.contains_site(&point.x, &point.y)? {
                    continue;
                }
                let site = sites.intern(point.clone(), Origin::Native(node as u32), selected)?;
                window.sites.push(site);
            }
        }
        let mut carriers = WindowCarriers::with_capacity(source.span_count().saturating_add(4));
        let mut clip = WindowClip {
            original: &original,
            selection,
            separated,
            contacts: &mut contacts,
            sites: &mut sites,
            cuts: Vec::with_capacity(domains.len().saturating_mul(2)),
        };
        for (span, &selected) in selection.spans.iter().enumerate() {
            let dart = try_forward_dart(span)?;
            let nodes = source.span_nodes(span);
            let faces = [source.left_face(dart), source.left_face(dart ^ 1)];
            clip.clip_span(dart, nodes, faces, selected, &mut carriers)?;
        }
        drop(clip);
        for window in &mut contacts {
            let [west, south, east, north] = window.domain.limits.extents();
            for [x, y] in [[west, south], [east, south], [east, north], [west, north]] {
                let point = ExactChartPoint {
                    x: x.clone(),
                    y: y.clone(),
                };
                window
                    .sites
                    .push(sites.intern(point, Origin::Guard, false)?);
            }
        }
        if !separated {
            // These contacts are named by rectangle sides, not discovered by a
            // second source noder. Install them before the literal import.
            for (index, first) in domains.iter().enumerate() {
                for second in domains.iter().skip(index.wrapping_add(1)) {
                    let (first, second) = (&first.limits, &second.limits);
                    for (first_axis, second_axis, swap) in
                        [(&first.x, &second.y, false), (&first.y, &second.x, true)]
                    {
                        for a in first_axis {
                            for b in second_axis {
                                let [x, y] = if swap { [b, a] } else { [a, b] };
                                if first.contains_site(x, y)? && second.contains_site(x, y)? {
                                    sites.intern(
                                        ExactChartPoint {
                                            x: x.clone(),
                                            y: y.clone(),
                                        },
                                        Origin::Guard,
                                        false,
                                    )?;
                                }
                            }
                        }
                    }
                }
            }
            for domain in &domains {
                subdivide_boundary_carriers(&mut sites, &mut carriers, &domain.limits, selection)?;
            }
            for window in &mut contacts {
                window.sites.clear();
                let sides = rectangle_sides(&window.domain.limits);
                for (node, point) in sites.exact.iter().enumerate() {
                    if window.domain.limits.contains_site(&point.x, &point.y)?
                        && sides.iter().any(|side| side.contains(point))
                    {
                        window.sites.push(node as u32);
                    }
                }
            }
        }
        match boundary {
            WindowBoundary::Aligned { alignment, .. } if !alignment.is_empty() => {
                let [window] = contacts.as_mut_slice() else {
                    unreachable!("alignment is supplied for one exact rectangle");
                };
                let limits = &window.domain.limits;
                for point in alignment {
                    debug_assert!(limits.contains_site(&point.x, &point.y)?);
                    debug_assert!(
                        rectangle_sides(limits)
                            .into_iter()
                            .any(|side| side.contains(point))
                    );
                    let node = sites.intern(point.clone(), Origin::Guard, false)?;
                    window.sites.push(node);
                }
                subdivide_boundary_carriers(&mut sites, &mut carriers, limits, selection)?;
            },
            WindowBoundary::PairedLongitude => {
                let [window] = contacts.as_mut_slice() else {
                    unreachable!("longitude sides belong to one fundamental rectangle");
                };
                align_longitude_sides(&mut sites, &mut carriers, &window.domain.limits, selection)?;
                window.sites = (0..sites.exact.len()).map(|site| site as u32).collect();
            },
            WindowBoundary::Plain | WindowBoundary::Aligned { .. } => {},
        }
        let original_inputs = carriers.inputs.len();
        let mut guard_queries = GuardQueries::new(original);
        let window_deltas =
            carriers.close_window_sides(contacts, &sites.exact, &mut guard_queries, separated)?;
        let mut guard_nodes = Vec::new();
        for (node, (state, point)) in sites.state.iter().zip(&sites.exact).enumerate() {
            if matches!(state.origin, Origin::Guard) {
                guard_queries.push(|| point.clone())?;
                guard_nodes.push(node);
            }
        }
        // Source contacts already have carrier origins. Root-free guard stations
        // lie in one source face, including a point window with no guard edge.
        let (points, queries) = guard_queries.prepare()?;
        let hits = shoot_left(
            &points,
            source.span_count(),
            |span| source.span_nodes(span),
            &queries,
        )?;
        let face_of_hit = |hit: Option<usize>| -> Result<u32> {
            Ok(if let Some(span) = hit {
                let [a, b] = source.span_nodes(span);
                let upward = exact_site(&points.exact, a)
                    .y
                    .try_cmp(&exact_site(&points.exact, b).y)?
                    .is_lt();
                let dart = forward_dart(span);
                source.left_face(dart ^ u32::from(upward))
            } else {
                0
            })
        };

        let mut hits = hits.into_iter();
        let (_, guard_inputs) = carriers.inputs.split_at_mut(original_inputs);
        for input in guard_inputs {
            let face = face_of_hit(hits.next().expect("each guard midpoint has a face query"))?;
            input.faces = [Some(face); 2];
            input.selected = selection.face_selected(face as usize);
        }
        let mut guard_hosts = Vec::with_capacity(guard_nodes.len());
        for node in guard_nodes {
            let face = face_of_hit(hits.next().expect("each guard site has a face query"))?;
            #[expect(
                clippy::indexing_slicing,
                reason = "pending guard nodes were enumerated from this same exact site column"
            )]
            let state = &mut sites.state[node];
            state.selected |= selection.face_selected(face as usize);
            guard_hosts.push((node as u32, face));
        }
        drop(points);
        let half_period = match source.source_catalog().domain {
            crate::geometry::TopologyDomain::Chart(frame) => Some(frame.longitude().half_period()),
            crate::geometry::TopologyDomain::Cartesian
            | crate::geometry::TopologyDomain::Spherical(_) => None,
        };
        let drawing = WindowDrawing::from_contacts(
            sites,
            carriers,
            window_deltas,
            guard_hosts,
            selection,
            domains,
            half_period,
        )?;
        let mut window = Self { source, drawing };
        if let Some(half_period) = half_period
            && window.both_banks
        {
            let mut selection = CellSelection {
                faces: window.selection.faces.clone(),
                spans: window.selection.spans.clone(),
                nodes: window.selection.nodes.clone(),
            };
            window.normalize_bank_selection(&mut selection, None, half_period)?;
            window.drawing.selection = selection;
        }
        Ok(window)
    }

    /// Closed restriction precedes opening-bank absorption. Surviving area or a
    /// residual curve owns its seam endpoints; a remaining point uses its first
    /// original record's spelling rather than the Q codec's canonical bank.
    fn normalize_bank_selection(
        &self,
        selection: &mut CellSelection,
        scope: Option<OriginalScope>,
        half_period: f64,
    ) -> Result<()> {
        let west = ExactRational::from_f64(-half_period);
        let east = ExactRational::from_f64(half_period);
        let point = |node: u32| self.exact_site(node);
        let seam = |point: &ExactChartPoint| point.x == west || point.x == east;
        let seam_span = |pair: [&ExactChartPoint; 2]| seam(pair[0]) && pair[0].x == pair[1].x;
        let interval = |pair: [&ExactChartPoint; 2]| -> Result<_> {
            let mut bounds = pair.map(|point| point.y.clone());
            if bounds[0].try_cmp(&bounds[1])?.is_gt() {
                bounds.reverse();
            }
            Ok(bounds)
        };
        let mut area_intervals = try_hash_set()?;
        for span in 0..self.span_count() {
            let pair = self.span_nodes(span).map(point);
            if seam_span(pair) && selection.has_incident_area(self, span) {
                area_intervals.insert(interval(pair)?);
            }
        }
        for span in 0..self.span_count() {
            let pair = self.span_nodes(span).map(point);
            if seam_span(pair)
                && !selection.has_incident_area(self, span)
                && area_intervals.contains(&interval(pair)?)
            {
                selection.set_span(span, false);
            }
        }
        let mut covered = try_hash_set()?;
        let mut local = vec![false; self.node_count()];
        for span in 0..self.span_count() {
            if selection.covers_span(self, span) {
                for node in self.span_nodes(span) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "closed selected spans use nodes from this window's admitted census"
                    )]
                    let covered_node = &mut local[node as usize];
                    *covered_node = true;
                    if seam(point(node)) {
                        covered.insert(point(node).y.clone());
                    }
                }
            }
        }
        let mut isolated = try_hash_map()?;
        for (node, local) in local.into_iter().enumerate() {
            if local || !selection.node_selected(node) || !seam(point(node as u32)) {
                continue;
            }
            let location = point(node as u32);
            if covered.contains(&location.y) {
                selection.set_node(node, false);
                continue;
            }
            let previous = match isolated.entry(location.y.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(node);
                    continue;
                },
                Entry::Occupied(entry) => entry.into_mut(),
            };
            let requests = self
                .request_nodes(&[node as u32], CoordinateAxes::XY)?
                .pop()
                .expect("one window node has one request row");
            let longitude =
                super::first_source_longitude(self.source_catalog(), &requests.requests, scope)
                    .unwrap_or(-half_period);
            if (location.x == east) == (longitude > 0.0) {
                selection.set_node(*previous, false);
                *previous = node;
            } else {
                selection.set_node(node, false);
            }
        }
        Ok(())
    }

    /// Project original membership through this restriction's existing lineage.
    fn scoped_cells(&self, scope: OriginalScope) -> Result<CellSelection> {
        let original = self
            .source
            .window_scoped_selection(scope, self.both_banks)?;
        let faces = self
            .parents
            .iter()
            .map(|parent| parent.is_some_and(|face| original.face_selected(face as usize)))
            .collect();
        let spans = (0..self.span_count())
            .map(|span| {
                self.drawing.span_uses(span).any(|input| {
                    input
                        .source
                        .is_some_and(|dart| original.span_selected((dart / 2) as usize))
                        || input
                            .faces
                            .iter()
                            .flatten()
                            .any(|&face| original.face_selected(face as usize))
                })
            })
            .collect();
        let nodes = self
            .origins
            .iter()
            .enumerate()
            .map(|(node, origin)| match *origin {
                Origin::Native(node) => original.node_selected(node as usize),
                Origin::Span { dart, .. } => original.span_selected((dart / 2) as usize),
                Origin::Guard => self.guard_faces.get(&(node as u32)).is_some_and(|faces| {
                    faces
                        .iter()
                        .any(|&face| original.face_selected(face as usize))
                }),
            })
            .collect();
        let mut selection = CellSelection {
            faces,
            spans,
            nodes,
        };
        if let crate::geometry::TopologyDomain::Chart(frame) = self.source.source_catalog().domain
            && self.both_banks
        {
            self.normalize_bank_selection(
                &mut selection,
                Some(scope),
                frame.longitude().half_period(),
            )?;
        }
        Ok(selection)
    }

    pub(super) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.selection)
    }

    /// Exact source-sheet witness behind a retained native site.
    pub(super) fn exact_site(&self, node: u32) -> &ExactChartPoint {
        // Every imported representative is a supplied exact window event.
        exact_site(&self.exact, node)
    }

    /// Selected relatively open source cells, before prescribed identifications.
    pub(super) fn selection(&self) -> &CellSelection {
        &self.selection
    }

    /// Project original row support with the bank owner's cell-use correspondence.
    ///
    /// A derived guard has native face ancestry but no original span/site use.
    /// The existing bulk restriction owner supplies selected-face closure, so
    /// removing an original parent never removes its incident areal boundary.
    /// Feature/member scopes use the same parent predicates at this boundary.
    pub(super) fn recipient_layouts_with_original_cells(
        &self,
        original_span: impl Fn(usize) -> bool,
        original_node: impl Fn(u32) -> bool,
    ) -> Option<Vec<SelectedLayout>> {
        if self.has_residual_guard_support() {
            // The bulk original-cell table cannot name source-face closure
            // whose dimension dropped. The ordinary scoped path preserves it.
            return None;
        }
        if !matches!(
            self.source.source_catalog().domain,
            crate::geometry::TopologyDomain::Cartesian
        ) {
            return None;
        }
        let support = self.source.native_row_support()?;
        let mut spans = Vec::with_capacity(self.span_count());
        for span in 0..self.span_count() {
            spans.push(if original_span(span) {
                self.source_span_cell(span)
            } else {
                None
            });
        }
        Some(restricted_row_layouts(
            self,
            support,
            &self.parents,
            &spans,
            |node| {
                if !original_node(node as u32) {
                    return None;
                }
                self.source_node_cell(node as u32)
            },
        ))
    }

    /// Unchanged native source carrier behind this restricted span, if any.
    pub(super) fn source_span_cell(&self, span: usize) -> Option<usize> {
        let mut parent = None;
        for dart in self.drawing.source_darts(span) {
            let source = (dart / 2) as usize;
            debug_assert!(parent.is_none_or(|old| old == source));
            parent = Some(source);
        }
        parent
    }

    /// Native source support of one restricted site, excluding source-free guards.
    pub(super) fn source_node_cell(&self, node: u32) -> Option<SourceCell> {
        match self.origin(node) {
            Origin::Native(node) => Some(SourceCell::Node(node)),
            Origin::Span { dart, .. } => Some(SourceCell::Span((dart / 2) as usize)),
            Origin::Guard => None,
        }
    }

    /// Immediate-source node or exact straight-carrier parameter of a cut site.
    pub(super) fn source_site_location(&self, node: u32) -> Result<WindowSourceSite> {
        Ok(match self.origin(node) {
            Origin::Native(node) => WindowSourceSite::Node(node),
            Origin::Span { dart, .. } => {
                let points = self.source_dart_points(dart)?;
                let point = self.exact_site(node);
                WindowSourceSite::Span {
                    dart,
                    parameter: project_rational_segment(&points, &[
                        point.x.clone(),
                        point.y.clone(),
                    ])?,
                }
            },
            Origin::Guard => WindowSourceSite::Guard,
        })
    }

    /// Directed immediate carrier and geometric limits of this EVEN output span.
    pub(super) fn source_span_interval(
        &self,
        span: usize,
    ) -> Result<Option<(u32, [ExactRational; 2])>> {
        let Some(dart) = self.drawing.source_dart(span) else {
            return Ok(None);
        };
        let points = self.source_dart_points(dart)?;
        let parameter = |node: u32| {
            let point = self.exact_site(node);
            project_rational_segment(&points, &[point.x.clone(), point.y.clone()])
        };
        let [first, last] = self.span_nodes(span);
        Ok(Some((dart, [parameter(first)?, parameter(last)?])))
    }

    fn source_dart_points(&self, dart: u32) -> Result<[[ExactRational; 2]; 2]> {
        let [first, last] = self.source.dart_nodes(dart);
        Ok([
            self.source.source_exact_site(first)?,
            self.source.source_exact_site(last)?,
        ])
    }

    /// Parent in the immediate source view's face namespace.
    ///
    /// `RegionSource::original_native_face` composes through nested views to the
    /// immutable construction; generated exteriors have no parent here.
    pub(super) fn original_face(&self, face: u32) -> Option<u32> {
        self.parent_face(face)
    }
}

impl WindowDrawing {
    /// Canonicalize exact incidence and recover ancestry once guard hosts are
    /// known. No source sampler or target representation participates here.
    fn from_contacts(
        sites: Sites,
        WindowCarriers { edges, inputs }: WindowCarriers,
        window_deltas: Option<Vec<i64>>,
        guard_hosts: Vec<(u32, u32)>,
        selection: &CellSelection,
        domains: Vec<WindowDomain>,
        half_period: Option<f64>,
    ) -> Result<Self> {
        // Exact source identities have finished interning. They need no literal
        // absolute embedding before the actual target frame is applied.
        drop(sites.keys);
        let cells = match KnownPlanarCells::from_exact(&sites.exact, &edges, &mut Unmetered)? {
            ControlFlow::Continue(cells) => cells,
            ControlFlow::Break(_) => {
                return Err(GeometryErrorKind::message(
                    "source-window exact incidence disagrees with its supplied contacts",
                ));
            },
        };
        // An excluded union gap may cross several original faces: carriers
        // inside that gap were deliberately not imported. Establish demand
        // before requiring a single original ancestor of a bounded face.
        let inside_windows = if let Some(window_deltas) = window_deltas {
            let deltas = (0..cells.span_count()).map(|span| {
                cells.input_uses(span).iter().fold(0_i64, |delta, item| {
                    #[expect(clippy::indexing_slicing, reason = "literal cell uses name the supplied carrier inputs that issued the window deltas")]
                    let input_delta = window_deltas[item.input];
                    delta.wrapping_add(if item.reversed {
                        input_delta.wrapping_neg()
                    } else {
                        input_delta
                    })
                })
            });
            rectangle_faces(&cells, deltas)?
        } else {
            // With strictly separated longitude intervals, every bounded
            // face lies in one rectangle and outside is the global face0.
            (0..cells.face_count()).map(|face| face != 0).collect()
        };
        let mut parents = vec![None; cells.face_count()];
        let mut spans = vec![false; cells.span_count()];
        for (span, selected) in spans.iter_mut().enumerate() {
            let dart = (span as u32).wrapping_mul(2);
            for input in oriented_uses(&cells, &inputs, span) {
                // Genuine closed boundary-only support remains independent of
                // either adjacent face's requested occupancy.
                *selected |= input.selected;
                for (side, parent) in input.faces.into_iter().enumerate() {
                    let face = cells.left_face(dart ^ side as u32) as usize;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "inside-window membership follows the bounded native face census"
                    )]
                    let inside = inside_windows[face];
                    if !inside {
                        continue;
                    }
                    if let Some(parent) = parent {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "parents are enrolled in the same bounded native face census"
                        )]
                        let previous = &mut parents[face];
                        if previous.is_some_and(|old| old != parent) {
                            return Err(GeometryErrorKind::message(
                                "source-window face ancestry disagrees",
                            ));
                        }
                        *previous = Some(parent);
                    }
                }
            }
        }
        if parents
            .iter()
            .zip(&inside_windows)
            .any(|(parent, inside)| *inside && parent.is_none())
        {
            return Err(GeometryErrorKind::message(
                "source-window face has no original ancestor",
            ));
        }
        let faces = parents
            .iter()
            .map(|parent| parent.is_some_and(|face| selection.face_selected(face as usize)))
            .collect();
        let node_count = cells.input_node_ordinals().len();
        let mut exact = sites.exact;
        cells.canonicalize_site_column(&mut exact);
        let mut origins = Vec::with_capacity(node_count);
        let mut nodes = Vec::with_capacity(node_count);
        for &site in cells.input_node_ordinals() {
            let site = site as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "the cell owner retained exact input ordinals in the aligned source-site state"
            )]
            let SiteState { origin, selected } = sites.state[site];
            origins.push(origin);
            nodes.push(selected);
        }
        let mut guard_faces = BTreeMap::new();
        for (site, face) in guard_hosts {
            guard_faces.insert(cells.input_node_image(site), vec![face]);
        }
        let both_banks = match half_period {
            Some(half_period) => covers_bank_pair(&domains, half_period)?,
            None => false,
        };
        Ok(Self {
            cells,
            exact,
            origins,
            inputs,
            parents,
            selection: CellSelection {
                faces,
                spans,
                nodes,
            },
            both_banks,
            domains: domains.into_iter().map(|domain| domain.limits).collect(),
            guard_faces,
        })
    }

    /// Known original input uses in the span's canonical direction.
    fn span_uses(&self, span: usize) -> impl Iterator<Item = Input> + '_ {
        oriented_uses(&self.cells, &self.inputs, span)
    }

    /// Directed immediate carriers, retaining the importer's ordered uses.
    fn source_darts(&self, span: usize) -> impl Iterator<Item = u32> + '_ {
        self.span_uses(span).filter_map(|input| input.source)
    }

    /// Original identity of a canonical output site.
    #[expect(
        clippy::indexing_slicing,
        reason = "this drawing retained an origin for every canonical site"
    )]
    fn origin(&self, node: u32) -> Origin {
        self.origins[node as usize]
    }

    /// Immediate source face; a generated exterior does not gain one.
    #[expect(
        clippy::indexing_slicing,
        reason = "this drawing retained a parent slot for every canonical face"
    )]
    fn parent_face(&self, face: u32) -> Option<u32> {
        self.parents[face as usize]
    }

    /// Whether face closure survives below dimension two without an original cell.
    pub(super) fn has_residual_guard_support(&self) -> bool {
        for span in 0..self.cells.span_count() {
            if self.selection.span_selected(span)
                && !self.has_source_carrier(span)
                && !self.selection.has_incident_area(&self.cells, span)
            {
                return true;
            }
        }
        self.guard_faces.keys().any(|&node| {
            self.selection.node_selected(node as usize)
                && self.cells.incident_darts(node).next().is_none()
        })
    }

    /// Root-free closure has source-face ancestry but no original node or carrier.
    pub(super) fn guard_node(&self, node: u32) -> bool {
        matches!(self.origin(node), Origin::Guard)
    }

    fn node_faces(&self, node: u32) -> Vec<u32> {
        let mut faces = self.guard_faces.get(&node).cloned().unwrap_or_default();
        for dart in self.cells.incident_darts(node) {
            faces.extend(self.span_face_ancestry((dart / 2) as usize));
        }
        faces.sort_unstable();
        faces.dedup();
        faces
    }

    /// Unordered face ancestry of every input use, including shared carriers.
    fn span_face_ancestry(&self, span: usize) -> impl Iterator<Item = u32> + '_ {
        self.span_uses(span)
            .flat_map(|input| input.faces.into_iter().flatten())
    }

    fn span_faces(&self, span: usize) -> Vec<u32> {
        let mut faces = self.span_face_ancestry(span).collect::<Vec<_>>();
        faces.sort_unstable();
        faces.dedup();
        faces
    }

    fn has_source_carrier(&self, span: usize) -> bool {
        self.source_darts(span).next().is_some()
    }

    /// Carrier-side ancestry remains meaningful when its current faces collapse.
    fn input_faces(&self, dart: u32) -> [Option<u32>; 2] {
        self.span_uses((dart / 2) as usize)
            .next()
            .expect("an imported span retains its first directed input")
            .orient(dart & 1 != 0)
            .faces
    }

    /// Orient the first immediate source carrier along this output span.
    fn source_dart(&self, span: usize) -> Option<u32> {
        self.source_darts(span).next()
    }

    /// Compose immediate node/span/face ancestry through one existing drawing.
    ///
    /// Incidence, exact coordinates and current selection remain this drawing's.
    /// Generated parent exteriors stay unavailable rather than becoming original
    /// face zero. No original source is reconstructed or geometrically matched.
    pub(super) fn flatten_ancestry(
        mut self,
        parent: &Self,
        guard_node: impl Fn(u32) -> bool,
        guard_span: impl Fn(usize) -> bool,
    ) -> Self {
        for faces in self.guard_faces.values_mut() {
            faces.retain_mut(|face| {
                let Some(original) = parent.parent_face(*face) else {
                    return false;
                };
                *face = original;
                true
            });
            faces.sort_unstable();
            faces.dedup();
        }
        for (node, origin) in self.origins.iter_mut().enumerate() {
            let closure = match *origin {
                Origin::Native(old) if guard_node(old) || parent.guard_node(old) => {
                    Some(parent.node_faces(old))
                },
                Origin::Span { dart, .. }
                    if guard_span((dart / 2) as usize)
                        || !parent.has_source_carrier((dart / 2) as usize) =>
                {
                    Some(parent.span_faces((dart / 2) as usize))
                },
                Origin::Native(_) | Origin::Span { .. } | Origin::Guard => None,
            };
            if let Some(faces) = closure {
                *origin = Origin::Guard;
                self.guard_faces.insert(node as u32, faces);
                continue;
            }
            *origin = match *origin {
                Origin::Native(node) => parent.origin(node),
                Origin::Span { dart, sides } => {
                    parent
                        .source_dart((dart / 2) as usize)
                        .map_or(Origin::Guard, |source| Origin::Span {
                            dart: source ^ (dart & 1),
                            sides,
                        })
                },
                Origin::Guard => Origin::Guard,
            };
        }
        for input in &mut self.inputs {
            let mut faces = input
                .faces
                .map(|face| face.and_then(|face| parent.parent_face(face)));
            if let Some(dart) = input.source {
                // An inherited line guard may have only current exterior0 on
                // both sides. Its actual carrier still has source-face closure.
                for (face, inherited) in faces.iter_mut().zip(parent.input_faces(dart)) {
                    if face.is_none() {
                        *face = inherited;
                    }
                }
                input.source = if guard_span((dart / 2) as usize) {
                    None
                } else {
                    parent
                        .source_dart((dart / 2) as usize)
                        .map(|source| source ^ (dart & 1))
                };
            }
            input.faces = faces;
        }
        for face in &mut self.parents {
            *face = face.and_then(|face| parent.parent_face(face));
        }
        self.both_banks &= parent.both_banks;
        self
    }
}

/// Union occupancy from the SAME known rectangle-side incidence.
///
/// The dual walk starts at the unbounded face and crosses signed boundary
/// counts. Internal rectangle walls cancel or retain positive depth; a bounded
/// gap has zero depth even when its original source face was selected.
fn rectangle_faces(
    cells: &impl CellTopology,
    deltas: impl Iterator<Item = i64>,
) -> Result<Vec<bool>> {
    // Evaluate each known span's delta once. Group the issued dual arcs in
    // the same per-face order without one growable buffer per source face.
    let deltas = deltas.collect::<Vec<_>>();
    let transitions = deltas
        .iter()
        .copied()
        .enumerate()
        .flat_map(|(span, delta)| {
            let [left, right] = cells.span_faces(span);
            [
                (right as usize, (left, delta)),
                (left as usize, (right, delta.wrapping_neg())),
            ]
        });
    let neighbors = CsrRows::group_admitted(cells.face_count(), transitions, (0, 0));
    drop(deltas);
    let mut depths = RectangleDepths::new(cells.face_count());
    let mut pending = vec![0_u32];
    while let Some(face) = pending.pop() {
        let depth = depths.known(face);
        for &(neighbor, delta) in neighbors.row(face as usize) {
            if depths.record(neighbor, depth.wrapping_add(delta))? {
                pending.push(neighbor);
            }
        }
    }
    Ok(depths.into_membership())
}

/// A consistent winding for each face in one prescribed rectangle union.
struct RectangleDepths(Vec<Option<i64>>);

impl RectangleDepths {
    fn new(faces: usize) -> Self {
        let mut depths = vec![None; faces];
        *depths
            .first_mut()
            .expect("global source windows retain the unbounded face") = Some(0);
        Self(depths)
    }

    /// Admit the expected winding and report whether the neighbor is newly reached.
    #[expect(
        clippy::indexing_slicing,
        reason = "crossings address the same admitted global face domain"
    )]
    fn record(&mut self, face: u32, depth: i64) -> Result<bool> {
        let slot = &mut self.0[face as usize];
        match slot {
            Some(previous) if *previous != depth => Err(GeometryErrorKind::message(
                "source-window rectangle winding disagrees with known incidence",
            )),
            Some(_) => Ok(false),
            None => {
                *slot = Some(depth);
                Ok(true)
            },
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the worklist contains only previously reached faces"
    )]
    fn known(&self, face: u32) -> i64 {
        self.0[face as usize].expect("a queued face has its rectangle winding")
    }

    fn into_membership(self) -> Vec<bool> {
        self.0
            .into_iter()
            .map(|depth| depth.expect("every global finite face joins the unbounded dual") > 0)
            .collect()
    }
}

/// Opening-bank availability comes from exact limits, never candidate filters.
fn covers_bank_pair(domains: &[WindowDomain], half_period: f64) -> Result<bool> {
    for bank in [-half_period, half_period] {
        let bank = ExactRational::from_f64(bank);
        let mut covered = false;
        for domain in domains {
            let [west, east] = &domain.limits.x;
            if bank.try_cmp(west)?.is_ge() && bank.try_cmp(east)?.is_le() {
                covered = true;
                break;
            }
        }
        if !covered {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Insert only known opposite-bank partners, then subdivide coincident carriers.
fn align_longitude_sides(
    sites: &mut Sites,
    carriers: &mut WindowCarriers,
    limits: &WindowLimits,
    selection: &CellSelection,
) -> Result<()> {
    let [west, east] = &limits.x;
    let mut latitudes = sites
        .exact
        .iter()
        .filter(|point| point.x == *west || point.x == *east)
        .map(|point| point.y.clone())
        .collect::<Vec<_>>();
    try_sort_by(&mut latitudes, ExactRational::try_cmp)?;
    latitudes.dedup();
    for latitude in &latitudes {
        for longitude in [west, east] {
            sites.intern(
                ExactChartPoint {
                    x: longitude.clone(),
                    y: latitude.clone(),
                },
                Origin::Guard,
                false,
            )?;
        }
    }
    subdivide_boundary_carriers(sites, carriers, limits, selection)
}

/// An exact supporting line; the index in `rectangle_sides` is the origin bit.
#[derive(Clone, Copy)]
struct RectangleSide<'a> {
    fixed_axis: usize,
    limit: &'a ExactRational,
}

impl RectangleSide<'_> {
    fn contains(self, point: &ExactChartPoint) -> bool {
        ordinate(point, self.fixed_axis) == self.limit
    }

    const fn along(self, point: &ExactChartPoint) -> &ExactRational {
        ordinate(point, self.fixed_axis ^ 1)
    }

    fn contact(self, node: u32, point: &ExactChartPoint) -> Option<BoundaryContact<'_>> {
        self.contains(point).then(|| BoundaryContact {
            node,
            along: self.along(point),
        })
    }
}

/// Keep the historical west, south, east, north origin-bit order.
fn rectangle_sides(limits: &WindowLimits) -> [RectangleSide<'_>; 4] {
    let [west, south, east, north] = limits.extents();
    [(0, west), (1, south), (0, east), (1, north)]
        .map(|(fixed_axis, limit)| RectangleSide { fixed_axis, limit })
}

fn side_mask(point: &ExactChartPoint, limits: &WindowLimits) -> u8 {
    rectangle_sides(limits)
        .into_iter()
        .enumerate()
        .fold(0, |mask, (bit, side)| {
            mask | (u8::from(side.contains(point)) << bit)
        })
}

/// A known site together with its borrowed position along the supporting line.
#[derive(Clone, Copy)]
struct BoundaryContact<'a> {
    node: u32,
    along: &'a ExactRational,
}

/// A carrier's interior contacts on its first matching side, in ascending order.
struct BoundaryCuts<'a> {
    contacts: &'a [BoundaryContact<'a>],
    increasing: bool,
}

/// Share known-contact subdivision between periodic seams and named bank joins.
///
/// The four sorted source-boundary lists supply actual known contacts, not
/// intersections inferred from a rounded coordinate. Original carrier ancestry
/// replaces Guard only where that same carrier contains the inserted contact.
fn subdivide_boundary_carriers(
    sites: &mut Sites,
    carriers: &mut WindowCarriers,
    limits: &WindowLimits,
    selection: &CellSelection,
) -> Result<()> {
    let mut boundaries = rectangle_sides(limits).map(|side| (side, Vec::new()));
    for (node, point) in sites.exact.iter().enumerate() {
        for (side, contacts) in &mut boundaries {
            if let Some(contact) = side.contact(node as u32, point) {
                contacts.push(contact);
            }
        }
    }
    for (_, contacts) in &mut boundaries {
        try_sort_by(contacts, |a, b| a.along.try_cmp(b.along))?;
    }
    let mut plans = Vec::with_capacity(carriers.inputs.len());
    let mut count = carriers.inputs.len();
    for &ends in &carriers.edges {
        let [a, b] = ends.map(|node| exact_site(&sites.exact, node));
        let Some((side, contacts)) = boundaries
            .iter()
            .find(|(side, _)| side.contains(a) && side.contains(b))
        else {
            plans.push(None);
            continue;
        };
        let (a, b) = (side.along(a), side.along(b));
        let increasing = a.try_cmp(b)?.is_lt();
        let (lower, upper) = if increasing { (a, b) } else { (b, a) };
        let start = boundary_partition(contacts, lower, true)?;
        let end = boundary_partition(contacts, upper, false)?;
        count = count
            .checked_add(end.wrapping_sub(start))
            .ok_or(ResourceError::SizeOverflow)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "both exact cut partitions were found in this same sorted contact slice"
        )]
        let contacts = &contacts[start..end];
        plans.push(Some(BoundaryCuts {
            contacts,
            increasing,
        }));
    }
    // Matching a whole boundary carrier can still qualify its end site.
    // Without any interior cuts, do that in place rather than copying edges.
    if count == carriers.inputs.len() {
        for ((&[_, end], &input), plan) in carriers.edges.iter().zip(&carriers.inputs).zip(plans) {
            if plan.is_some() {
                mark_boundary_contact(
                    &mut sites.state,
                    &sites.exact,
                    limits,
                    input.source,
                    boundary_closed(input, selection),
                    end,
                );
            }
        }
        return Ok(());
    }
    let WindowCarriers { edges, inputs } =
        std::mem::replace(carriers, WindowCarriers::with_capacity(count));
    for ((ends @ [start, end], input), plan) in edges.into_iter().zip(inputs).zip(plans) {
        let Some(BoundaryCuts {
            contacts,
            increasing,
        }) = plan
        else {
            carriers.push(ends, input);
            continue;
        };
        let closed = boundary_closed(input, selection);
        let mut previous = start;
        let mut append = |node| {
            mark_boundary_contact(
                &mut sites.state,
                &sites.exact,
                limits,
                input.source,
                closed,
                node,
            );
            carriers.push([previous, node], input);
            previous = node;
        };
        for contact in iter_in_direction(contacts.iter(), increasing) {
            append(contact.node);
        }
        append(end);
    }
    Ok(())
}

/// Whether the source carrier or either of its incident faces is selected.
fn boundary_closed(input: Input, selection: &CellSelection) -> bool {
    input.selected
        || input
            .faces
            .into_iter()
            .flatten()
            .any(|face| selection.face_selected(face as usize))
}

/// A named boundary contact inherits closed support and original carrier ancestry.
#[expect(
    clippy::indexing_slicing,
    reason = "contact IDs are issued by the aligned source site bank"
)]
fn mark_boundary_contact(
    state: &mut [SiteState],
    exact: &[ExactChartPoint],
    limits: &WindowLimits,
    source: Option<u32>,
    closed: bool,
    node: u32,
) {
    let site = &mut state[node as usize];
    site.selected |= closed;
    if matches!(site.origin, Origin::Guard) {
        site.origin = source.map_or(Origin::Guard, |dart| Origin::Span {
            dart,
            sides: side_mask(exact_site(exact, node), limits),
        });
    }
}

/// First boundary contact greater than, or not less than, the source limit.
fn boundary_partition(
    boundary: &[BoundaryContact<'_>],
    value: &ExactRational,
    after_equal: bool,
) -> Result<usize> {
    try_partition_point(boundary, |contact| {
        let order = contact.along.try_cmp(value)?;
        Ok(order.is_lt() || after_equal && order.is_eq())
    })
}

pub(super) fn exact_point(point: Point) -> ExactChartPoint {
    ExactChartPoint {
        x: ExactRational::from_f64(point.x),
        y: ExactRational::from_f64(point.y),
    }
}

const fn ordinate(point: &ExactChartPoint, axis: usize) -> &ExactRational {
    if axis == 0 { &point.x } else { &point.y }
}

fn interpolate(
    [a, b]: [&ExactChartPoint; 2],
    parameter: &ExactRational,
) -> Result<ExactChartPoint> {
    let ordinate = |a: &ExactRational, b: &ExactRational| {
        a.try_add(&b.try_subtract(a)?.try_product(parameter)?)
    };
    Ok(ExactChartPoint {
        x: ordinate(&a.x, &b.x)?,
        y: ordinate(&a.y, &b.y)?,
    })
}

pub(super) fn clip(
    points: [&ExactChartPoint; 2],
    limits: &[ExactRational; 4],
) -> Result<Option<[ExactRational; 2]>> {
    clip_extents(points, limits.each_ref())
}

fn clip_extents(
    [start, end]: [&ExactChartPoint; 2],
    [west, south, east, north]: [&ExactRational; 4],
) -> Result<Option<[ExactRational; 2]>> {
    let mut interval = [ExactRational::zero(), ExactRational::one()];
    for (a, b, low, high) in [
        (&start.x, &end.x, west, east),
        (&start.y, &end.y, south, north),
    ] {
        let delta = b.try_subtract(a)?;
        if delta.is_zero() {
            if a.try_cmp(low)?.is_lt() || a.try_cmp(high)?.is_gt() {
                return Ok(None);
            }
            continue;
        }
        let mut bounds = [
            low.try_subtract(a)?.try_quotient(&delta)?,
            high.try_subtract(a)?.try_quotient(&delta)?,
        ];
        if bounds[0].try_cmp(&bounds[1])?.is_gt() {
            bounds.reverse();
        }
        if bounds[0].try_cmp(&interval[0])?.is_gt() {
            interval[0] = bounds[0].clone();
        }
        if bounds[1].try_cmp(&interval[1])?.is_lt() {
            interval[1] = bounds[1].clone();
        }
        if interval[0].try_cmp(&interval[1])?.is_gt() {
            return Ok(None);
        }
    }
    Ok(Some(interval))
}

impl<C: RegionSource> RegionSource for WindowSource<C> {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(CellSelection {
            faces: self.selection.faces.clone(),
            spans: self.selection.spans.clone(),
            nodes: self.selection.nodes.clone(),
        })
    }
    fn prepare_source_windows<Account: super::RegionAccounts>(
        &self,
        windows: &[Bounds],
        _axes: CoordinateAxes,
        _context: &super::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
        _precision: &super::ConversionPrecision,
        _budget: &mut Account,
    ) -> Result<Option<super::source_view::SourceRestrictionDrawing>> {
        let selected = self.selection();
        let clipped = self.restrict_windows(windows, selected)?;
        let (_, drawing) = clipped.into_drawing();
        Ok(Some(
            super::source_view::SourceRestrictionDrawing::Straight(drawing),
        ))
    }

    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<super::source_placement::grid::SourceGridCurve>> {
        let nodes = self.dart_nodes(dart);
        Ok(Some(
            super::source_placement::grid::SourceGridCurve::Literal([
                self.source_exact_site(nodes[0])?,
                self.source_exact_site(nodes[1])?,
            ]),
        ))
    }
    fn native_circle_inputs(
        &self,
        span: usize,
        circle: &super::source_view::SourceCircle,
    ) -> Result<bool> {
        let points = self
            .span_nodes(span)
            .map(|node| self.source_exact_site(node));
        let [first, last] = points;
        circle.ordinary_limits(self.source_catalog(), &[first?, last?])
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(super::source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        let Some((parent, mut parameters)) = self.source_span_interval((dart / 2) as usize)? else {
            return Ok(super::source_location::OriginalSampleProjection::Complete);
        };
        if dart & 1 != 0 {
            parameters.reverse();
        }
        self.source
            .visit_original_native_intervals(parent, |interval| {
                visit(interval.restrict([&parameters[0], &parameters[1]])?)
            })
    }

    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        match self.source_site_location(node)? {
            WindowSourceSite::Node(parent) => {
                self.source.visit_node_native_parameters(parent, visit)
            },
            WindowSourceSite::Span { dart, parameter } => {
                if matches!(
                    self.source_catalog().domain,
                    crate::geometry::TopologyDomain::Spherical(_)
                ) {
                    // A straight proof chord cannot issue angular incidence.
                    return Ok(super::source_location::OriginalSampleProjection::Unresolved);
                }
                self.source
                    .visit_original_native_intervals(dart, |interval| {
                        visit(interval.span(), interval.at(&parameter)?)
                    })
            },
            WindowSourceSite::Guard => {
                Ok(super::source_location::OriginalSampleProjection::Complete)
            },
        }
    }

    fn visit_spherical_node_stations<Visitor: FnMut(SphericalCarrierStation) -> Result<()>>(
        &self,
        node: u32,
        original: &RetainedSphericalSource,
        visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        use super::source_location::OriginalSampleProjection;
        match self.origin(node) {
            Origin::Native(parent) => self
                .source
                .visit_spherical_node_stations(parent, original, visit),
            Origin::Span { .. } => Ok(OriginalSampleProjection::Unresolved),
            Origin::Guard => Ok(OriginalSampleProjection::Complete),
        }
    }

    fn source_parameter_resolution(
        &self,
        _dart: u32,
        sampling: super::SpanSampling,
    ) -> super::source_placement::SourceParameterResolution {
        use super::source_placement::SourceParameterResolution;
        match sampling {
            super::SpanSampling::Native | super::SpanSampling::Guard => {
                SourceParameterResolution::Exact
            },
            super::SpanSampling::Original(root) => match self.source_catalog().source_root(root) {
                Some(RootSourceData::PlanarEdge(_) | RootSourceData::Point(_)) => {
                    SourceParameterResolution::Exact
                },
                _ => SourceParameterResolution::NativeScalar,
            },
        }
    }
    fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
        self.source.original_native_rays(span)
    }
    fn original_native_face(&self, face: u32) -> Option<u32> {
        self.original_face(face)
            .and_then(|parent| self.source.original_native_face(parent))
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        match self.origin(node) {
            Origin::Native(original) => self.source.visit_node_original_carriers(original, visit),
            Origin::Span { dart, .. } => self.source.visit_original_carriers(dart, visit),
            Origin::Guard => Ok(()),
        }
    }

    fn original_geometry(
        &self,
        address: &super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.source.original_geometry(address)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        visit: Visitor,
    ) -> Result<()> {
        if let Some(parent) = self.source_span_cell((dart / 2) as usize) {
            let parent = u32::try_from(parent.checked_mul(2).ok_or(ResourceError::SizeOverflow)?)
                .map_err(|_| ResourceError::SizeOverflow)?;
            self.source.visit_original_carriers(parent, visit)?;
        }
        Ok(())
    }

    fn recipient_layouts(&self) -> Option<Vec<SelectedLayout>> {
        self.recipient_layouts_with_original_cells(|_| true, |_| true)
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(
            self.source
                .polygon_faces()?
                .project(self.parents.as_slice()),
        )
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Feature(row))
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Polygon(polygon))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.source.source_catalog()
    }
    fn restricts_original_support(&self) -> bool {
        true
    }
    fn current_drawing_envelopes(&self) -> Result<Option<Vec<crate::geometry::SourceEnvelope>>> {
        super::source_view::component_envelopes(self, |face| {
            self.selection().face_selected(face as usize)
        })
        .map(Some)
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        Ok(self.cells.node_observation(node).point())
    }
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        let point = self.exact_site(node);
        Ok([point.x.clone(), point.y.clone()])
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        super::intervals::exact_straight_interval_cover(self, dart, [
            &ExactRational::zero(),
            &ExactRational::one(),
        ])
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: super::SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        if matches!(sampling, super::SpanSampling::Original(_)) {
            if let Some(parent) = self.source_span_cell((dart / 2) as usize) {
                let parent = u32::try_from(parent.wrapping_mul(2))
                    .map_err(|_| ResourceError::SizeOverflow)?;
                if let Some(cover) = self
                    .source
                    .source_exact_interval_coordinate_cover(parent, sampling, parameters)?
                {
                    return super::intervals::projected_straight_cover(self, dart, cover);
                }
            }
            // The native owner can still lend a complete coarser carrier.
            self.native_span_coordinate_cover(dart)
        } else {
            // This restriction owns literal straight native carriers and guards;
            // no angular-arc endpoint-box inference is made.
            super::intervals::exact_straight_interval_cover(self, dart, parameters)
        }
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let [x, y] = self.sample_native_exact(dart, parameter)?;
        Ok(Point::new_raw_xy(x.round()?, y.round()?))
    }
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        super::sample_planar_exact(self, dart, parameter)
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        super::sample_planar_fraction(self, dart, parameter)
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        self.project_native_exact(dart, &[
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ])?
        .round()
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        let point = if let Some(parent) = self.source_span_cell((dart / 2) as usize) {
            let parent =
                u32::try_from(parent.wrapping_mul(2)).map_err(|_| ResourceError::SizeOverflow)?;
            let fraction = self.source.project_native_exact(parent, point)?;
            self.source.sample_native_fraction(parent, &fraction)?
        } else {
            point.clone()
        };
        super::project_planar_exact(self, dart, &point)
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        self.source_ranges(dart)?
            .into_iter()
            .map(|(root, [start, end])| Ok((root, [start.round()?, end.round()?])))
            .collect()
    }
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        let mut ranges = Vec::new();
        for source in self.drawing.source_darts((dart / 2) as usize) {
            ranges.extend(self.source.source_ranges(source ^ (dart & 1))?);
        }
        super::coalesced_source_ranges(ranges)
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        nodes
            .iter()
            .map(|&node| match self.origin(node) {
                Origin::Native(old) => Ok(self
                    .source
                    .request_nodes(&[old], axes)?
                    .pop()
                    .expect("one source request row")),
                Origin::Span { dart, .. } => {
                    self.source
                        .request_span_point(dart, &self.source_exact_site(node)?, axes)
                },
                Origin::Guard => Ok(RequestRowInput {
                    axes,
                    requests: Vec::new(),
                }),
            })
            .collect()
    }
    fn span_endpoint_parameter(
        &self,
        dart: u32,
        end: bool,
        root: RootId,
    ) -> Result<Option<ExactRational>> {
        if !matches!(
            self.source_catalog().source_root(root),
            Some(RootSourceData::PlanarEdge(_))
        ) || !self
            .source_ranges(dart)?
            .iter()
            .any(|(candidate, _)| *candidate == root)
        {
            return Ok(None);
        }
        // The declared Cartesian root supplies this logical geometry clock.
        // Retained field requests may evaluate a different one-sided input.
        let [first, last] = self.span_nodes((dart / 2) as usize);
        let node = if end ^ (dart & 1 != 0) { last } else { first };
        super::source_placement::project(
            self,
            dart,
            super::SpanSampling::Original(root),
            &self.source_exact_site(node)?,
        )
        .map(Some)
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        match self.origin(node) {
            Origin::Native(old) => self.source.original_endpoints(old, root),
            Origin::Span { .. } | Origin::Guard => Ok([false; 2]),
        }
    }

    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        match self.origin(node) {
            Origin::Native(old) => self.source.native_publication_causes(old, roots),
            Origin::Span { sides, .. } => Ok(roots
                .iter()
                .flat_map(|request| {
                    (0..4_u8).filter_map(move |side| {
                        (sides & (1 << side) != 0).then_some(PublicationCause::WindowCut {
                            root: request.root(),
                            side,
                            slot: 0,
                        })
                    })
                })
                .collect()),
            Origin::Guard => Ok(Vec::new()),
        }
    }
}

impl<C: RegionSource> CellTopology for WindowSource<C> {
    fn node_count(&self) -> usize {
        self.cells.node_count()
    }
    fn span_count(&self) -> usize {
        self.cells.span_count()
    }
    fn face_count(&self) -> usize {
        self.parents.len()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.cells.left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells.successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_hosts()
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::resolve_records;
    use super::*;
    use crate::crs::TransformOptions;
    use crate::geometry::SourceArcContext;
    use crate::geometry::graph::{ArealLayout, CellWalk};
    use crate::geometry::overlay::{ExactSourceInventory, SelectedPlanarComplex};

    #[test]
    fn a_whole_carrier_marks_its_boundary_end_without_subdividing() {
        let domain = WindowDomain::from_bounds(Bounds::new_raw(0.0, 0.0, 1.0, 1.0));
        let mut sites = Sites::new().unwrap();
        let start = sites
            .intern(
                exact_point(Point::new_raw_xy(0.0, 0.0)),
                Origin::Native(0),
                false,
            )
            .unwrap();
        let end = sites
            .intern(
                exact_point(Point::new_raw_xy(1.0, 0.0)),
                Origin::Guard,
                false,
            )
            .unwrap();
        let mut carriers = WindowCarriers::with_capacity(1);
        carriers.push([start, end], Input {
            source: Some(6),
            faces: [Some(0), None],
            selected: false,
        });
        let selection = CellSelection {
            faces: vec![true],
            spans: vec![],
            nodes: vec![],
        };
        subdivide_boundary_carriers(&mut sites, &mut carriers, &domain.limits, &selection).unwrap();
        assert_eq!(carriers.edges, [[start, end]]);
        let [_, end] = sites.state.as_slice() else {
            panic!("the same pair of boundary sites remains");
        };
        assert!(end.selected);
        assert!(matches!(end.origin, Origin::Span { dart: 6, sides: 6 }));
    }

    #[test]
    fn rectangle_unions_align_original_carriers_and_preserve_bounded_gaps() {
        for (input, windows, area, has_original) in [
            (
                "POLYGON((-3 -3,0.5 -3,0.5 3,-3 3,-3 -3))",
                vec![
                    Bounds::new_raw(-4.0, -4.0, 4.0, 4.0),
                    Bounds::new_raw(-1.0, -1.0, 1.0, 1.0),
                ],
                21.0,
                true,
            ),
            (
                "POLYGON((-3 -3,0.5 -3,0.5 3,-3 3,-3 -3))",
                vec![
                    Bounds::new_raw(-4.0, -4.0, 1.0, 1.0),
                    Bounds::new_raw(-1.0, -1.0, 4.0, 4.0),
                ],
                17.0,
                true,
            ),
            (
                "POLYGON((-4 -4,4 -4,4 4,-4 4,-4 -4))",
                vec![
                    Bounds::new_raw(-3.0, -3.0, 3.0, -1.0),
                    Bounds::new_raw(-3.0, 1.0, 3.0, 3.0),
                    Bounds::new_raw(-3.0, -1.0, -1.0, 1.0),
                    Bounds::new_raw(1.0, -1.0, 3.0, 1.0),
                ],
                32.0,
                false,
            ),
            (
                "POLYGON((-4 -4,0.5 -4,0.5 4,-4 4,-4 -4))",
                vec![
                    Bounds::new_raw(-3.0, -3.0, 3.0, -1.0),
                    Bounds::new_raw(-3.0, 1.0, 3.0, 3.0),
                    Bounds::new_raw(-3.0, -1.0, -1.0, 1.0),
                    Bounds::new_raw(1.0, -1.0, 3.0, 1.0),
                ],
                18.0,
                true,
            ),
            (
                "POLYGON((-3 -3,0.5 -3,0.5 3,-3 3,-3 -3))",
                vec![
                    Bounds::new_raw(0.5, -4.0, 4.0, 4.0),
                    Bounds::new_raw(-4.0, -4.0, 0.5, 4.0),
                ],
                21.0,
                true,
            ),
        ] {
            let original = crate::geometry::OriginalSource::build_rows(
                crate::geometry::TopologyDomain::Cartesian,
                &[crate::io::parse_wkt(input).unwrap()],
                &mut crate::geometry::ExpansionBudget::new("to_space", "rectangle union"),
            )
            .unwrap();
            let crate::geometry::OriginalSource::Planar(source) = original else {
                unreachable!()
            };
            let view = WindowSource::build_windows(
                std::sync::Arc::clone(&source),
                &windows,
                &source.conversion_selection(),
            )
            .unwrap();
            let selection = view.selection();
            let layout = selected_layout(&view, selection);
            let ArealLayout::Boundaries(walks) = layout.areal else {
                panic!("the requested union retains its actual bounded area");
            };
            let mut twice = ExactRational::zero();
            for (_, walk) in walks {
                for &dart in walk.darts() {
                    let [a, b] = view.span_nodes((dart / 2) as usize);
                    let [a, b] = if dart & 1 == 0 { [a, b] } else { [b, a] };
                    let [ax, ay] = view.source_exact_site(a).unwrap();
                    let [bx, by] = view.source_exact_site(b).unwrap();
                    twice = twice
                        .try_add(
                            &ax.try_product(&by)
                                .unwrap()
                                .try_subtract(&ay.try_product(&bx).unwrap())
                                .unwrap(),
                        )
                        .unwrap();
                }
            }
            assert_eq!(twice, ExactRational::from_f64(area * 2.0), "{input}");
            let mut original_uses = 0;
            for span in 0..view.span_count() {
                let mut uses = 0;
                view.visit_original_carriers((span as u32).wrapping_mul(2), |_| {
                    uses += 1;
                    Ok(())
                })
                .unwrap();
                assert!(uses <= 1, "one original carrier has no duplicate cover use");
                original_uses += uses;
            }
            assert_eq!(original_uses != 0, has_original);
        }
    }

    #[test]
    fn outward_window_filters_do_not_admit_absent_opening_banks() {
        let one = ExactRational::one();
        let delta = one
            .try_quotient(&ExactRational::from_f64(2.0_f64.powi(60)))
            .unwrap();
        let west = ExactRational::from_f64(-1.0).try_add(&delta).unwrap();
        let east = one.try_subtract(&delta).unwrap();
        assert_eq!(west.outward_bounds().unwrap().0, -1.0);
        assert_eq!(east.outward_bounds().unwrap().1, 1.0);
        let inset = WindowDomain::from_exact(WindowLimits::from_extents([
            west,
            ExactRational::from_f64(-1.0),
            east,
            one,
        ]))
        .unwrap();
        let full = WindowDomain::from_bounds(Bounds::new_raw(-1.0, -1.0, 1.0, 1.0));
        assert_eq!(inset.filter, full.filter);
        assert!(!covers_bank_pair(std::slice::from_ref(&inset), 1.0).unwrap(),);
        assert!(covers_bank_pair(std::slice::from_ref(&full), 1.0).unwrap());
    }

    #[test]
    fn named_boundary_alignment_splits_the_same_original_carrier_on_both_sides() {
        let input = crate::io::parse_wkt(
            "POLYGON ZM((-1 -1 10 100,0 -1 20 200,0 1 40 400,-1 1 30 300,-1 -1 10 100))",
        )
        .unwrap();
        let mut work = crate::geometry::ExpansionBudget::new("to_space", "known source alignment");
        let original = crate::geometry::OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Cartesian,
            &[input],
            &mut work,
        )
        .unwrap();
        let crate::geometry::OriginalSource::Planar(source) = original else {
            panic!("one frozen Cartesian owner retains the polygon");
        };
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let point = ExactChartPoint {
            x: ExactRational::zero(),
            y: third.clone(),
        };
        for bounds in [[-1.0, -1.0, 0.0, 1.0], [0.0, -1.0, 1.0, 1.0]] {
            let view = WindowSource::build_exact_window_aligned(
                std::sync::Arc::clone(&source),
                bounds.map(ExactRational::from_f64),
                &source.conversion_selection(),
                &BTreeSet::new(),
                std::slice::from_ref(&point),
            )
            .unwrap();
            let node = (0..view.node_count())
                .find(|&node| {
                    view.source_exact_site(node as u32).unwrap()
                        == [ExactRational::zero(), third.clone()]
                })
                .expect("the named rational contact remains in this source namespace")
                as u32;
            let carriers = view
                .incident_darts(node)
                .filter(|&dart| !view.source_intervals(dart).unwrap().is_empty())
                .collect::<Vec<_>>();
            assert_eq!(
                carriers.len(),
                2,
                "the original boundary is split at its known contact"
            );
            let mut ends = carriers
                .iter()
                .map(|&dart| {
                    let pair = view.span_nodes((dart / 2) as usize);
                    let other = pair[usize::from(pair[0] == node)];
                    view.source_exact_site(other).unwrap()[1].clone()
                })
                .collect::<Vec<_>>();
            try_sort_by(&mut ends, ExactRational::try_cmp).unwrap();
            assert_eq!(ends, [ExactRational::from_f64(-1.0), ExactRational::one()],);
            assert!(std::ptr::eq(view.source_catalog(), source.source_catalog()));
            let requests = view.request_nodes(&[node], CoordinateAxes::XYZM).unwrap();
            assert!(!requests[0].requests.is_empty());
            for request in &requests[0].requests {
                assert_eq!(
                    view.original_endpoints(node, request.root()).unwrap(),
                    [false; 2]
                );
            }
        }
    }

    #[test]
    fn rational_window_cuts_keep_exact_source_incidence_before_native_narrowing() {
        use crate::geometry::segments::interpolation::interpolate_rational_segment;

        let input = crate::io::parse_wkt("LINESTRING(0 0,1 1)").unwrap();
        let mut work = crate::geometry::ExpansionBudget::new("to_space", "rational source cuts");
        let original = crate::geometry::OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Cartesian,
            &[input],
            &mut work,
        )
        .unwrap();
        let crate::geometry::OriginalSource::Planar(source) = original else {
            panic!("a Cartesian line retains its frozen source owner");
        };
        let selection = source.conversion_selection();
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let view = WindowSource::build_exact_window(
            source,
            [
                third.clone(),
                ExactRational::from_f64(-1.0),
                ExactRational::one(),
                ExactRational::from_f64(2.0),
            ],
            &selection,
        )
        .unwrap();
        let layout = view.selected_layout();
        assert_eq!(layout.lines.len(), 1);
        let endpoints = layout.lines[0]
            .nodes(&view)
            .map(|node| view.source_exact_site(node).unwrap())
            .collect::<Vec<_>>();
        assert!(endpoints.contains(&[third.clone(), third.clone()]));
        assert!(endpoints.contains(&[ExactRational::one(), ExactRational::one()]));
        for &dart in layout.lines[0].darts() {
            let span = (dart / 2) as usize;
            let (source, [start, end]) = view.source_span_interval(span).unwrap().unwrap();
            assert!(start.try_cmp(&end).unwrap().is_lt());
            let carrier = view.source_dart_points(source).unwrap();
            for (node, parameter) in view.span_nodes(span).into_iter().zip([start, end]) {
                assert_eq!(
                    interpolate_rational_segment(&carrier, &parameter).unwrap(),
                    view.source_exact_site(node).unwrap(),
                );
            }
        }
        assert_ne!(
            third,
            ExactRational::from_f64(third.round().unwrap()),
            "the cut has no binary64 spelling to substitute for source incidence",
        );
    }

    #[test]
    fn isolated_point_windows_retain_their_own_source_face_after_import() {
        let shapes = ["POLYGON((-2 0,0 0,0 2,-2 2,-2 0))", "POINT(3 1)"]
            .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let mut budget = crate::geometry::ExpansionBudget::new("to_space", "point window hosts");
        let original = crate::geometry::OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Cartesian,
            &shapes,
            &mut budget,
        )
        .unwrap();
        let crate::geometry::OriginalSource::Planar(source) = original else {
            unreachable!()
        };
        let selection = source.conversion_selection();
        // The stored point enters the restriction before either generated guard,
        // but the importer places it last. Only the middle site is in the polygon.
        let windows = [-3.0, -1.0, 3.0].map(|x| Bounds::new_raw(x, 1.0, x, 1.0));
        let view = WindowSource::build_windows(source, &windows, &selection).unwrap();
        for (row, x) in [(0, -1.0), (1, 3.0)] {
            let layout = selected_layout(&view, &view.row_selection(row).unwrap());
            let [node] = layout.points.as_slice() else {
                panic!("each row retains exactly its own isolated point");
            };
            assert_eq!(
                view.source_exact_site(*node).unwrap(),
                [x, 1.0].map(ExactRational::from_f64)
            );
        }
    }

    #[test]
    fn restricted_row_layouts_preserve_area_and_boundary_only_contacts() {
        let shapes = [
            "POLYGON((-1 -1,5 -1,5 5,-1 5,-1 -1))",
            "POLYGON((4 0,6 0,6 4,4 4,4 0))",
            "POLYGON((4 4,6 4,6 6,4 6,4 4))",
            "LINESTRING(-1 2,5 2)",
            "POINT(0 1)",
            "POLYGON((2 -1,5 -1,5 5,2 5,2 -1))",
            "POLYGON((-1 -1,5 -1,5 5,-1 5,-1 -1))",
        ]
        .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
        let mut budget = crate::geometry::ExpansionBudget::new("to_space", "restricted rows");
        let source = crate::geometry::OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Cartesian,
            &shapes,
            &mut budget,
        )
        .unwrap();
        let crate::geometry::OriginalSource::Planar(source) = source else {
            unreachable!("Cartesian construction retains its native planar owner");
        };
        let selection = source.conversion_selection();
        let restricted =
            WindowSource::build_windows(source, &[Bounds::new_raw(0.0, 0.0, 4.0, 4.0)], &selection)
                .unwrap();
        let layouts = restricted
            .recipient_layouts()
            .expect("native row sets are lent");
        assert_eq!(layouts.len(), shapes.len());
        assert!(matches!(layouts[0].areal, ArealLayout::Boundaries(_)));
        assert!(matches!(layouts[1].areal, ArealLayout::Empty));
        assert_eq!(layouts[1].lines.len(), 1);
        assert!(matches!(layouts[2].areal, ArealLayout::Empty));
        assert!(layouts[2].lines.is_empty());
        assert_eq!(layouts[2].points.len(), 1);
        assert_eq!(layouts[3].lines.len(), 1);
        assert_eq!(layouts[4].points.len(), 1);
        // Later rows reuse part or all of the first row's directed boundary.
        assert!(matches!(layouts[5].areal, ArealLayout::Boundaries(_)));
        assert!(matches!(layouts[6].areal, ArealLayout::Boundaries(_)));
        let darts = |walk: &CellWalk| {
            let mut darts = walk.darts().to_vec();
            darts.sort_unstable();
            darts
        };
        for (row, layout) in layouts.iter().enumerate() {
            let dense = selected_layout(&restricted, &restricted.row_selection(row).unwrap());
            match (&layout.areal, &dense.areal) {
                (ArealLayout::Empty, ArealLayout::Empty)
                | (ArealLayout::Full, ArealLayout::Full) => {},
                (ArealLayout::Boundaries(actual), ArealLayout::Boundaries(expected)) => {
                    let normalize = |walks: &[(usize, CellWalk)]| {
                        let mut walks = walks
                            .iter()
                            .map(|(_, walk)| darts(walk))
                            .collect::<Vec<_>>();
                        walks.sort_unstable();
                        walks
                    };
                    assert_eq!(normalize(actual), normalize(expected), "row {row}");
                },
                _ => panic!("the source row's occupied dimension must agree"),
            }
            let mut actual = layout.lines.iter().map(darts).collect::<Vec<_>>();
            let mut expected = dense.lines.iter().map(darts).collect::<Vec<_>>();
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "row {row}");
            assert_eq!(layout.points, dense.points, "row {row}");
        }
    }

    #[test]
    fn nested_windows_preserve_hidden_original_polygon_members() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((0 0,10 0,10 10,0 10,0 0)),\
             POLYGON((2 2,4 2,4 4,2 4,2 2)))",
        )
        .unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget =
            crate::geometry::ExpansionBudget::for_input("to_space", "member restriction control");
        let original =
            SelectedPlanarComplex::build_original(&inventory, "to_space", &mut budget).unwrap();
        let selection = original.conversion_selection();
        let first = WindowSource::build_windows(
            original,
            &[Bounds::new_raw(1.0, 1.0, 9.0, 9.0)],
            &selection,
        )
        .unwrap();
        let selection = first.scoped_selection(OriginalScope::Feature(0)).unwrap();
        let source =
            WindowSource::build_windows(first, &[Bounds::new_raw(3.0, 1.0, 8.0, 8.0)], &selection)
                .unwrap();
        assert_eq!(source.source_catalog().row_count, 1);
        let layouts = source.polygon_layouts().unwrap();
        assert_eq!(layouts.len(), 2);
        for (polygon, expected) in [[3.0, 1.0, 8.0, 8.0], [3.0, 2.0, 4.0, 4.0]]
            .into_iter()
            .enumerate()
        {
            let ArealLayout::Boundaries(walks) = &layouts[polygon].areal else {
                panic!("each original member retains bounded restricted area");
            };
            let points = walks
                .iter()
                .flat_map(|(_, walk)| walk.nodes(&source))
                .map(|node| source.source_site(node).unwrap())
                .collect::<Vec<_>>();
            let bounds = points.iter().fold(
                [
                    f64::INFINITY,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::NEG_INFINITY,
                ],
                |bounds, point| {
                    [
                        bounds[0].min(point.x),
                        bounds[1].min(point.y),
                        bounds[2].max(point.x),
                        bounds[3].max(point.y),
                    ]
                },
            );
            assert_eq!(bounds, expected);
            let selection = source.polygon_selection(polygon).unwrap();
            assert!(selection.faces.iter().any(|&selected| selected));
        }
    }

    #[test]
    fn exact_window_carriers_keep_their_literal_source_sheet() {
        use crate::geographic::GeographicFrame;
        use crate::geometry::topology::{SelectedChartComplex, SelectedChartCut};
        use crate::geometry::{Polygon, Shape};

        let frame = GeographicFrame::crs84();
        for bounds in [
            Bounds::new_raw(-180.0, 0.0, -135.0, 40.0),
            Bounds::new_raw(135.0, 0.0, 180.0, 40.0),
        ] {
            let original = std::sync::Arc::new(
                SelectedChartComplex::build_original(&Shape::Polygon(Polygon::full()), frame)
                    .unwrap(),
            );
            let cut = SelectedChartCut::open_complete_chart(original).unwrap();
            let selection = cut.scoped_selection(OriginalScope::Feature(0)).unwrap();
            let source = WindowSource::build_windows(cut, &[bounds], &selection).unwrap();
            assert!(
                source.span_count() > 0,
                "Full retains its finite window guards"
            );
            let zero = ExactRational::zero();
            let one = ExactRational::one();
            let quarter = ExactRational::from_f64(0.25);
            let three_quarters = ExactRational::from_f64(0.75);
            for span in 0..source.span_count() {
                let dart = u32::try_from(span).unwrap().wrapping_mul(2);
                for dart in [dart, dart ^ 1] {
                    let whole = source.native_span_coordinate_cover(dart).unwrap().unwrap();
                    assert!(
                        whole.minx() >= bounds.minx()
                            && whole.maxx() <= bounds.maxx()
                            && whole.miny() >= bounds.miny()
                            && whole.maxy() <= bounds.maxy()
                    );
                    let sheet = crate::crs::SourceCoordinateSheet::Geographic(frame);
                    assert_eq!(sheet.longitude(whole.minx()).unwrap(), whole.minx());
                    assert_eq!(sheet.longitude(whole.maxx()).unwrap(), whole.maxx());
                    let child = source
                        .source_exact_interval_coordinate_cover(
                            dart,
                            super::super::SpanSampling::Native,
                            [&quarter, &three_quarters],
                        )
                        .unwrap()
                        .unwrap();
                    assert!(
                        child.maxx() - child.minx() < whole.maxx() - whole.minx()
                            || child.maxy() - child.miny() < whole.maxy() - whole.miny()
                    );
                    for (parameter, cover) in [
                        (&zero, whole),
                        (&quarter, child),
                        (&ExactRational::from_f64(0.5), child),
                        (&three_quarters, child),
                        (&one, whole),
                    ] {
                        let point = source.sample_native_fraction(dart, parameter).unwrap();
                        for (coordinate, [lower, upper]) in point
                            .iter()
                            .zip([[cover.minx(), cover.maxx()], [cover.miny(), cover.maxy()]])
                        {
                            assert!(
                                coordinate
                                    .try_cmp(&ExactRational::from_f64(lower))
                                    .unwrap()
                                    .is_ge()
                                    && coordinate
                                        .try_cmp(&ExactRational::from_f64(upper))
                                        .unwrap()
                                        .is_le()
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn finite_opening_does_not_reclassify_an_original_full_member() {
        use crate::geographic::GeographicFrame;
        use crate::geometry::topology::{SelectedChartComplex, SelectedChartCut};
        use crate::geometry::{Polygon, Shape};
        let finite = crate::io::parse_wkt("POLYGON((1 1,2 1,2 2,1 2,1 1))").unwrap();
        let shape =
            Shape::geometry_collection(vec![Shape::Polygon(Polygon::full()), finite]).unwrap();
        let original = std::sync::Arc::new(
            SelectedChartComplex::build_original(&shape, GeographicFrame::crs84()).unwrap(),
        );
        let cut = SelectedChartCut::open_complete_chart(original).unwrap();
        let selection = cut.scoped_selection(OriginalScope::Feature(0)).unwrap();
        let source = WindowSource::build_windows(
            cut,
            &[Bounds::new_raw(1.25, 1.25, 1.75, 1.75)],
            &selection,
        )
        .unwrap();
        let layouts = source.polygon_layouts().unwrap();
        assert!(
            layouts
                .iter()
                .all(|layout| matches!(layout.areal, ArealLayout::Boundaries(_)))
        );
        let faces = source.polygon_faces().unwrap();
        assert!(
            faces.native_full(0),
            "the finite guard is not an original Full outline"
        );
        assert!(
            !faces.native_full(1),
            "restriction cannot promote the finite sibling to Full"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn original_window_event_reaches_tile_affine_before_absolute_narrowing() {
        use crate::crs::TransformOptions;
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geometry::space::Space;
        use crate::geometry::space_conversion::{SpaceShapeTransform, TileSampling};
        use crate::geometry::{TileGrid, ZOrdinate};

        let input = crate::io::parse_wkt(
            "LINESTRING ZM(1000000000000000 -2000000000000000 0 0,\
             1000000000000001 1000000000000000 3 30)",
        )
        .unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[input]).unwrap();
        let mut budget = crate::geometry::ExpansionBudget::for_input("to_space", "tile control");
        let source = SelectedPlanarComplex::build(&inventory, "to_space", &mut budget).unwrap();
        let selection = source.conversion_selection();
        let origin = 1e15;
        // This is a literal source restriction under the actual coordinate
        // identity, not an inferred preimage of a nonlinear target rectangle.
        let source = WindowSource::build_windows(
            source,
            &[Bounds::new_raw(origin, 0.0, origin + 1.0, 1.0)],
            &selection,
        )
        .unwrap();
        let node = source
            .selected_layout()
            .lines
            .iter()
            .flat_map(|walk| walk.nodes(&source))
            .find(|&node| source.source_exact_site(node).unwrap()[1].is_zero())
            .expect("the original line meets the admitted source-window bottom");
        let requests = source.request_nodes(&[node], CoordinateAxes::XYZM).unwrap();
        assert!(!requests[0].requests.is_empty());
        for request in &requests[0].requests {
            assert_eq!(
                source.original_endpoints(node, request.root()).unwrap(),
                [false; 2]
            );
        }
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let grid = TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 256).unwrap();
        let dart = source.selected_layout().lines[0].darts()[0];
        let midpoint = source.sample_native_exact(dart, 0.5).unwrap();
        assert_eq!(midpoint[1], ExactRational::from_f64(0.5));
        let cover = source.native_span_coordinate_cover(dart).unwrap().unwrap();
        for (coordinate, [lower, upper]) in midpoint
            .iter()
            .zip([[cover.minx(), cover.maxx()], [cover.miny(), cover.maxy()]])
        {
            assert!(
                coordinate
                    .try_cmp(&ExactRational::from_f64(lower))
                    .unwrap()
                    .is_ge()
            );
            assert!(
                coordinate
                    .try_cmp(&ExactRational::from_f64(upper))
                    .unwrap()
                    .is_le()
            );
        }
        assert_eq!(
            source.project_native_exact(dart, &midpoint).unwrap(),
            ExactRational::from_f64(0.5)
        );
        operation
            .coordinates
            .with_request(|coordinates| {
                let sampling = TileSampling::new(coordinates, &grid);
                let point = source.sample_tile_site(node, ZOrdinate(None), sampling)?;
                assert_eq!(point, [
                    ExactRational::from_f64(512.0).try_quotient(&ExactRational::from_f64(3.0))?,
                    ExactRational::from_f64(128.0),
                ]);
                assert_eq!(point[0].round()?.round(), 171.0);
                let midpoint_tile = sampling.sample_exact(&midpoint, ZOrdinate(None))?;
                let expected_fraction = ExactRational::from_f64(2e15)
                    .try_add(&ExactRational::from_f64(0.5))?
                    .try_quotient(&ExactRational::from_f64(3e15))?;
                assert_eq!(
                    midpoint_tile[0],
                    expected_fraction.try_product(&ExactRational::from_f64(256.0))?
                );
                assert_eq!(midpoint_tile[1], ExactRational::from_f64(64.0));
                let premature = source.source_site(node)?;
                assert_eq!(
                    sampling.sample(premature)?[0],
                    ExactRational::from_f64(160.0)
                );
                // Geometry precision never replaces the original recipient's
                // field requests or their independent actual-Z execution.
                let mut inputs = Vec::new();
                for row in &requests {
                    let mut samples = Vec::new();
                    source.visit_node_field_sources(node, &row.requests, |request, location| {
                        samples.push(super::super::output::FieldSample {
                            request: request.clone(),
                            location,
                        });
                        Ok(())
                    })?;
                    inputs.push(samples);
                }
                let values = resolve_records(
                    source.source_catalog(),
                    &requests,
                    &inputs,
                    coordinates,
                    &SourceArcContext::cartesian(),
                )?;
                let parameter_roundoff = 3.0 * f64::EPSILON;
                approx::assert_abs_diff_eq!(
                    values[0].z_value().unwrap(),
                    2.0,
                    epsilon = parameter_roundoff
                );
                approx::assert_abs_diff_eq!(
                    values[0].m_value().unwrap(),
                    20.0,
                    epsilon = 30.0 * f64::EPSILON
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS operations")]
    fn source_window_keeps_distinct_events_with_one_absolute_witness() {
        use crate::crs::TransformOptions;
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geometry::space::Space;
        use crate::geometry::space_conversion::{SpaceShapeTransform, TileSampling};
        use crate::geometry::{TileGrid, ZOrdinate};

        let input = crate::io::parse_wkt(
            "MULTILINESTRING(\
             (1000000000000000 -2000000000000000,1000000000000001 1000000000000000),\
             (1000000000000000 -21,1000000000000001 11))",
        )
        .unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[input]).unwrap();
        let mut budget = crate::geometry::ExpansionBudget::for_input("to_space", "tile control");
        let source = SelectedPlanarComplex::build(&inventory, "to_space", &mut budget).unwrap();
        let selection = source.conversion_selection();
        let origin = 1e15;
        let source = WindowSource::build_windows(
            source,
            &[Bounds::new_raw(origin, 0.0, origin + 1.0, 1.0)],
            &selection,
        )
        .unwrap();
        let mut nodes = source
            .selected_layout()
            .lines
            .iter()
            .flat_map(|walk| walk.nodes(&source))
            .filter(|&node| source.source_exact_site(node).unwrap()[1].is_zero())
            .collect::<Vec<_>>();
        nodes.sort_unstable();
        nodes.dedup();
        assert_eq!(nodes.len(), 2);
        assert_eq!(source.source_site(nodes[0]).unwrap().x, origin + 0.625);
        assert_eq!(source.source_site(nodes[1]).unwrap().x, origin + 0.625);
        let mut second_line_requests = 0;
        for &node in &nodes {
            for request in source
                .request_nodes(&[node], CoordinateAxes::XY)
                .unwrap()
                .pop()
                .unwrap()
                .requests
            {
                let Some(RootSourceData::PlanarEdge(points)) =
                    source.source_catalog().source_root(request.root())
                else {
                    panic!("window requests retain original Cartesian roots");
                };
                let [south, north] = points.map(|point| point.y);
                if crate::geometry::same_topological_coordinate(south, -21.0)
                    && crate::geometry::same_topological_coordinate(north, 11.0)
                {
                    second_line_requests += 1;
                    assert_eq!(
                        *request.parameter(),
                        ExactRational::from_f64(21.0)
                            .try_quotient(&ExactRational::from_f64(32.0))
                            .unwrap()
                    );
                    assert_eq!(
                        source.original_endpoints(node, request.root()).unwrap(),
                        [false; 2]
                    );
                }
            }
        }
        assert_eq!(second_line_requests, 1);
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let operation = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let grid = TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 256).unwrap();
        operation
            .coordinates
            .with_request(|coordinates| {
                let sampling = TileSampling::new(coordinates, &grid);
                let mut x = nodes
                    .iter()
                    .map(|&node| {
                        source
                            .sample_tile_site(node, ZOrdinate(None), sampling)
                            .map(|point| point[0].clone())
                    })
                    .collect::<Result<Vec<_>>>()?;
                try_sort_by(&mut x, ExactRational::try_cmp)?;
                assert_eq!(x, [
                    ExactRational::from_f64(168.0),
                    ExactRational::from_f64(512.0).try_quotient(&ExactRational::from_f64(3.0))?,
                ]);
                assert_eq!(x[0].round()?.round(), 168.0);
                assert_eq!(x[1].round()?.round(), 171.0);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS admission")]
    fn rational_native_fraction_reaches_final_original_z_without_parameter_narrowing() {
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geometry::space::Space;
        use crate::geometry::space_conversion::SpaceShapeTransform;
        let input = crate::io::parse_wkt("LINESTRING Z(0 -1 -1e308,0 1 1e308)").unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[input]).unwrap();
        let mut work = crate::geometry::ExpansionBudget::for_input("to_space", "field control");
        let original = SelectedPlanarComplex::build(&inventory, "to_space", &mut work).unwrap();
        let selection = original.conversion_selection();
        let source = WindowSource::build_windows(
            original,
            &[Bounds::new_raw(-1.0, -1.0, 1.0, 1.0)],
            &selection,
        )
        .unwrap();
        let mut dart = source.selected_layout().lines[0].darts()[0];
        if source.sample_native(dart, 0.0).unwrap().y > 0.0 {
            dart ^= 1;
        }
        let quantum = 2.0_f64.powi(-59);
        let parameter = ExactRational::from_f64(0.5)
            .try_add(
                &ExactRational::from_f64(quantum)
                    .try_product(&ExactRational::from_f64(0.5))
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(parameter.round().unwrap(), 0.5);
        let point = source.sample_native_fraction(dart, &parameter).unwrap();
        assert_eq!(point[1], ExactRational::from_f64(quantum));
        let request = source
            .request_span_point(dart, &point, CoordinateAxes::XYZ)
            .unwrap();
        assert_eq!(request.requests.len(), 1);
        assert_eq!(*request.requests[0].parameter(), parameter);
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let values = transform
            .coordinates
            .with_request(|held| {
                let location = Point::new_raw_xy(point[0].round()?, point[1].round()?);
                resolve_records(
                    source.source_catalog(),
                    std::slice::from_ref(&request),
                    &[request
                        .requests
                        .iter()
                        .map(|request| super::super::output::FieldSample {
                            request: request.clone(),
                            location,
                        })
                        .collect()],
                    held,
                    &SourceArcContext::cartesian(),
                )
            })
            .unwrap();
        assert_eq!(values[0].z_value().unwrap(), 1e308 * quantum);
    }

    #[test]
    fn one_source_window_set_keeps_separated_original_curve_intervals() {
        let shape = crate::io::parse_wkt("LINESTRING (0 0,720 0)").unwrap();
        let inventory = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let mut budget = crate::geometry::ExpansionBudget::new("to_space", "window-set control");
        let source = SelectedPlanarComplex::build(&inventory, "to_space", &mut budget).unwrap();
        let selection = source.conversion_selection();
        let windows = [
            Bounds::new_raw(-1.0, -5.0, 1.0, 5.0),
            Bounds::new_raw(359.0, -5.0, 361.0, 5.0),
            Bounds::new_raw(719.0, -5.0, 721.0, 5.0),
        ];
        let source = WindowSource::build_windows(source, &windows, &selection).unwrap();
        let layout = source.selected_layout();
        assert_eq!(layout.lines.len(), 3);
        assert!(layout.points.is_empty());
        let mut intervals = layout
            .lines
            .iter()
            .map(|walk| {
                let mut coordinates = walk
                    .nodes(&source)
                    .map(|node| source.source_site(node).unwrap().x)
                    .collect::<Vec<_>>();
                coordinates.sort_unstable_by(f64::total_cmp);
                [coordinates[0], *coordinates.last().unwrap()]
            })
            .collect::<Vec<_>>();
        intervals.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(intervals, [[0.0, 1.0], [359.0, 361.0], [719.0, 720.0]]);
    }
}
