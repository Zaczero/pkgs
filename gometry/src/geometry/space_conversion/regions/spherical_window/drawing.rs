//! Computational spherical atlas subdivisions for prescribed source windows.
//!
//! Computational node, span and face IDs own proof connectivity. Semantic
//! ancestry separately lends original records and native sampler clocks.
//! Prescribed contacts retain algebraic incidence before coordinate nomination;
//! rectangle guards remain isolated atlas-face witnesses until drawing admission.
//! Parallel-side nominations preserve that incidence when angular rounding would
//! otherwise turn a strict native interval into a guard overlap.

use std::ops::Range;
use std::sync::Arc;

use super::super::source_view::OriginalNativeInterval;
use super::super::{PublicationCause, RegionSource};
use super::stations::{StationGroup, StationGroups, StationNomination, separate_nominations};
use crate::collections::try_binary_search_by;
use crate::error::{ResourceError, Result};
use crate::geometry::graph::support::PolygonFaces;
use crate::geometry::graph::{CellSelection, CellTopology, forward_dart, try_forward_dart};
use crate::geometry::ordinates::{RequestRowInput, RootId, RootRequest};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::source_curve::parameter_interval;
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::topology::{
    OriginalWindowSite, RetainedSphericalSource, SphericalCarrierStation, SphericalWindowContact,
};
use crate::geometry::{Bounds, CoordinateAxes, ExactRational, Point, same_topological_coordinate};

/// One computational restriction with optional semantic sampler ancestry.
struct Span {
    /// Canonical computational dart, not a semantic source identity.
    atlas_dart: u32,
    nodes: [u32; 2],
    /// Coordinate nominations in the raw computational clock.
    interval: [ExactRational; 2],
    /// Actual sampler clock on the even semantic carrier, if one exists.
    native: Option<OriginalNativeInterval>,
}

impl Span {
    /// Limits in the clock used by the chosen source sampler, not its proxy.
    fn sampler_limits(&self) -> [&ExactRational; 2] {
        self.native.as_ref().map_or_else(
            || self.interval.each_ref(),
            OriginalNativeInterval::directed,
        )
    }
}

/// Prescribed carrier contact or independently hosted rectangle guard site.
enum Origin {
    Span {
        previous: u32,
        /// Represented incidence, independent of the execution station.
        root: SphericalWindowContact,
    },
    Guard {
        face: u32,
    },
}

struct Site {
    point: Point,
    origin: Origin,
}

/// Original contact and every window side it actually meets.
struct ContactRoot {
    contact: SphericalWindowContact,
    roles: Vec<(usize, u8)>,
}

type OriginalCut = StationNomination<ContactRoot>;

/// Identify an exact endpoint in a settled piece. Computational endpoint
/// ports bracket the strict cuts; a coincident root issued by another window
/// resolves to the same offset.
fn original_cut_offset(
    source: &RetainedSphericalSource,
    endpoints: [u32; 2],
    cuts: &[OriginalCut],
    site: &OriginalWindowSite,
) -> Result<usize> {
    let contact = match site {
        OriginalWindowSite::Port(node) if *node == endpoints[0] => return Ok(0),
        OriginalWindowSite::Port(node) if *node == endpoints[1] => {
            return Ok(cuts.len().wrapping_add(1));
        },
        OriginalWindowSite::Port(_) => unreachable!("port belongs to this piece"),
        OriginalWindowSite::Interior(contact) => contact,
    };
    let offset = try_binary_search_by(cuts, |cut| {
        source.compare_window_contacts(&cut.root.contact, contact)
    })?
    .expect("both boundaries of a finite overlap were collected");
    Ok(offset.strict_add(1))
}

fn settle_original_cuts(
    source: &RetainedSphericalSource,
    mut receipts: Vec<(SphericalWindowContact, usize, u8)>,
) -> Result<Vec<OriginalCut>> {
    try_sort_by(&mut receipts, |a, b| {
        source.compare_window_contacts(&a.0, &b.0)
    })?;
    let mut cuts: Vec<OriginalCut> = Vec::new();
    for (contact, window, sides) in receipts {
        if let Some(last) = cuts.last_mut()
            && source
                .compare_window_contacts(&last.root.contact, &contact)?
                .is_eq()
        {
            last.root.roles.push((window, sides));
        } else {
            let station = source.nominate_window_contact(&contact)?;
            cuts.push(StationNomination {
                root: ContactRoot {
                    contact,
                    roles: vec![(window, sides)],
                },
                station,
            });
        }
    }
    separate_nominations(&mut cuts, |root, probe| {
        source.window_contact_against(&root.contact, probe)
    })?;
    Ok(cuts)
}

/// Gather strict receipts without conflating literal bank roles with one
/// physical contact. Finite side overlaps are reported by their two exact
/// endpoints, which can be resolved after all windows have been settled.
fn collect_original_window(
    source: &RetainedSphericalSource,
    bounds: Bounds,
    window: usize,
    cuts: &mut [Vec<(SphericalWindowContact, usize, u8)>],
    contacts: &mut Vec<ContactSides>,
    mut visit_overlap: impl FnMut(u32, [&OriginalWindowSite; 2], u8) -> Result<()>,
) -> Result<()> {
    let mut isolated = Vec::new();
    source.visit_drawing_window(
        bounds,
        |node, sides| {
            if sides != 0 {
                isolated.push(ContactSides {
                    node,
                    window,
                    sides,
                });
            }
            Ok(())
        },
        |dart, points, overlaps| {
            for (index, (site, mask)) in points.iter().enumerate() {
                let roles = *mask;
                let incident_overlap = index
                    .checked_sub(1)
                    .and_then(|i| overlaps.get(i))
                    .copied()
                    .unwrap_or(0)
                    | overlaps.get(index).copied().unwrap_or(0);
                match site {
                    OriginalWindowSite::Port(node) if roles != 0 => {
                        contacts.push(ContactSides {
                            node: *node,
                            window,
                            sides: roles,
                        });
                    },
                    OriginalWindowSite::Interior(contact)
                        if roles | incident_overlap != 0 =>
                    {
                        #[expect(clippy::indexing_slicing, reason = "window contacts name darts in the cut column's computational atlas")]
                        let piece_cuts = &mut cuts[(dart / 2) as usize];
                        piece_cuts.push((contact.clone(), window, roles));
                    },
                    OriginalWindowSite::Port(_) | OriginalWindowSite::Interior(_) => {},
                }
            }
            for (ends, &mask) in points.array_windows::<2>().zip(overlaps) {
                if mask != 0 {
                    visit_overlap(dart, [&ends[0].0, &ends[1].0], mask)?;
                }
            }
            Ok(())
        },
    )?;
    contacts.extend(isolated);
    Ok(())
}

/// Exact contact settlement for one computational piece. Offsets index the
/// final subdivision word, with the original start at zero.
struct OriginalPieceCuts {
    cuts: Vec<OriginalCut>,
    coincident: Vec<(Range<usize>, usize, u8)>,
    semantic: Option<Vec<ExactRational>>,
}

/// Settled topology and source intervals for the full computational window.
/// Strict cut nodes follow the atlas's original node prefix.
struct OriginalWindowSubdivision {
    spans: Vec<Span>,
    ranges: Vec<Range<u32>>,
    cuts: Vec<(Point, SphericalWindowContact, u32)>,
    contacts: Vec<ContactSides>,
    coincident_sides: Vec<CoincidentSides>,
}

impl OriginalWindowSubdivision {
    fn build(original: &Arc<RetainedSphericalSource>, windows: &[Bounds]) -> Result<Self> {
        let (pieces, contacts) = prepare_original_cuts(original, windows)?;
        let atlas = original.computational_topology();
        let frame = original.sources().spherical_frame();
        let mut subdivision = Self {
            spans: Vec::with_capacity(pieces.len()),
            ranges: Vec::with_capacity(pieces.len()),
            cuts: Vec::new(),
            contacts,
            coincident_sides: Vec::new(),
        };
        for (span, piece) in pieces.iter().enumerate() {
            let dart = try_forward_dart(span)?;
            let [start, end] = atlas.span_nodes(span);
            let capacity = piece
                .cuts
                .len()
                .checked_add(2)
                .ok_or(ResourceError::SizeOverflow)?;
            let mut nodes = Vec::with_capacity(capacity);
            nodes.push(start);
            for cut in &piece.cuts {
                let node = atlas
                    .node_count()
                    .checked_add(subdivision.cuts.len())
                    .and_then(|node| u32::try_from(node).ok())
                    .ok_or(ResourceError::SizeOverflow)?;
                let previous = subdivision
                    .spans
                    .len()
                    .checked_add(nodes.len().wrapping_sub(1))
                    .and_then(|span| u32::try_from(span).ok())
                    .ok_or(ResourceError::SizeOverflow)?;
                let roles = &cut.root.roles;
                let &(first_window, _) = roles
                    .first()
                    .expect("a settled contact retains its issuing window");
                #[expect(
                    clippy::indexing_slicing,
                    reason = "every contact role names the window that issued it"
                )]
                let band = windows[first_window];
                let point = crate::crs::SourceCoordinateSheet::Geographic(frame).point_near(
                    original.sample_computational(dart, &cut.station)?,
                    band.minx().midpoint(band.maxx()),
                )?;
                // Working coordinates have one spelling. Individual guard
                // visits retain their own literal side roles.
                let mut x = None;
                let mut y = None;
                for &(window, sides) in roles {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "each contact role comes from the admitted window enumeration"
                    )]
                    let coordinates = windows[window];
                    let [side_x, side_y] = contact_coordinates(sides, coordinates);
                    x = x.or(side_x);
                    y = y.or(side_y);
                    if sides != 0 {
                        subdivision.contacts.push(ContactSides {
                            node,
                            window,
                            sides,
                        });
                    }
                }
                let point = Point {
                    x: x.unwrap_or(point.x),
                    y: y.unwrap_or(point.y),
                    ..point
                };
                subdivision
                    .cuts
                    .push((point, cut.root.contact.clone(), previous));
                nodes.push(node);
            }
            nodes.push(end);
            subdivision.ranges.push(piece.append_children(
                original,
                dart,
                &nodes,
                &mut subdivision.spans,
                &mut subdivision.coincident_sides,
            )?);
        }
        subdivision
            .coincident_sides
            .sort_unstable_by_key(|item| (item.span, item.window));
        subdivision.coincident_sides.dedup_by(|a, b| {
            if (a.span, a.window) == (b.span, b.window) {
                b.sides |= a.sides;
                true
            } else {
                false
            }
        });
        Ok(subdivision)
    }
}

impl OriginalPieceCuts {
    /// Assemble consecutive children and side receipts in the drawing's own
    /// namespace. The caller has already issued one node per strict contact.
    fn append_children(
        &self,
        original: &Arc<RetainedSphericalSource>,
        dart: u32,
        nodes: &[u32],
        spans: &mut Vec<Span>,
        sides: &mut Vec<CoincidentSides>,
    ) -> Result<Range<u32>> {
        let first = u32::try_from(spans.len()).map_err(|_| ResourceError::SizeOverflow)?;
        debug_assert_eq!(nodes.len().checked_sub(2), Some(self.cuts.len()));
        let cuts = self.cuts.iter().map(Some);
        let starts = std::iter::once(None).chain(cuts.clone());
        let ends = cuts.chain(std::iter::once(None));
        let mut semantic = self.semantic.as_deref().map(|stations| {
            debug_assert_eq!(stations.len(), nodes.len());
            stations.array_windows::<2>()
        });
        for (&nodes, cuts) in nodes.array_windows::<2>().zip(starts.zip(ends)) {
            let stations = semantic.as_mut().map(|pairs| {
                pairs
                    .next()
                    .expect("each child has its two admitted stations")
            });
            let (interval, native) = Self::child(original, dart, cuts.into(), stations);
            spans.push(Span {
                atlas_dart: dart,
                nodes,
                interval,
                native,
            });
        }
        let end = u32::try_from(spans.len()).map_err(|_| ResourceError::SizeOverflow)?;
        end.checked_mul(2).ok_or(ResourceError::SizeOverflow)?;
        let first_index = first as usize;
        for (range, window, mask) in &self.coincident {
            // Local side receipts only cover children just appended above.
            sides.extend(range.clone().map(|offset| CoincidentSides {
                span: first_index.wrapping_add(offset),
                window: *window,
                sides: *mask,
            }));
        }
        Ok(first..end)
    }

    /// Loan a drawing child's exact semantic extent and its independent
    /// computational execution interval.
    fn child(
        original: &Arc<RetainedSphericalSource>,
        dart: u32,
        [first, last]: [Option<&OriginalCut>; 2],
        stations: Option<&[ExactRational; 2]>,
    ) -> ([ExactRational; 2], Option<OriginalNativeInterval>) {
        let execution = [
            first.map_or_else(ExactRational::zero, |cut| cut.station.clone()),
            last.map_or_else(ExactRational::one, |cut| cut.station.clone()),
        ];
        let bounds = original.window_carrier_bounds(dart, [
            first.map(|cut| &cut.root.contact),
            last.map(|cut| &cut.root.contact),
        ]);
        // A cut shared by adjacent children uses the same nomination on its
        // semantic carrier. Do not independently nominate the child's ends.
        let native = match (bounds, stations) {
            (Some(bounds), Some(stations)) => Some(OriginalNativeInterval::spherical(
                bounds,
                stations.each_ref().map(Clone::clone),
            )),
            (None, None) => None,
            _ => unreachable!("semantic bounds and stations are issued together"),
        };
        (execution, native)
    }
}

/// Settle the whole bank union before assigning output node identities or
/// deriving the semantic intervals of the resulting drawing spans.
fn prepare_original_cuts(
    source: &Arc<RetainedSphericalSource>,
    windows: &[Bounds],
) -> Result<(Vec<OriginalPieceCuts>, Vec<ContactSides>)> {
    let atlas = source.computational_topology();
    let mut contacts = Vec::new();
    let mut cuts = std::iter::repeat_with(Vec::new)
        .take(atlas.span_count())
        .collect::<Vec<_>>();
    let mut overlaps = std::iter::repeat_with(Vec::new)
        .take(atlas.span_count())
        .collect::<Vec<_>>();
    for (window, &bounds) in windows.iter().enumerate() {
        collect_original_window(
            source,
            bounds,
            window,
            &mut cuts,
            &mut contacts,
            |dart, [first, last], sides| {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "overlap callbacks use the issuing computational atlas's span order"
                )]
                let piece_overlaps = &mut overlaps[(dart / 2) as usize];
                piece_overlaps.push(([first.clone(), last.clone()], window, sides));
                Ok(())
            },
        )?;
    }
    let mut pieces = cuts
        .into_iter()
        .zip(overlaps)
        .enumerate()
        .map(|(span, (receipts, sides))| -> Result<_> {
            let cuts = settle_original_cuts(source, receipts)?;
            let ends = atlas.span_nodes(span);
            let coincident = sides
                .into_iter()
                .map(|([a, b], window, mask)| {
                    let from = original_cut_offset(source, ends, &cuts, &a)?;
                    let to = original_cut_offset(source, ends, &cuts, &b)?;
                    debug_assert!(from < to);
                    Ok((from..to, window, mask))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(OriginalPieceCuts {
                cuts,
                coincident,
                semantic: None,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    nominate_semantic_word(source, &mut pieces)?;
    Ok((pieces, contacts))
}

/// Reuse one execution station for every occurrence of the same exact
/// carrier station, including ports shared by neighboring cube pieces.
fn nominate_semantic_word(
    source: &Arc<RetainedSphericalSource>,
    pieces: &mut [OriginalPieceCuts],
) -> Result<()> {
    // A use lends its final semantic slot, so sorting may reorder occurrences
    // without maintaining a second set of subdivision-word indices.
    struct StationUse<'word> {
        station: SphericalCarrierStation,
        output: &'word mut ExactRational,
    }
    let mut uses = Vec::new();
    for (piece, cuts) in pieces.iter_mut().enumerate() {
        let dart = try_forward_dart(piece)?;
        let Some(bounds) = source.carrier_bounds(dart) else {
            continue;
        };
        let word = cuts
            .semantic
            .insert(vec![ExactRational::zero(); cuts.cuts.len().wrapping_add(2)]);
        let (first, tail) = word.split_first_mut().expect("original start slot");
        let (last, interior) = tail.split_last_mut().expect("original end slot");
        let [start, end] = source.span_nodes(bounds.span());
        // The atlas already resolves genuine semantic endpoints. Only
        // interior ports and strict contacts require nomination.
        for (output, station) in [first, last].into_iter().zip(bounds.stations()) {
            match station.semantic_node(source) {
                Some(node) if node == start => {},
                Some(node) if node == end => *output = ExactRational::one(),
                _ => uses.push(StationUse { station, output }),
            }
        }
        for (cut, output) in cuts.cuts.iter().zip(interior) {
            let bounds = source
                .window_carrier_bounds(dart, [None, Some(&cut.root.contact)])
                .expect("the computational piece has an original carrier");
            let [_, station] = bounds.stations();
            uses.push(StationUse { station, output });
        }
    }
    try_sort_by(&mut uses, |a, b| {
        let order = a.station.span().cmp(&b.station.span());
        if order.is_eq() {
            source.compare_stations(&a.station, &b.station)
        } else {
            Ok(order)
        }
    })?;
    for span in uses.chunk_by_mut(|a, b| a.station.span() == b.station.span()) {
        let mut pending = StationGroups::new(span);
        let mut groups = Vec::new();
        while let Some(group) = pending.next(|first, candidate| {
            Ok(source
                .compare_stations(&first.station, &candidate.station)?
                .is_eq())
        })? {
            groups.push(group);
        }
        let mut nominations = groups
            .into_iter()
            .map(|root| {
                let station = source.nominate_station(&root.first.station)?;
                Ok(StationNomination { root, station })
            })
            .collect::<Result<Vec<_>>>()?;
        separate_nominations(&mut nominations, |group, probe| {
            source.station_against(&group.first.station, probe)
        })?;
        for StationNomination {
            root: StationGroup { first, aliases },
            station,
        } in nominations
        {
            for usage in aliases {
                *usage.output = station.clone();
            }
            *first.output = station;
        }
    }
    Ok(())
}

/// An actual boundary contact, excluding conditioning meridians.
struct ContactSides {
    node: u32,
    window: usize,
    sides: u8,
}

/// A drawing span's producer-established boundary coincidence.
struct CoincidentSides {
    span: usize,
    window: usize,
    sides: u8,
}

/// A geometric window port can spell either bank of one physical source site.
#[derive(Clone, Copy)]
pub(super) struct GuardPort {
    pub(super) node: u32,
    pub(super) point: Point,
}

/// One rectangle's fixed ports within the shared original-source drawing.
struct WindowGuards {
    bounds: Bounds,
    ports: [Vec<GuardPort>; 4],
}

impl WindowGuards {
    /// Already admitted sites on the requested latitude boundary.
    fn parallel_ports(&self, north: bool) -> &[GuardPort] {
        let [_, south, _, upper] = &self.ports;
        if north { upper } else { south }
    }

    /// Publish a conditioning site on exactly this parallel and incident meridians.
    fn add_parallel_port(&mut self, port: GuardPort, north: bool) {
        let [west, south, east, upper] = &mut self.ports;
        if north { upper } else { south }.push(port);
        if same_topological_coordinate(port.point.x, self.bounds.minx()) {
            west.push(port);
        }
        if same_topological_coordinate(port.point.x, self.bounds.maxx()) {
            east.push(port);
        }
    }
}

/// Full computational atlas with prescribed cuts and isolated guard witnesses.
pub(in crate::geometry::space_conversion) struct WindowDrawing {
    pub(super) original: Arc<RetainedSphericalSource>,
    spans: Vec<Span>,
    ranges: Vec<Range<u32>>,
    sites: Vec<Site>,
    /// Coincidence declared by the same native owner that collected contacts.
    coincident_sides: Vec<CoincidentSides>,
    contacts: Vec<ContactSides>,
    /// Existing native event nodes and corner/conditioning witnesses per side.
    guards: Vec<WindowGuards>,
}

impl WindowDrawing {
    /// Read one admitted subdivision span in this view's own namespace.
    #[expect(
        clippy::indexing_slicing,
        reason = "selected span ordinals come from this subdivision"
    )]
    fn span_at(&self, ordinal: usize) -> &Span {
        &self.spans[ordinal]
    }

    /// Read the carrier shared by the two directed departures.
    fn span_for_dart(&self, dart: u32) -> &Span {
        self.span_at((dart / 2) as usize)
    }

    /// The four physical side lists for an already admitted window.
    pub(super) fn guard_sides(&self, window: usize) -> &[Vec<GuardPort>; 4] {
        &self.guard_at(window).ports
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "window ordinals are issued from this drawing's input list"
    )]
    fn guard_at(&self, window: usize) -> &WindowGuards {
        &self.guards[window]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "collected and pending guard sites retain their issuing window"
    )]
    const fn guard_at_mut(guards: &mut [WindowGuards], window: usize) -> &mut WindowGuards {
        &mut guards[window]
    }

    /// Cover the same computational or semantic sampler as the live window.
    /// Include its fixed wall coordinates and its one-step latitude positioning.
    pub(super) fn native_interval_cover(
        &self,
        span_index: usize,
        parameters: [&ExactRational; 2],
        fractions: [f64; 2],
    ) -> Result<Option<Vec<Bounds>>> {
        let span = self.span_at(span_index);
        let base = span.sampler_limits();
        let width = base[1].try_subtract(base[0])?;
        let compose = |parameter: &ExactRational| base[0].try_add(&width.try_product(parameter)?);
        let limits = [compose(parameters[0])?, compose(parameters[1])?];
        let width = limits[1].try_subtract(&limits[0])?;
        let at = |fraction: f64| {
            limits[0].try_add(&width.try_product(&ExactRational::from_f64(fraction))?)
        };
        let range = [at(fractions[0])?, at(fractions[1])?];
        let range = parameter_interval(range.each_ref())?;
        let covers = if let Some(native) = &span.native {
            self.original.sampler_cover(native.span(), range)?
        } else {
            self.original
                .computational_sampler_cover(span.atlas_dart, range)?
        };
        let Some(mut covers) = covers else {
            return Ok(None);
        };
        if let Some(native) = &span.native {
            // The semantic executor switches to literal sites at the carrier
            // ends, including when reached through a restricted sampler.
            for (parameter, node) in [0.0, 1.0]
                .into_iter()
                .zip(self.original.span_nodes(native.span()))
            {
                if range.lower() <= parameter && parameter <= range.upper() {
                    let point = self.original.source_site(node)?;
                    covers.push(Bounds::new_raw(point.x, point.y, point.x, point.y));
                }
            }
        }
        let [x, y] = self.pinned_axes(span_index);
        Ok(Some({
            covers
                .into_iter()
                .map(|cover| {
                    let [west, east] = x.map_or_else(|| [cover.minx(), cover.maxx()], |x| [x; 2]);
                    let [south, north] = y.map_or_else(|| [cover.miny(), cover.maxy()], |y| [y; 2]);
                    Bounds::new_raw(west, south.next_down(), east, north.next_up())
                })
                .collect()
        }))
    }

    /// Native coincidences of one admitted span in window order.
    fn span_coincidences(&self, span: usize) -> impl Iterator<Item = &CoincidentSides> {
        let first = self
            .coincident_sides
            .partition_point(|item| item.span < span);
        self.coincident_sides
            .iter()
            .skip(first)
            .take_while(move |item| item.span == span)
    }

    /// Physical contact roles of one admitted node in window order.
    fn node_contacts(&self, node: u32) -> impl Iterator<Item = &ContactSides> {
        let first = self.contacts.partition_point(|item| item.node < node);
        self.contacts
            .iter()
            .skip(first)
            .take_while(move |item| item.node == node)
    }

    /// Literal wall-coordinate overrides, in the same order as their issuer.
    fn pinned_axes(&self, span: usize) -> [Option<f64>; 2] {
        let mut pinned = [None; 2];
        let [x, y] = &mut pinned;
        for item in self.span_coincidences(span) {
            let bounds = self.guard_at(item.window).bounds;
            for (side, value) in [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                .into_iter()
                .enumerate()
            {
                if item.sides & (1 << side) != 0 {
                    if side & 1 == 0 {
                        *x = Some(value);
                    } else {
                        *y = Some(value);
                    }
                }
            }
        }
        pinned
    }

    /// Whether this is the unrestricted atlas of the exact captured source.
    ///
    /// This preserves whole-source area, not literal sampler-input identity at
    /// computational carrier sites.
    pub(in crate::geometry::space_conversion::regions) fn is_whole_atlas_of(
        &self,
        original: &Arc<RetainedSphericalSource>,
    ) -> bool {
        self.guards.is_empty() && Arc::ptr_eq(&self.original, original)
    }

    /// Source-native angular axes; normal degrees are confined to native queries.
    pub(super) fn frame(&self) -> crate::geographic::GeographicFrame {
        self.original.sources().spherical_frame()
    }

    /// Subdivide the same original carriers at every periodic viewport boundary.
    pub(in crate::geometry::space_conversion::regions) fn build_windows(
        original: Arc<RetainedSphericalSource>,
        windows: &[Bounds],
    ) -> Result<Self> {
        let OriginalWindowSubdivision {
            spans,
            ranges,
            cuts,
            contacts,
            coincident_sides,
        } = OriginalWindowSubdivision::build(&original, windows)?;
        let mut drawing = Self {
            original,
            spans,
            ranges,
            sites: cuts
                .into_iter()
                .map(|(point, root, previous)| Site {
                    point,
                    origin: Origin::Span { previous, root },
                })
                .collect(),
            coincident_sides,
            contacts,
            guards: windows
                .iter()
                .map(|&bounds| WindowGuards {
                    bounds,
                    ports: std::array::from_fn(|_| Vec::new()),
                })
                .collect(),
        };
        drawing.collect_guards()?;
        Ok(drawing)
    }

    fn push_site(&mut self, point: Point, origin: Origin) -> Result<u32> {
        let node = self
            .original
            .computational_topology()
            .node_count()
            .checked_add(self.sites.len())
            .ok_or(ResourceError::SizeOverflow)?;
        let node = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
        self.sites.push(Site { point, origin });
        Ok(node)
    }

    /// Keep a coordinate nomination on its native direction's strict parallel sides.
    ///
    /// Angular decoding can round an entire short noncoincident arc onto a guard.
    /// Directed rounding separates that same retained station from the wall; it
    /// does not grant coincidence, move a guard or choose another source clock.
    fn nominate_latitude(
        &self,
        mut point: Point,
        compare: impl Fn(f64) -> Result<std::cmp::Ordering>,
    ) -> Result<Point> {
        // Written equality only selects ambiguous nominations for exact work.
        // It supplies neither native contact nor a whole-carrier side law.
        #[expect(
            clippy::float_cmp,
            reason = "only a nomination that already rounds to a guard needs exact side classification"
        )]
        if !self
            .guards
            .iter()
            .any(|guard| point.y == guard.bounds.miny() || point.y == guard.bounds.maxy())
        {
            return Ok(point);
        }
        let mut lower: Option<f64> = None;
        let mut upper: Option<f64> = None;
        for guard in &self.guards {
            // The equation extends around the sphere; this physical guard owns
            // only its issuing window's finite longitude interval.
            let longitude = super::window_point(self.frame(), point, guard.bounds)?.x;
            if longitude < guard.bounds.minx() || longitude > guard.bounds.maxx() {
                continue;
            }
            for latitude in [guard.bounds.miny(), guard.bounds.maxy()] {
                match compare(latitude)? {
                    std::cmp::Ordering::Greater => {
                        lower = Some(lower.map_or(latitude, |old| old.max(latitude)));
                    },
                    std::cmp::Ordering::Less => {
                        upper = Some(upper.map_or(latitude, |old| old.min(latitude)));
                    },
                    std::cmp::Ordering::Equal => {},
                }
            }
        }
        if let Some(lower) = lower
            && point.y <= lower
        {
            point.y = lower.next_up();
        }
        if let Some(upper) = upper
            && point.y >= upper
        {
            point.y = upper.next_down();
        }
        if lower.is_some_and(|lower| point.y <= lower)
            || upper.is_some_and(|upper| point.y >= upper)
        {
            return Err(super::precision_error(
                "native window sides have no separated angular nomination",
            ));
        }
        Ok(point)
    }

    /// Genuine semantic Site behind a computational node, if any.
    pub(super) fn semantic_node(&self, node: u32) -> Option<u32> {
        if self.site(node).is_some() {
            return None;
        }
        self.original.semantic_node(node)
    }

    /// Semantic carrier ancestry; structural proof edges have no donor.
    pub(super) fn semantic_dart(&self, span: usize) -> Option<u32> {
        self.original.semantic_dart(self.span_at(span).atlas_dart)
    }

    fn collect_guards(&mut self) -> Result<()> {
        let frame = self.frame();
        let quarter = frame.longitude().period() * 0.25;
        self.contacts
            .sort_unstable_by_key(|item| (item.node, item.window));
        self.contacts.dedup_by(|a, b| {
            if (a.node, a.window) == (b.node, b.window) {
                b.sides |= a.sides;
                true
            } else {
                false
            }
        });
        let mut corners = Vec::new();
        for contact in &self.contacts {
            let node = contact.node;
            let bounds = self.guard_at(contact.window).bounds;
            let point = crate::crs::SourceCoordinateSheet::Geographic(frame).point_near(
                self.source_site(node)?,
                bounds.minx().midpoint(bounds.maxx()),
            )?;
            // A native corner contact belongs to both perpendicular sides.
            // Keep that joint coordinate port on each wall, rather than making
            // two partial ports and then inventing a new corner identity.
            // A pole can belong to both meridians; its current side still owns
            // that longitude spelling below.
            let point = pin_contact(point, contact.sides, bounds);
            // Joint physical side roles own corner reuse. Query-band coordinate
            // pins can name an internal meridian, and opposite physical sides
            // can have distinct literal ports of the same native source node.
            for (x_side, x) in [(1, bounds.minx()), (4, bounds.maxx())] {
                for (y_side, y) in [(2, bounds.miny()), (8, bounds.maxy())] {
                    if contact.sides & x_side != 0 && contact.sides & y_side != 0 {
                        corners.push((contact.window, GuardPort {
                            node,
                            point: Point::new_raw_xy(x, y),
                        }));
                    }
                }
            }
            for (side, ports) in Self::guard_at_mut(&mut self.guards, contact.window)
                .ports
                .iter_mut()
                .enumerate()
            {
                if contact.sides & (1 << side) != 0 {
                    let point = Point::new_raw_xy(
                        if side == 0 {
                            bounds.minx()
                        } else if side == 2 {
                            bounds.maxx()
                        } else {
                            point.x
                        },
                        if side == 1 {
                            bounds.miny()
                        } else if side == 3 {
                            bounds.maxy()
                        } else {
                            point.y
                        },
                    );
                    ports.push(GuardPort { node, point });
                }
            }
        }
        let mut missing = Vec::<Point>::new();
        let mut pending = Vec::new();
        for (window, guard) in self.guards.iter_mut().enumerate() {
            let bounds = guard.bounds;
            for (latitude, north) in [(bounds.miny(), false), (bounds.maxy(), true)] {
                // Planned coordinates condition the schedule, but are not native
                // ports until their independent host query is complete below.
                // Visiting quarter turns west-to-east leaves each final adjacent
                // longitude gap at most a quarter, including pending witnesses.
                let mut planned = Vec::new();
                for longitude in [bounds.minx(), bounds.maxx(), -quarter, 0.0, quarter] {
                    if longitude < bounds.minx()
                        || longitude > bounds.maxx()
                        || planned.contains(&longitude)
                    {
                        continue;
                    }
                    let point = Point::new_raw_xy(longitude, latitude);
                    if !same_topological_coordinate(longitude, bounds.minx())
                        && !same_topological_coordinate(longitude, bounds.maxx())
                    {
                        // Boundary contacts already subdivide this parallel.
                        // Nominal coordinates choose optional conditioning work;
                        // they never identify or merge the existing source sites.
                        let ports = guard.parallel_ports(north);
                        let coordinates = || {
                            ports
                                .iter()
                                .map(|port| port.point.x)
                                .chain(planned.iter().copied())
                        };
                        #[expect(
                            clippy::float_cmp,
                            reason = "a coordinate already scheduled at this exact longitude needs no extra conditioning port"
                        )]
                        if coordinates().any(|x| x == longitude) {
                            continue;
                        }
                        let west = coordinates()
                            .filter(|&x| x < longitude)
                            .fold(bounds.minx(), f64::max);
                        let east = coordinates()
                            .filter(|&x| x > longitude)
                            .fold(bounds.maxx(), f64::min);
                        if east - west <= quarter {
                            continue;
                        }
                    }
                    planned.push(longitude);
                    // Only exact physical aliases can share an issued corner.
                    // A rounded longitude quotient can erase a strict separation.
                    let mut corner = None;
                    for &(corner_window, port) in &corners {
                        if corner_window == window
                            && frame.same_spherical_site(port.point, point)?
                        {
                            corner = Some(port);
                            break;
                        }
                    }
                    if let Some(port) = corner {
                        guard.add_parallel_port(
                            GuardPort {
                                node: port.node,
                                point,
                            },
                            north,
                        );
                        continue;
                    }
                    let mut index = missing.len();
                    for (candidate, &previous) in missing.iter().enumerate() {
                        if frame.same_spherical_site(previous, point)? {
                            index = candidate;
                            break;
                        }
                    }
                    if index == missing.len() {
                        missing.push(point);
                    }
                    pending.push((window, index, point, north));
                }
            }
        }
        let faces = self
            .original
            .computational_face_germs(missing.iter().copied())?;
        let nodes = missing
            .into_iter()
            .zip(faces)
            .map(|(point, face)| self.push_site(point, Origin::Guard { face }))
            .collect::<Result<Vec<_>>>()?;
        for (window, index, point, north) in pending {
            #[expect(
                clippy::indexing_slicing,
                reason = "pending guards retain indices in the deduplicated missing-node proposal"
            )]
            let node = nodes[index];
            Self::guard_at_mut(&mut self.guards, window)
                .add_parallel_port(GuardPort { node, point }, north);
        }
        for guard in &mut self.guards {
            for (side, ports) in guard.ports.iter_mut().enumerate() {
                ports.sort_unstable_by(|a, b| {
                    if side & 1 == 0 {
                        a.point.y.total_cmp(&b.point.y)
                    } else {
                        a.point.x.total_cmp(&b.point.x)
                    }
                });
                ports.dedup_by(|a, b| {
                    a.node == b.node && crate::geometry::same_point(a.point, b.point)
                });
            }
        }
        Ok(())
    }

    /// Inserted node record; atlas nodes occupy the original prefix.
    #[expect(
        clippy::indexing_slicing,
        reason = "an admitted node outside the atlas prefix is issued by this drawing's site column"
    )]
    fn site(&self, node: u32) -> Option<&Site> {
        (node as usize)
            .checked_sub(self.original.computational_topology().node_count())
            .map(|index| &self.sites[index])
    }

    /// Children of the issuing atlas span, in forward computational order.
    #[expect(
        clippy::indexing_slicing,
        reason = "all computational atlas spans have one admitted subdivision range"
    )]
    fn child_range(&self, atlas_dart: u32) -> &Range<u32> {
        &self.ranges[(atlas_dart / 2) as usize]
    }

    fn departure(&self, dart: u32) -> u32 {
        let range = self.child_range(dart);
        if dart & 1 == 0 {
            range.start.wrapping_mul(2)
        } else {
            range.end.wrapping_sub(1).wrapping_mul(2) ^ 1
        }
    }

    /// Computational atlas departure behind a subdivided drawing span.
    pub(super) fn atlas_dart(&self, span: usize) -> u32 {
        self.span_at(span).atlas_dart
    }

    /// Computational proof roles, independently of semantic selection or fields.
    pub(in crate::geometry::space_conversion::regions) fn proof_roles(
        &self,
        dart: u32,
    ) -> (bool, bool) {
        self.original
            .proof_roles(self.atlas_dart((dart / 2) as usize) ^ (dart & 1))
    }

    /// Whether this native interval lies on a declared rectangle side.
    ///
    /// Coincidence is native producer data, never inferred from drawing chords.
    #[expect(
        clippy::indexing_slicing,
        reason = "the hit index was issued by this same sorted receipt column"
    )]
    pub(super) fn coincident_sides(&self, span: usize, window: usize) -> u8 {
        self.coincident_sides
            .binary_search_by_key(&(span, window), |item| (item.span, item.window))
            .map_or(0, |index| self.coincident_sides[index].sides)
    }

    /// Physical contact roles issued for this node by this window's query.
    #[expect(
        clippy::indexing_slicing,
        reason = "the hit index was issued by this same sorted receipt column"
    )]
    pub(super) fn contact_sides(&self, node: u32, window: usize) -> u8 {
        self.contacts
            .binary_search_by_key(&(node, window), |item| (item.node, item.window))
            .map_or(0, |index| self.contacts[index].sides)
    }

    /// A private cube split inside a semantic carrier, with no prescribed
    /// window contact. Its interpolated requests are usable if retained but
    /// do not make the proof split an original output record.
    pub(super) fn is_transparent_carrier_port(&self, node: u32) -> bool {
        self.site(node).is_none()
            && self.original.carrier_at_port(node).is_some()
            && self
                .contacts
                .binary_search_by_key(&node, |item| item.node)
                .is_err()
    }

    pub(super) fn closed_site_selected(&self, node: u32, spans: &[bool], points: &[bool]) -> bool {
        let atlas = self.original.computational_topology();
        #[expect(
            clippy::indexing_slicing,
            reason = "semantic span IDs use the same source selection supplied to this drawing"
        )]
        let explicit_span = |dart: u32| spans[(dart / 2) as usize];
        #[expect(
            clippy::indexing_slicing,
            reason = "semantic node IDs use the same source selection supplied to this drawing"
        )]
        let explicit_point = |node: u32| points[node as usize];
        let selected_span = |dart: u32| {
            self.original.semantic_dart(dart).is_some_and(explicit_span)
                || [dart, dart ^ 1].into_iter().any(|dart| {
                    self.original
                        .face_selected(self.original.semantic_face(atlas.left_face(dart)))
                })
        };
        match self.site(node).map(|site| &site.origin) {
            None => {
                self.semantic_node(node).is_some_and(explicit_point)
                    || atlas.incident_darts(node).any(selected_span)
            },
            Some(Origin::Span { previous, .. }) => {
                selected_span(self.span_at(*previous as usize).atlas_dart)
            },
            Some(Origin::Guard { face }) => self
                .original
                .face_selected(self.original.semantic_face(*face)),
        }
    }
}

impl RegionSource for WindowDrawing {
    fn draw_source_windows<Account: super::super::RegionAccounts>(
        self: Arc<Self>,
        windows: &[Bounds],
        axes: CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
        precision: &super::super::ConversionPrecision,
        budget: &mut Account,
    ) -> Result<Option<super::super::source_view::SourceRestrictionDrawing>> {
        super::SphericalWindowSource::build(
            Arc::clone(&self.original),
            windows,
            axes,
            context,
            precision,
            budget,
        )
        .map(super::super::source_view::SourceRestrictionDrawing::Spherical)
        .map(Some)
    }

    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(self.scoped_cells(None))
    }
    fn native_circle_inputs(
        &self,
        span: usize,
        circle: &super::super::source_view::SourceCircle,
    ) -> Result<bool> {
        let Some(semantic) = self.semantic_dart(span) else {
            return Ok(false);
        };
        if !self
            .original
            .native_circle_inputs((semantic / 2) as usize, circle)?
        {
            return Ok(false);
        }
        for item in self.span_coincidences(span) {
            let bounds = self.guard_at(item.window).bounds;
            for side in 0..4 {
                if item.sides & (1 << side) == 0 {
                    continue;
                }
                // The actual sampler overwrites coincident coordinates. A
                // clamp on the varying axis cannot retain this nonconstant circle.
                if side & 1 == circle.axis() {
                    return Ok(false);
                }
                let supplied = match side {
                    0 => bounds.minx(),
                    1 => bounds.miny(),
                    2 => bounds.maxx(),
                    3 => bounds.maxy(),
                    _ => unreachable!("four prescribed rectangle sides"),
                };
                if !circle.matches_constant(supplied) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        mut visit: Visitor,
    ) -> Result<super::super::source_location::OriginalSampleProjection> {
        if let Some(semantic) = self.semantic_node(node) {
            return self.original.visit_node_native_parameters(semantic, visit);
        }
        match self.site(node).map(|site| &site.origin) {
            None if self.original.carrier_at_port(node).is_some() => {
                // This rational-only visitor cannot identify an algebraic port.
                // Exact interval consumers must borrow the settled station.
                return Ok(super::super::source_location::OriginalSampleProjection::Unresolved);
            },
            None | Some(Origin::Guard { .. }) => {},
            Some(Origin::Span { previous, .. }) => {
                if let Some(native) = &self.span_at(*previous as usize).native {
                    let [_, last] = native.spherical_stations(&self.original);
                    let candidate = native.directed()[1];
                    if !self.original.station_against(&last, candidate)?.is_eq() {
                        return Ok(
                            super::super::source_location::OriginalSampleProjection::Unresolved,
                        );
                    }
                    visit(native.span(), candidate.clone())?;
                }
            },
        }
        Ok(super::super::source_location::OriginalSampleProjection::Complete)
    }
    fn visit_spherical_node_stations<Visitor: FnMut(SphericalCarrierStation) -> Result<()>>(
        &self,
        node: u32,
        original: &RetainedSphericalSource,
        mut visit: Visitor,
    ) -> Result<super::super::source_location::OriginalSampleProjection> {
        debug_assert!(std::ptr::eq(self.original.as_ref(), original));
        if let Some(semantic) = self.semantic_node(node) {
            return original.visit_spherical_node_stations(semantic, original, visit);
        }
        match self.site(node).map(|site| &site.origin) {
            None => {
                if let Some(station) = original.carrier_station_at_port(node) {
                    visit(station)?;
                }
            },
            Some(Origin::Span { previous, .. }) => {
                if let Some(native) = &self.span_at(*previous as usize).native {
                    let [_, last] = native.spherical_stations(original);
                    visit(last)?;
                }
            },
            Some(Origin::Guard { .. }) => {},
        }
        Ok(super::super::source_location::OriginalSampleProjection::Complete)
    }
    fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
        self.original.original_native_rays(span)
    }
    fn visit_original_native_intervals<
        Visitor: FnMut(super::super::source_view::OriginalNativeInterval) -> Result<()>,
    >(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<super::super::source_location::OriginalSampleProjection> {
        let span = self.span_for_dart(dart);
        if let Some(interval) = &span.native {
            visit(if dart & 1 == 0 {
                interval.clone()
            } else {
                interval.clone().reverse()
            })?;
        }
        Ok(super::super::source_location::OriginalSampleProjection::Complete)
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        Some(self.original.semantic_face(face))
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        match self.site(node).map(|site| &site.origin) {
            None => {
                if let Some(node) = self.original.semantic_node(node) {
                    self.original.visit_node_original_carriers(node, visit)
                } else if let Some(span) = self.original.carrier_at_port(node) {
                    self.original
                        .visit_original_carriers(forward_dart(span), visit)
                } else {
                    Ok(())
                }
            },
            Some(Origin::Span { previous, .. }) => {
                self.visit_original_carriers(forward_dart(*previous as usize), visit)
            },
            Some(Origin::Guard { .. }) => Ok(()),
        }
    }

    fn original_geometry(
        &self,
        address: &super::super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.original.original_geometry(address)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        visit: Visitor,
    ) -> Result<()> {
        if let Some(semantic) = self.semantic_dart((dart / 2) as usize) {
            self.original.visit_original_carriers(semantic, visit)?;
        }
        Ok(())
    }

    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        Ok(self.scoped_cells(Some(OriginalScope::Feature(row))))
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(
            self.original.conversion_polygon_support().faces().project(
                (0..self.face_count())
                    .map(|face| Some(self.original.semantic_face(face as u32)))
                    .collect::<Vec<_>>(),
            ),
        )
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        Ok(self.scoped_cells(Some(OriginalScope::Polygon(polygon))))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.original.sources()
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        self.site(node).map_or_else(
            || {
                let mut point = chart_point(self.frame(), self.original.computational_site(node)?)?;
                let half = self.frame().longitude().half_period();
                if same_topological_coordinate(point.x.abs(), half)
                    && self
                        .guards
                        .iter()
                        .any(|guard| self.original.is_chart_window(guard.bounds))
                    && !self
                        .node_contacts(node)
                        .any(|contact| contact.sides & 0b0101 != 0)
                {
                    // A stored binary64 π can round onto the chart cut from
                    // either side. Only exact incidence owns a bank port. Keep
                    // the original record clock and direct the chart nomination
                    // into the strict hemisphere of the actual atlas direction.
                    point.x = match self.original.chart_port_side(node)? {
                        std::cmp::Ordering::Less => -half.next_down(),
                        std::cmp::Ordering::Greater => half.next_down(),
                        std::cmp::Ordering::Equal => point.x,
                    };
                }
                if self.original.semantic_node(node).is_some() {
                    // Genuine records retain their original latitude.
                    Ok(point)
                } else {
                    self.nominate_latitude(point, |latitude| {
                        self.original.compare_port_latitude(node, latitude)
                    })
                }
            },
            |site| {
                let Origin::Span { root, .. } = &site.origin else {
                    return Ok(site.point);
                };
                if self
                    .node_contacts(node)
                    .any(|contact| contact.sides & (2 | 8) != 0)
                {
                    // Actual parallel roots keep the producer's pinned port.
                    // A conditioning meridian or seam is not such a root.
                    return Ok(site.point);
                }
                self.nominate_latitude(site.point, |latitude| {
                    self.original.compare_contact_latitude(root, latitude)
                })
            },
        )
    }
    fn source_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: super::super::SpanSampling,
        limits: [&super::super::source_location::SourceSampleParameter; 2],
    ) -> Result<Option<Bounds>> {
        if !matches!(sampling, super::super::SpanSampling::Native) {
            return super::super::source_placement::coordinate_cover(self, dart, sampling, limits);
        }
        // Native subdivision retains either a semantic carrier or a structural
        // cube arc. Cover its entire actual clock, including rounded parameters,
        // then the endpoint recipes and their independent positioning bounds.
        let Some(covers) = self.native_interval_cover(
            (dart / 2) as usize,
            [&ExactRational::zero(), &ExactRational::one()],
            [0.0, 1.0],
        )?
        else {
            return Ok(None);
        };
        let Some(cover) = covers.into_iter().reduce(|mut hull, next| {
            hull.include_bounds(next);
            hull
        }) else {
            return Ok(None);
        };
        super::super::source_placement::endpoint_cover(self, dart, sampling, limits, Some(cover))
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let span = self.span_for_dart(dart);
        let parameter = if dart & 1 == 0 {
            parameter
        } else {
            1.0 - parameter
        };
        if parameter == 0.0 {
            return self.source_site(span.nodes[0]);
        }
        #[expect(
            clippy::float_cmp,
            reason = "only the exact end of the sampler clock owns the endpoint"
        )]
        if parameter == 1.0 {
            return self.source_site(span.nodes[1]);
        }
        self.sample_native_interval(
            (dart / 2) as usize,
            [&ExactRational::zero(), &ExactRational::one()],
            parameter,
        )
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let project_clock = |position: f64, [from, to]: [f64; 2]| {
            #[expect(
                clippy::float_cmp,
                reason = "rounded clock endpoints can coincide, leaving no interval to divide by"
            )]
            if from == to {
                0.5
            } else {
                ((position - from) / (to - from)).clamp(0.0, 1.0)
            }
        };
        let span = self.span_for_dart(dart);
        let Some(native_interval) = &span.native else {
            // Structural arcs have no original-native inverse. Coordinate
            // projection is only a sampler nomination on this current edge.
            let parameter = self
                .original
                .project_carrier(true, span.atlas_dart, point)?;
            let [from, to] = span.interval.each_ref().map(ExactRational::round);
            let clocks = [from?, to?];
            let local = project_clock(parameter, clocks);
            return Ok(if dart & 1 == 0 { local } else { 1.0 - local });
        };
        let [from, to] = native_interval.directed().map(ExactRational::round);
        let clocks = [from?, to?];
        let native = self
            .original
            .project_native(forward_dart(native_interval.span()), point)?;
        let parameter = project_clock(native, clocks);
        Ok(if dart & 1 == 0 {
            parameter
        } else {
            1.0 - parameter
        })
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        self.semantic_dart((dart / 2) as usize).map_or_else(
            || Ok(Vec::new()),
            |semantic| self.original.source_intervals(semantic ^ (dart & 1)),
        )
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        nodes
            .iter()
            .map(|&node| match self.site(node).map(|site| &site.origin) {
                None => self.original.computational_field_requests(node, axes),
                Some(Origin::Span { previous, root }) => self.original.window_field_requests(
                    root,
                    &self.span_at(*previous as usize).interval[1],
                    axes,
                ),
                Some(Origin::Guard { .. }) => Ok(RequestRowInput {
                    axes,
                    requests: Vec::new(),
                }),
            })
            .collect()
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        self.semantic_node(node).map_or(Ok([false; 2]), |semantic| {
            self.original.original_endpoints(semantic, root)
        })
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        let Some(site) = self.site(node) else {
            return self.semantic_node(node).map_or_else(
                || Ok(Vec::new()),
                |semantic| self.original.native_publication_causes(semantic, roots),
            );
        };
        let sides = self
            .node_contacts(node)
            .fold(0_u8, |sides, item| sides | item.sides);
        let mut causes = Vec::new();
        // Bounded cut provenance belongs to the geometry inputs even when no
        // optional field requests were made for this site.
        let cut_roots = match &site.origin {
            Origin::Span { previous, .. } => self
                .source_intervals(forward_dart(*previous as usize))?
                .into_iter()
                .map(|(root, _)| root)
                .collect::<std::collections::BTreeSet<_>>(),
            Origin::Guard { .. } => std::collections::BTreeSet::new(),
        };
        for root in cut_roots {
            for side in 0..4_u8 {
                if sides & (1 << side) != 0 {
                    for slot in 0..if side & 1 == 0 { 1 } else { 2 } {
                        causes.push(PublicationCause::WindowCut { root, side, slot });
                    }
                }
            }
            let half = self.frame().longitude().half_period();
            if same_topological_coordinate(site.point.x.abs(), half) {
                causes.push(PublicationCause::MeridianCut(root));
            }
        }
        Ok(causes)
    }
}

impl WindowDrawing {
    /// Sample a retained subinterval before narrowing its global native fraction.
    ///
    /// A local station near a short interval's end cannot become the base span's
    /// literal endpoint merely because its composed global fraction rounds there.
    pub(super) fn sample_native_interval(
        &self,
        span: usize,
        parameters: [&ExactRational; 2],
        fraction: f64,
    ) -> Result<Point> {
        let span_index = span;
        let span = self.span_at(span);
        let base = span.sampler_limits();
        let composed;
        let limits = if parameters[0].is_zero() && parameters[1].is_one() {
            base
        } else {
            let width = base[1].try_subtract(base[0])?;
            let [first, last] =
                parameters.map(|parameter| base[0].try_add(&width.try_product(parameter)?));
            composed = [first?, last?];
            composed.each_ref()
        };
        let parameter = || {
            limits[0].try_add(
                &limits[1]
                    .try_subtract(limits[0])?
                    .try_product(&ExactRational::from_f64(fraction))?,
            )
        };
        let station = parameter()?;
        let mut point = if let Some(native) = &span.native {
            self.original.sample_even(native.span(), &station)?
        } else {
            self.original
                .sample_computational(span.atlas_dart, &station)?
        };
        let [x, y] = self.pinned_axes(span_index);
        point.x = x.unwrap_or(point.x);
        point.y = y.unwrap_or(point.y);
        self.nominate_latitude(point, |latitude| {
            let dart = span
                .native
                .as_ref()
                .map_or(span.atlas_dart, |native| forward_dart(native.span()));
            self.original
                .compare_sample_latitude(span.native.is_none(), dart, &station, latitude)
        })
    }

    /// Preserve original membership through native span subdivisions and guards.
    fn scoped_cells(&self, scope: Option<OriginalScope>) -> CellSelection {
        let original = self.original.conversion_scope_support(scope);
        let faces = (0..self.face_count())
            .map(|face| {
                original.face(
                    self.original
                        .semantic_face(u32::try_from(face).expect("admitted atlas face")),
                )
            })
            .collect();
        let spans = self
            .spans
            .iter()
            .map(|span| {
                self.original
                    .semantic_dart(span.atlas_dart)
                    .is_some_and(|semantic| original.span((semantic / 2) as usize))
            })
            .collect();
        let nodes = (0..self.node_count())
            .map(
                |node| match self.site(node as u32).map(|site| &site.origin) {
                    None => self.original.semantic_node(node as u32).map_or_else(
                        || {
                            self.original
                                .carrier_at_port(node as u32)
                                .is_some_and(|span| original.span(span))
                        },
                        |node| original.node(node as usize),
                    ),
                    Some(Origin::Span { previous, .. }) => self
                        .semantic_dart(*previous as usize)
                        .is_some_and(|semantic| original.span((semantic / 2) as usize)),
                    Some(Origin::Guard { face }) => {
                        original.face(self.original.semantic_face(*face))
                    },
                },
            )
            .collect();
        CellSelection {
            faces,
            spans,
            nodes,
        }
    }
}

impl CellTopology for WindowDrawing {
    fn node_count(&self) -> usize {
        self.original
            .computational_topology()
            .node_count()
            .wrapping_add(self.sites.len())
    }
    fn span_count(&self) -> usize {
        self.spans.len()
    }
    fn face_count(&self) -> usize {
        self.original.computational_topology().face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.span_at(span).nodes
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.original
            .computational_topology()
            .left_face(self.span_for_dart(dart).atlas_dart ^ (dart & 1))
    }
    fn successor(&self, dart: u32) -> u32 {
        let span = dart / 2;
        let original = self.span_at(span as usize).atlas_dart;
        let range = self.child_range(original);
        if dart & 1 == 0 && span.wrapping_add(1) < range.end {
            dart.wrapping_add(2)
        } else if dart & 1 != 0 && span > range.start {
            dart.wrapping_sub(2)
        } else {
            self.departure(
                self.original
                    .computational_topology()
                    .successor(original ^ (dart & 1)),
            )
        }
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        let atlas = self.original.computational_topology();
        let first = ((node as usize) < atlas.node_count())
            .then(|| atlas.incident_darts(node).next())
            .flatten();
        // The atlas is a spherical cellular embedding. Following the twin's
        // face successor rotates the existing fan without owning another CSR.
        let native = std::iter::successors(first, move |&dart| {
            let next = atlas.successor(dart ^ 1);
            (Some(next) != first).then_some(next)
        })
        .map(|dart| self.departure(dart));
        let inserted = self
            .site(node)
            .into_iter()
            .filter_map(|site| match &site.origin {
                Origin::Span { previous, .. } => Some([
                    previous.wrapping_mul(2) ^ 1,
                    previous.wrapping_add(1).wrapping_mul(2),
                ]),
                Origin::Guard { .. } => None,
            })
            .flatten();
        native.chain(inserted)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.original
            .computational_topology()
            .isolated_hosts()
            .collect::<Vec<_>>()
            .into_iter()
            .chain(self.sites.iter().enumerate().filter_map(|(index, site)| {
                if let Origin::Guard { face } = &site.origin {
                    Some((
                        u32::try_from(
                            self.original
                                .computational_topology()
                                .node_count()
                                .wrapping_add(index),
                        )
                        .expect("admitted window node width"),
                        *face,
                    ))
                } else {
                    None
                }
            }))
    }
}

/// Nominate actual window sides independently of internal query-band meridians.
///
/// Distinct opposite sides keep their working nomination here; each guard port
/// separately owns its literal side spelling. Coincident literal sides have one
/// nomination. Neither nomination grants identity.
pub(super) fn pin_contact(point: Point, sides: u8, bounds: Bounds) -> Point {
    let [x, y] = contact_coordinates(sides, bounds);
    Point::new_raw_xy(x.unwrap_or(point.x), y.unwrap_or(point.y))
}

/// One unambiguous literal per axis, in west/south/east/north receipt order.
const fn contact_coordinates(sides: u8, bounds: Bounds) -> [Option<f64>; 2] {
    const fn axis(min: bool, max: bool, lower: f64, upper: f64) -> Option<f64> {
        match (min, max) {
            (true, false) => Some(lower),
            (false, true) => Some(upper),
            (true, true) if same_topological_coordinate(lower, upper) => Some(lower),
            (false, false) | (true, true) => None,
        }
    }
    [
        axis(
            sides & 0b0001 != 0,
            sides & 0b0100 != 0,
            bounds.minx(),
            bounds.maxx(),
        ),
        axis(
            sides & 0b0010 != 0,
            sides & 0b1000 != 0,
            bounds.miny(),
            bounds.maxy(),
        ),
    ]
}

fn chart_point(frame: crate::geographic::GeographicFrame, point: Point) -> Result<Point> {
    crate::crs::SourceCoordinateSheet::Geographic(frame).point(point)
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use super::*;
    use crate::geometry::graph::ArealLayout;
    use crate::geometry::types::SurfaceSide;

    #[test]
    fn window_side_pin_keeps_distinct_seam_banks_and_lower_zero_spelling() {
        let point = Point::new_raw_xy(12.0, 4.0);
        let bounds = Bounds::new_raw(-180.0, -0.0, 180.0, 0.0);
        let pinned = pin_contact(point, 0b1111, bounds);
        assert_eq!(pinned.x.to_bits(), point.x.to_bits());
        assert_eq!(pinned.y.to_bits(), (-0.0_f64).to_bits());
    }

    #[test]
    fn original_window_subdivision_shares_contacts_and_limits_coincident_children() -> Result<()> {
        let frame = crate::geographic::GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("LINESTRING (5 0, 35 0)")?;
        let source = Arc::new(RetainedSphericalSource::build(&[shape], frame, None)?);
        let windows = [
            Bounds::new_raw(10.0, 0.0, 20.0, 5.0),
            Bounds::new_raw(20.0, -5.0, 30.0, 0.0),
        ];
        let drawing = OriginalWindowSubdivision::build(&source, &windows)?;
        let children = drawing
            .spans
            .iter()
            .enumerate()
            .filter(|(_, span)| span.native.is_some())
            .collect::<Vec<_>>();
        assert_eq!(children.len(), 4);
        let x = |node: u32| -> Result<f64> {
            if let Some(index) =
                (node as usize).checked_sub(source.computational_topology().node_count())
            {
                Ok(drawing.cuts[index].0.x)
            } else {
                Ok(source.computational_site(node)?.x)
            }
        };
        for &(index, span) in &children {
            let [a, b] = [x(span.nodes[0])?, x(span.nodes[1])?];
            let ends = [a.min(b), a.max(b)];
            let sides = drawing
                .coincident_sides
                .iter()
                .filter_map(|side| (side.span == index).then_some((side.window, side.sides)))
                .collect::<Vec<_>>();
            match ends {
                [10.0, 20.0] => assert_eq!(sides, [(0, 2)]),
                [20.0, 30.0] => assert_eq!(sides, [(1, 8)]),
                _ => assert!(sides.is_empty()),
            }
        }
        let (_, before) = children[1];
        let (_, after) = children[2];
        assert_eq!(before.nodes[1], after.nodes[0]);
        assert_eq!(x(before.nodes[1])?, 20.0);
        let mut roles = drawing
            .contacts
            .iter()
            .filter_map(|contact| {
                (contact.node == before.nodes[1]).then_some((contact.window, contact.sides))
            })
            .collect::<Vec<_>>();
        roles.sort_unstable();
        assert_eq!(roles, [(0, 6), (1, 9)]);
        assert_eq!(
            before.native.as_ref().unwrap().directed()[1],
            after.native.as_ref().unwrap().directed()[0],
        );
        Ok(())
    }

    #[rstest::rstest]
    #[case::north_lower(vec![Bounds::new_raw(-70.0, 44.5, 70.0, 60.0)], 44.5)]
    #[case::north_upper(vec![Bounds::new_raw(-70.0, 30.0, 70.0, 44.5)], 44.5)]
    #[case::north_degenerate(vec![Bounds::new_raw(-70.0, 44.5, 70.0, 44.5)], 44.5)]
    #[case::south_upper(vec![Bounds::new_raw(-70.0, -60.0, 70.0, -44.5)], -44.5)]
    #[case::unrelated_adjacent_parallel(
        vec![
            Bounds::new_raw(-70.0, 44.5, 70.0, 60.0),
            Bounds::new_raw(80.0, 44.5_f64.next_up(), 100.0, 60.0),
        ],
        44.5,
    )]
    #[case::opposite_seam_banks(
        vec![
            Bounds::new_raw(-180.0, 44.5, -110.0, 60.0),
            Bounds::new_raw(110.0, 44.5, 180.0, 60.0),
        ],
        44.5,
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn structural_parallel_fragments_keep_their_open_native_side(
        #[case] windows: Vec<Bounds>,
        #[case] latitude: f64,
    ) {
        let original = Arc::new(
            RetainedSphericalSource::build(
                &[crate::geometry::Shape::Polygon(
                    crate::geometry::Polygon::full(),
                )],
                crate::geographic::GeographicFrame::crs84(),
                None,
            )
            .unwrap(),
        );
        let drawing = WindowDrawing::build_windows(original, &windows).unwrap();
        // The horizontal/vertical cube wall has its latitude extremum at
        // 45°. A strict sub-45° cut creates a finite open cap on this wall.
        let poleward = if latitude > 0.0 {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Less
        };
        let is_contact = |node| {
            drawing.contacts.iter().any(|contact| {
                contact.node == node
                    && contact.sides & (2 | 8) != 0
                    && drawing
                        .source_site(node)
                        .is_ok_and(|point| same_topological_coordinate(point.y, latitude))
            })
        };
        let mut fragments = 0_usize;
        let mut neighbours = 0_usize;
        for (index, span) in drawing.spans.iter().enumerate() {
            if span.native.is_some() || !span.nodes.into_iter().any(is_contact) {
                continue;
            }
            let midpoint = span.interval[0].try_midpoint(&span.interval[1]).unwrap();
            if drawing
                .original
                .compare_sample_latitude(true, span.atlas_dart, &midpoint, latitude)
                .unwrap()
                != poleward
            {
                continue;
            }
            fragments = fragments.wrapping_add(1);
            for window in 0..windows.len() {
                assert_eq!(
                    drawing.coincident_sides(index, window) & (2 | 8),
                    0,
                    "equal written endpoint latitudes cannot certify a parallel",
                );
            }
            for fraction in [0.25, 0.5, 0.75] {
                let point = drawing
                    .sample_native(forward_dart(index), fraction)
                    .unwrap();
                assert!(
                    if latitude > 0.0 {
                        point.y > latitude
                    } else {
                        point.y < latitude
                    },
                    "the native cube arc bows poleward, separately from its fixed parallel guard",
                );
            }
            for node in span.nodes {
                if is_contact(node) {
                    assert_eq!(
                        drawing.source_site(node).unwrap().y,
                        latitude,
                        "the actual parallel root retains its pinned coordinate",
                    );
                } else {
                    let point = drawing.source_site(node).unwrap();
                    assert!(
                        if latitude > 0.0 {
                            point.y > latitude
                        } else {
                            point.y < latitude
                        },
                        "a structural or seam port cannot acquire parallel-root coordinates",
                    );
                }
            }
            for neighbour in index
                .checked_sub(1)
                .into_iter()
                .chain([index.wrapping_add(1)])
            {
                let Some(adjacent) = drawing.spans.get(neighbour) else {
                    continue;
                };
                if adjacent.atlas_dart != span.atlas_dart {
                    continue;
                }
                let midpoint = adjacent.interval[0]
                    .try_midpoint(&adjacent.interval[1])
                    .unwrap();
                if drawing
                    .original
                    .compare_sample_latitude(true, span.atlas_dart, &midpoint, latitude)
                    .unwrap()
                    != poleward.reverse()
                {
                    continue;
                }
                neighbours = neighbours.wrapping_add(1);
                let point = drawing.sample_native(forward_dart(neighbour), 0.5).unwrap();
                assert!(
                    if latitude > 0.0 {
                        point.y < latitude
                    } else {
                        point.y > latitude
                    },
                    "the neighbouring interval outside the cap keeps the opposite side",
                );
            }
        }
        assert!(
            fragments > 0,
            "the exact cube wall supplies an open cap fragment"
        );
        assert!(
            neighbours > 0,
            "the same carriers retain intervals outside that cap"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn semantic_samples_do_not_round_onto_the_nearby_upper_guard() {
        use crate::geometry::space::DirectedRegionAdmission;

        let shape = crate::io::parse_wkt(
            "POLYGON ZM((0 0 11 101,1 0 13 103,1 15 17 107,0 15 19 109,0 0 11 101))",
        )
        .unwrap();
        let shape = DirectedRegionAdmission::default().admit(&shape).unwrap();
        let original = Arc::new(
            RetainedSphericalSource::build(
                std::slice::from_ref(&shape),
                crate::geographic::GeographicFrame::crs84(),
                None,
            )
            .unwrap(),
        );
        let bounds = Bounds::new_raw(
            0.0_f64.next_down(),
            0.0_f64.next_down(),
            2.0_f64.next_up(),
            15.0_f64.next_up(),
        );
        let drawing = WindowDrawing::build_windows(original, &[bounds]).unwrap();
        let (index, span) = drawing
            .spans
            .iter()
            .enumerate()
            .find(|(_, span)| {
                span.native.is_some()
                    && span.nodes.iter().any(|&node| {
                        drawing.semantic_node(node).is_some_and(|semantic| {
                            let point = drawing.original.source_site(semantic).unwrap();
                            crate::geometry::same_point(point, Point::new_raw_xy(0.0, 15.0))
                        })
                    })
                    && span.nodes.iter().any(|&node| {
                        drawing
                            .contacts
                            .iter()
                            .any(|contact| contact.node == node && contact.sides & 8 != 0)
                    })
            })
            .expect(
                "the genuine upper endpoint has a short fragment before its first parallel cut",
            );
        assert_eq!(drawing.coincident_sides(index, 0) & 8, 0);
        let native = span.native.as_ref().unwrap();
        let mut ambiguous = false;
        for fraction in [0.25, 0.5, 0.75] {
            #[expect(
                clippy::float_cmp,
                reason = "this control witnesses a sample that rounds exactly to the upper guard"
            )]
            let rounds_to_guard = drawing
                .original
                .sample_even(
                    native.span(),
                    &native.at(&ExactRational::from_f64(fraction)).unwrap(),
                )
                .unwrap()
                .y
                == bounds.maxy();
            ambiguous |= rounds_to_guard;
            let point = drawing
                .sample_native(forward_dart(index), fraction)
                .unwrap();
            assert!(point.y < bounds.maxy());
            assert!(point.x > 0.0);
        }
        assert!(
            ambiguous,
            "ordinary decoding must exercise the lost strict side"
        );
        let endpoint = span
            .nodes
            .into_iter()
            .find(|&node| {
                drawing.semantic_node(node).is_some_and(|semantic| {
                    let point = drawing.original.source_site(semantic).unwrap();
                    crate::geometry::same_point(point, Point::new_raw_xy(0.0, 15.0))
                })
            })
            .unwrap();
        let point = drawing.source_site(endpoint).unwrap();
        assert_eq!([point.x, point.y], [0.0, 15.0]);
        assert!(
            drawing.request_nodes(&[endpoint], shape.axes()).unwrap()[0]
                .requests
                .iter()
                .any(|request| request.parameter().is_zero() || request.parameter().is_one()),
            "the original endpoint retains its actual field clock",
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn colliding_execution_stations_keep_a_nonzero_semantic_sampler_interval() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let original = Arc::new(
            RetainedSphericalSource::build(
                &[crate::io::parse_wkt("LINESTRING(0 0,0 30)").unwrap()],
                frame,
                None,
            )
            .unwrap(),
        );
        let drawing =
            WindowDrawing::build_windows(original, &[Bounds::new_raw(-1.0, 10.0, 1.0, 11.0)])
                .unwrap();
        let cuts = drawing
            .sites
            .iter()
            .filter_map(|site| match &site.origin {
                Origin::Span { previous, root }
                    if drawing.semantic_dart(*previous as usize).is_some() =>
                {
                    Some((drawing.atlas_dart(*previous as usize), root))
                },
                Origin::Span { .. } | Origin::Guard { .. } => None,
            })
            .collect::<Vec<_>>();
        let [first, last] = cuts
            .array_windows::<2>()
            .find(|[first, last]| first.0 == last.0)
            .expect("two prescribed parallel contacts share an actual source carrier");
        assert!(
            drawing
                .original
                .compare_window_contacts(first.1, last.1)
                .unwrap()
                .is_lt()
        );
        // Coordinate nominations may coincide without changing either receipt.
        // Exercise that losing input at the production nomination boundary.
        let common = drawing.original.nominate_window_contact(first.1).unwrap();
        let mut nominations = [
            StationNomination {
                root: first.1,
                station: common.clone(),
            },
            StationNomination {
                root: last.1,
                station: common,
            },
        ];
        assert!(
            separate_nominations(&mut nominations, |root, probe| {
                drawing.original.window_contact_against(root, probe)
            })
            .unwrap()
        );
        let [earlier, later] = &nominations;
        assert!(earlier.station.try_cmp(&later.station).unwrap().is_lt());
        let [a, b] = nominations.each_ref().map(|nomination| {
            drawing
                .original
                .sample_computational(first.0, &nomination.station)
                .unwrap()
        });
        assert_ne!(a.y, b.y);
        let [first_height, last_height] = [first.1, last.1].map(|root| {
            drawing
                .original
                .compare_contact_latitude(root, 10.5)
                .unwrap()
        });
        assert_eq!(a.y.total_cmp(&b.y), first_height.cmp(&last_height));
    }

    #[rstest::rstest]
    #[case::zero_meridian(
        "GEOMETRYCOLLECTION(LINESTRING(-45 0,0 10),LINESTRING(0 10,45 0))",
        0.0,
        0.0,
        true
    )]
    #[case::exact_cube_meridian(
        "GEOMETRYCOLLECTION(LINESTRING(0 0,45 10),LINESTRING(45 10,90 0))",
        45.0,
        45.0,
        true
    )]
    #[case::adjacent_meridian(
        "GEOMETRYCOLLECTION(LINESTRING(0 0,45 10),LINESTRING(45 10,90 0))",
        45.0, 45.0_f64.next_up(), false
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn prescribed_contacts_do_not_acquire_literal_semantic_endpoint_identity(
        #[case] wkt: &str,
        #[case] longitude: f64,
        #[case] boundary: f64,
        #[case] owns_endpoint: bool,
    ) {
        let frame = crate::geographic::GeographicFrame::crs84();
        let shape = crate::io::parse_wkt(wkt).unwrap();
        let original = Arc::new(
            RetainedSphericalSource::build(std::slice::from_ref(&shape), frame, None).unwrap(),
        );
        let endpoint = (0..original.node_count())
            .find(|&node| {
                let point = original.source_site(node as u32).unwrap();
                crate::geometry::same_point(point, Point::new_raw_xy(longitude, 10.0))
            })
            .unwrap() as u32;
        let bounds = Bounds::new_raw(boundary, 9.0, boundary + 1.0, 11.0);
        let drawing = WindowDrawing::build_windows(original, &[bounds]).unwrap();
        let contacts = drawing
            .contacts
            .iter()
            .filter(|contact| {
                contact.sides & 1 != 0
                    && drawing.incident_darts(contact.node).any(|dart| {
                        drawing
                            .semantic_dart((dart / 2) as usize)
                            .is_some_and(|semantic| {
                                drawing
                                    .original
                                    .span_nodes((semantic / 2) as usize)
                                    .contains(&endpoint)
                            })
                    })
            })
            .collect::<Vec<_>>();
        assert!(
            !contacts.is_empty(),
            "{wkt}: source contacts must be observed"
        );
        for contact in contacts {
            if owns_endpoint {
                assert_eq!(drawing.semantic_node(contact.node), Some(endpoint));
            } else {
                assert_eq!(drawing.semantic_node(contact.node), None);
                assert!(matches!(
                    drawing.site(contact.node).map(|site| &site.origin),
                    Some(Origin::Span { .. }),
                ));
                assert_eq!(
                    drawing
                        .original_endpoints(contact.node, RootId::from_index(0))
                        .unwrap(),
                    [false; 2]
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::exact_corner(0.0, 2.0)]
    #[case::exact_degenerate_meridian(0.0, 0.0)]
    #[case::outward_corner(0.0_f64.next_down(), 2.0)]
    #[case::distinct_opposite_meridians(0.0_f64.next_down(), 0.0)]
    #[case::excluded_degenerate_meridian(0.0_f64.next_down(), 0.0_f64.next_down())]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_corner_roles_reuse_each_literal_guard_port(#[case] lower: f64, #[case] east: f64) {
        let crate::geometry::Shape::Polygon(polygon) =
            crate::io::parse_wkt("POLYGON((0 0,1 0,1 15,0 15,0 0))").unwrap()
        else {
            unreachable!("the corner fixture is a polygon");
        };
        let shape = crate::geometry::Shape::Polygon(
            polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap(),
        );
        let original = Arc::new(
            RetainedSphericalSource::build(
                std::slice::from_ref(&shape),
                crate::geographic::GeographicFrame::crs84(),
                None,
            )
            .unwrap(),
        );
        let endpoint = (0..original.node_count())
            .find(|&node| {
                let point = original.source_site(node as u32).unwrap();
                crate::geometry::same_point(point, Point::new_raw_xy(0.0, 0.0))
            })
            .expect("the literal original corner") as u32;
        let drawing = WindowDrawing::build_windows(original, &[Bounds::new_raw(
            lower,
            lower,
            east,
            15.0_f64.next_up(),
        )])
        .unwrap();
        let corner_nodes = [0, 1].map(|side| {
            let mut ports = drawing.guard_sides(0)[side].iter().filter(|port| {
                crate::geometry::same_point(port.point, Point::new_raw_xy(lower, lower))
            });
            let node = ports
                .next()
                .expect("both sides retain the literal corner")
                .node;
            assert!(ports.next().is_none(), "one corner occurrence on each side");
            node
        });
        assert_eq!(corner_nodes[0], corner_nodes[1]);
        assert_eq!(
            drawing.semantic_node(corner_nodes[0]),
            (lower == 0.0).then_some(endpoint)
        );
        if east == 0.0 {
            let opposite = drawing.guard_sides(0)[2]
                .iter()
                .find(|port| port.point.y == 0.0)
                .expect("the east wall contains the authored endpoint");
            assert_eq!(opposite.point.x, 0.0);
            assert_eq!(drawing.semantic_node(opposite.node), Some(endpoint));
        }
        let sides = drawing
            .contacts
            .iter()
            .find(|contact| {
                contact.window == 0 && drawing.semantic_node(contact.node) == Some(endpoint)
            })
            .map_or(0, |contact| contact.sides);
        let expected = if lower == 0.0 { 0b0011 } else { 0 } | (u8::from(east == 0.0) << 2);
        assert_eq!(
            sides, expected,
            "only incident physical walls own a side role"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn full_atlas_proofs_keep_computational_faces_without_original_records() {
        use crate::geometry::graph::selected_layout;

        let original = Arc::new(
            RetainedSphericalSource::build(
                &[crate::geometry::Shape::Polygon(
                    crate::geometry::Polygon::full(),
                )],
                crate::geographic::GeographicFrame::crs84(),
                None,
            )
            .unwrap(),
        );
        let semantic_faces = original.face_count();
        let drawing = WindowDrawing::build_windows(original, &[]).unwrap();
        assert!(drawing.face_count() > semantic_faces);
        assert!(drawing.span_count() > 0);
        let selected = drawing.geometry_selection().unwrap();
        assert!(selected.faces.iter().all(|&selected| selected));
        assert!(!selected.spans.iter().any(|&selected| selected));
        assert!(!selected.nodes.iter().any(|&selected| selected));
        let layout = selected_layout(&drawing, &selected);
        assert!(matches!(layout.areal, ArealLayout::Full));
        let reference = super::super::super::RegionReference::spherical(&drawing, &layout).unwrap();
        assert!(reference.anchor_wall().is_some());
        assert_eq!(
            reference.cells().native_face_ranks().len(),
            drawing.face_count()
        );
        let nodes = (0..drawing.node_count())
            .map(|node| node as u32)
            .collect::<Vec<_>>();
        assert!(
            nodes
                .iter()
                .all(|&node| drawing.semantic_node(node).is_none())
        );
        assert!(
            drawing
                .request_nodes(&nodes, CoordinateAxes::XYZM)
                .unwrap()
                .iter()
                .all(|row| row.requests.is_empty())
        );
        assert!(
            (0..drawing.face_count())
                .all(|face| drawing.original_native_face(face as u32) == Some(0))
        );
    }
}
