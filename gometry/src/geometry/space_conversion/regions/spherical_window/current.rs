//! Restrict selected native faces and surviving intervals over their current source.
//!
//! The native contact index contains only represented current carriers. Contacts
//! are filtered through each retained native interval before they can nominate a
//! new source site. A boundary-clear interior rectangle retains its current face
//! ancestry and declares new literal guards. The resulting drawing reuses the
//! same base ray sampler and original field catalogue; its floating chart is not
//! its native parameter.

use super::stations::{StationGroup, StationGroups, StationNomination, separate_nominations};
use super::{
    BTreeMap, Bounds, CellTopology as _, ControlFlow, CoordinateAxes, ExactRational,
    GeodesicMetric, Input, NativeInterval, OriginalNativeInterval, Point, RegionSource as _,
    RequestRowInput, ResourceError, Result, RootRequest, RoundedCells, Site, SiteOrigin,
    SourceSampleParameter, SpanSiteReceipt, SphericalCarrierStation, SphericalWindowSource,
    StagedInput, Unmetered, WindowLabels, XY, same_topological_coordinate,
};
use crate::geometry::ordinates::{RootCatalog as _, SourceParameterUncertainty};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::regions::source_view::NativeIntervalPosition;

/// Owned replacement data whose native references belong to the borrowed source.
pub(in crate::geometry::space_conversion::regions) enum CurrentSourceDrawing {
    /// Geometry is excluded while original polygon field uses remain independent.
    GeometryEmpty,
    /// Prepared current geometry and its surviving source correspondence.
    Restricted(Box<RestrictedSourceDrawing>),
}

/// Prepared child geometry attached to the same immutable native sampler.
pub(in crate::geometry::space_conversion::regions) struct RestrictedSourceDrawing {
    /// Surviving declared geometry domain, separate from the base/field samplers.
    domains: Vec<Bounds>,
    /// New known-incidence chart over the retained native intervals.
    cells: RoundedCells,
    /// Source inputs and original requests, in the chart's input namespace.
    sites: Vec<Site>,
    /// Directed travel in the unchanged base drawing's native clocks.
    inputs: Vec<Input>,
    /// Selected geometry; field-only original carriers remain independent.
    spans: Vec<bool>,
    /// Selected sites before dimensional absorption.
    nodes: Vec<bool>,
    /// Original native face ancestry, with no parent for the new exterior.
    parents: Vec<Option<u32>>,
    /// Surviving old current nodes for composition of existing bank identifications.
    old_nodes: Vec<Option<u32>>,
}

/// One current directed native use and its immutable-original correspondence.
struct Carrier {
    /// Current canonical EVEN span.
    span: usize,
    /// The same base WindowDrawing span used by the old scalar sampler.
    base_span: usize,
    /// Base clock to immutable-original native clock.
    base: OriginalNativeInterval,
    /// Current EVEN clock to that same immutable-original native clock.
    current: OriginalNativeInterval,
    /// Geometry selection, independently of retained original field requests.
    selected: bool,
}

/// One current use owns the fixed endpoint cuts and subsequently admitted contacts.
struct CarrierRun {
    carrier: Carrier,
    cuts: Vec<Cut>,
}

/// An existing current endpoint or an authentic native boundary contact.
struct Cut {
    /// Exact identity on the semantic carrier, independent of sampling.
    station: SphericalCarrierStation,
    /// Working sample in the even semantic clock.
    execution: ExactRational,
    /// Native source angular units, not normal degrees or a target inverse.
    point: Point,
    /// Identity assigned before executing the current sampler.
    site: CutSite,
    /// Same contact in the retained base drawing's sampler.
    base_parameter: SourceSampleParameter,
    /// Native-producer boundary nominations, used by single-window face closure.
    sides: u8,
}

#[derive(Clone, Copy)]
enum CutSite {
    /// Existing current node; keep its literal input and field requests.
    Old(u32),
    /// One group of equal original-carrier contacts in this operation.
    Contact(usize),
}

impl CutSite {
    const fn old_node(self) -> Option<u32> {
        match self {
            Self::Old(node) => Some(node),
            Self::Contact(_) => None,
        }
    }
}

/// A contact in one unchanged native carrier's own geometry gauge.
struct NativeContact {
    station: SphericalCarrierStation,
    parameter: ExactRational,
    point: Point,
    window: Bounds,
    native_node: Option<u32>,
    sides: u8,
}

/// Closed native range of one current use, independent of traversal direction.
struct ContactInterval {
    lower: SphericalCarrierStation,
    upper: SphericalCarrierStation,
    carrier: usize,
}

/// One operation's ordered contact-to-current-interval join.
#[derive(Default)]
struct NativeContactWork {
    intervals: Vec<ContactInterval>,
    contacts: Vec<NativeContact>,
    overlaps: Vec<([SphericalCarrierStation; 2], u8)>,
}

impl SphericalWindowSource {
    /// Prepare only a strict current-source action whose complete law is available.
    pub(in crate::geometry::space_conversion::regions) fn prepare_current_windows(
        &self,
        windows: &[Bounds],
    ) -> Result<Option<CurrentSourceDrawing>> {
        if self.domains.is_empty() {
            // Only independent polygon field data remains. Geometry-window
            // restriction cannot retire it or restore an older selected domain.
            return Ok(None);
        }
        // Geometry and independent field covers can nominate the same window
        // plus contained point/edge windows. Collapse only when one supplied
        // rectangle already owns the complete union, never across a gap.
        let mut single = single_window_union(windows);
        if (0..self.face_count()).any(|face| self.face_selected(face as u32))
            && let Some(window) = single
        {
            let intersections = self
                .domains
                .iter()
                .filter_map(|domain| {
                    let clipped = Bounds::new_raw(
                        domain.minx().max(window.minx()),
                        domain.miny().max(window.miny()),
                        domain.maxx().min(window.maxx()),
                        domain.maxy().min(window.maxy()),
                    );
                    (clipped.minx() <= clipped.maxx() && clipped.miny() <= clipped.maxy())
                        .then_some(clipped)
                })
                .collect::<Vec<_>>();
            if intersections.is_empty() {
                return Ok(Some(CurrentSourceDrawing::GeometryEmpty));
            }
            if let Some(clipped) = single_window_union(&intersections) {
                single = Some(clipped);
            }
        }
        let windows = if single.is_some() {
            single.as_slice()
        } else {
            windows
        };
        if let Some(drawing) = self.prepare_contained_face(windows)? {
            return Ok(Some(drawing));
        }
        self.prepare_native_windows(windows)
    }

    /// Restrict a window wholly hosted by one surviving selected native face.
    ///
    /// A declared current domain, clear current boundary and matching native face
    /// germ establish occupancy without an endpoint-interpolated face map.
    fn prepare_contained_face(&self, windows: &[Bounds]) -> Result<Option<CurrentSourceDrawing>> {
        let [window] = windows else { return Ok(None) };
        let frame = self.source.frame();
        if ![window.minx(), window.miny(), window.maxx(), window.maxy()]
            .into_iter()
            .all(f64::is_finite)
            || window.minx() >= window.maxx()
            || window.miny() >= window.maxy()
            || window.minx() <= -frame.longitude().half_period()
            || window.maxx() >= frame.longitude().half_period()
            || window.miny() <= -frame.pole()
            || window.maxy() >= frame.pole()
            || !(0..self.face_count()).any(|face| self.face_selected(face as u32))
        {
            return Ok(None);
        }
        // This is declared selected-domain authority, not a rectangle inferred
        // from old curve endpoints. One containing current domain suffices;
        // a window across a gap in the union does not acquire that authority.
        if !self.domains.iter().any(|current| {
            current.minx() <= window.minx()
                && current.miny() <= window.miny()
                && current.maxx() >= window.maxx()
                && current.maxy() >= window.maxy()
        }) {
            return Ok(None);
        }
        let contains = |point: Point| {
            window.minx() <= point.x
                && point.x <= window.maxx()
                && window.miny() <= point.y
                && point.y <= window.maxy()
        };
        // Keep every current record-bearing site and carrier independently of
        // the selected fill. This shortcut cannot absorb an interior field input.
        for (node, &selected) in self.nodes.iter().enumerate() {
            let site = self.site(node as u32);
            if (selected || !site.requests.requests.is_empty()) && contains(site.point) {
                return Ok(None);
            }
        }
        {
            let mut ranges = BTreeMap::<usize, Vec<OriginalNativeInterval>>::new();
            for span in 0..self.span_count() {
                let dart = (span as u32).wrapping_mul(2);
                let nodes = self.span_nodes(span);
                let points = nodes.map(|node| self.site(node).point);
                if contains(points[0])
                    || contains(points[1])
                    || contains(self.sample_native(dart, 0.5)?)
                {
                    return Ok(None);
                }
                let mut native = false;
                self.visit_original_native_intervals(dart, |interval| {
                    native = true;
                    ranges.entry(interval.span()).or_default().push(interval);
                    Ok(())
                })?;
                if !native {
                    // Literal guards are complete source-input curves. Their hull
                    // gives a conservative contact test even for a future non-axis
                    // guard; no native great-circle law is assigned to them.
                    if points[0].x.max(points[1].x) >= window.minx()
                        && points[0].x.min(points[1].x) <= window.maxx()
                        && points[0].y.max(points[1].y) >= window.miny()
                        && points[0].y.min(points[1].y) <= window.maxy()
                    {
                        return Ok(None);
                    }
                }
            }
            // One rectangle has boundedly many contacts on each admitted minor
            // native edge. Grouping by native identity avoids visiting other
            // carriers; each exact current range still filters its own contacts.
            for (&span, intervals) in &ranges {
                let mut meets = false;
                self.source.original.visit_semantic_window_contacts(
                    span,
                    *window,
                    |station, _| {
                        for interval in intervals {
                            if !matches!(
                                interval
                                    .position_of_station(self.source.original.as_ref(), &station)?,
                                NativeIntervalPosition::Outside,
                            ) {
                                meets = true;
                                break;
                            }
                        }
                        Ok(())
                    },
                )?;
                if meets {
                    return Ok(None);
                }
            }
        }
        let points = [
            Point::new_raw_xy(window.minx(), window.miny()),
            Point::new_raw_xy(window.maxx(), window.miny()),
            Point::new_raw_xy(window.maxx(), window.maxy()),
            Point::new_raw_xy(window.minx(), window.maxy()),
        ];
        let center = Point::new_raw_xy(
            window.minx().midpoint(window.maxx()),
            window.miny().midpoint(window.maxy()),
        );
        let faces = self
            .source
            .original
            .face_germs_at_points(points.into_iter().chain([center]))?;
        let [parent, others @ ..] = faces.as_slice() else {
            unreachable!("the contained window queries its four corners and centre");
        };
        let parent = *parent;
        if others.iter().any(|&face| face != parent)
            || !self.parents.iter().enumerate().any(|(face, &ancestor)| {
                ancestor == Some(parent) && self.face_selected(face as u32)
            })
        {
            return Ok(None);
        }
        let drawing_edges = [[0, 1], [1, 2], [2, 3], [3, 0]];
        let cells = match RoundedCells::from_literal(
            points.map(XY::from).to_vec(),
            &drawing_edges,
            &mut Unmetered,
        )? {
            ControlFlow::Continue(cells) => cells,
            ControlFlow::Break(_) => return Ok(None),
        };
        let sites = points
            .into_iter()
            .enumerate()
            .map(|(physical, point)| Site {
                point,
                requests: RequestRowInput {
                    axes: CoordinateAxes::XY,
                    requests: Vec::new(),
                },
                origin: SiteOrigin::Guard { face: parent },
                physical,
            })
            .collect();
        let inputs = drawing_edges
            .into_iter()
            .map(|nodes| Input {
                nodes,
                native: None,
            })
            .collect();
        let mut parents = vec![Some(parent); cells.face_count()];
        #[expect(
            clippy::indexing_slicing,
            reason = "a literal window has its artificial exterior at face zero"
        )]
        let exterior = &mut parents[0];
        *exterior = None;
        let domains = vec![*window];
        let spans = vec![false; cells.span_count()];
        let nodes = vec![false; cells.node_count()];
        let old_nodes = vec![None; cells.node_count()];
        Ok(Some(CurrentSourceDrawing::Restricted(Box::new(
            RestrictedSourceDrawing {
                domains,
                cells,
                sites,
                inputs,
                spans,
                nodes,
                parents,
                old_nodes,
            },
        ))))
    }

    /// Restrict current native intervals and close a contained areal window.
    ///
    /// Faces retain current directed ancestry and receive source-free literal
    /// guards. Native limits retain the base sampler; original requests are
    /// projected independently through their retained curve owner.
    fn prepare_native_windows(&self, windows: &[Bounds]) -> Result<Option<CurrentSourceDrawing>> {
        let areal = (0..self.face_count()).any(|face| self.face_selected(face as u32));
        let areal_window = if areal {
            let [window] = windows else {
                return Ok(None);
            };
            let frame = self.source.frame();
            if window.minx() >= window.maxx()
                || window.miny() >= window.maxy()
                || window.minx() <= -frame.longitude().half_period()
                || window.maxx() >= frame.longitude().half_period()
                || window.miny() <= -frame.pole()
                || window.maxy() >= frame.pole()
                || !self.domains.iter().any(|domain| {
                    domain.minx() <= window.minx()
                        && domain.miny() <= window.miny()
                        && domain.maxx() >= window.maxx()
                        && domain.maxy() >= window.maxy()
                })
                || self.domains.iter().all(|domain| {
                    window.minx() <= domain.minx()
                        && window.miny() <= domain.miny()
                        && window.maxx() >= domain.maxx()
                        && window.maxy() >= domain.maxy()
                })
            {
                return Ok(None);
            }
            Some(*window)
        } else {
            if !self.source.source_catalog().polygons.is_empty() {
                return Ok(None);
            }
            None
        };
        let domain_index = areal_window.map(|_| window_union_index(&self.domains));
        let mut carriers = Vec::new();
        for (span, &selected) in self.spans.iter().enumerate() {
            let (use_, other_uses) = self
                .cells
                .span_inputs(span)
                .split_first()
                .expect("a retained span has at least one source or guard input");
            let Some(native) = &self.input(use_.input).native else {
                if selected {
                    return Ok(None);
                }
                if areal {
                    let [a, b] = self.span_nodes(span).map(|node| self.site(node).point);
                    let envelope = rstar::AABB::from_corners([a.x, a.y], [b.x, b.y]);
                    let declared = domain_index
                        .as_ref()
                        .expect("an areal source prepares its domain")
                        .locate_in_envelope_intersecting(envelope)
                        .any(|domain| {
                            let lower = domain.lower();
                            let upper = domain.upper();
                            (same_topological_coordinate(a.x, b.x)
                                && (same_topological_coordinate(a.x, lower[0])
                                    || same_topological_coordinate(a.x, upper[0]))
                                && a.y.min(b.y) >= lower[1]
                                && a.y.max(b.y) <= upper[1])
                                || (same_topological_coordinate(a.y, b.y)
                                    && (same_topological_coordinate(a.y, lower[1])
                                        || same_topological_coordinate(a.y, upper[1]))
                                    && a.x.min(b.x) >= lower[0]
                                    && a.x.max(b.x) <= upper[0])
                        });
                    // These source-free guards are exactly the declared domain
                    // boundary. A strict domain replacement reconstructs their
                    // restricted literal law; it does not reconstruct originals.
                    if !declared || !self.is_axis_guard((span as u32).wrapping_mul(2)) {
                        return Ok(None);
                    }
                }
                continue;
            };
            let roots = self
                .source
                .source_intervals((native.span as u32).wrapping_mul(2))?;
            if !areal && !selected && roots.is_empty() {
                continue;
            }
            let mut bases = Vec::new();
            let ancestry = self.source.visit_original_native_intervals(
                (native.span as u32).wrapping_mul(2),
                |interval| {
                    bases.push(interval);
                    Ok(())
                },
            )?;
            let dart = (span as u32).wrapping_mul(2);
            let sides = [dart, dart ^ 1].map(|side| self.original_face(self.left_face(side)));
            if areal
                && matches!(
                    ancestry,
                    super::super::source_location::OriginalSampleProjection::Complete
                )
                && bases.is_empty()
                && roots.is_empty()
                && !selected
                && other_uses.is_empty()
                && sides[0].is_some()
                && sides[0] == sides[1]
            {
                // A computational wall with no original use separates two
                // portions of the same source face. The replacement rebuilds
                // its guards and validates every surviving fan and face; the
                // wall need not manufacture a semantic sampler clock.
                continue;
            }
            let [base] = bases.as_slice() else {
                return Ok(None);
            };
            let circle = if areal {
                // The base use came from the original computational drawing.
                // Its retained carrier, not a binary64 ray pair, supplies
                // the exact window contacts used below.
                None
            } else {
                let Some((root, _)) = roots.first() else {
                    return Ok(None);
                };
                let Some(circle) = super::super::source_view::SourceCircle::for_root(
                    self.source_catalog(),
                    *root,
                )?
                else {
                    return Ok(None);
                };
                if !circle
                    .declared_roots(self.source_catalog(), roots.iter().map(|(root, _)| *root))?
                    || !self
                        .source
                        .original
                        .native_circle_inputs(base.span(), &circle)?
                    || !self.native_circle_inputs(span, &circle)?
                {
                    return Ok(None);
                }
                Some(circle)
            };
            let mut current = if let Some(interval) = &native.retained {
                interval.clone()
            } else {
                let Some(interval) = base.restrict_spherical_samples(
                    &self.source.original,
                    native.parameters.each_ref(),
                )?
                else {
                    return Ok(None);
                };
                interval
            };
            if use_.reversed {
                current = current.reverse();
            }
            for other in other_uses {
                let Some(other_native) = &self.input(other.input).native else {
                    continue;
                };
                let mut other_bases = Vec::new();
                self.source.visit_original_native_intervals(
                    (other_native.span as u32).wrapping_mul(2),
                    |interval| {
                        other_bases.push(interval);
                        Ok(())
                    },
                )?;
                let [other_base] = other_bases.as_slice() else {
                    return Ok(None);
                };
                let mut other_interval = if let Some(interval) = &other_native.retained {
                    interval.clone()
                } else {
                    let Some(interval) = other_base.restrict_spherical_samples(
                        &self.source.original,
                        other_native.parameters.each_ref(),
                    )?
                    else {
                        return Ok(None);
                    };
                    interval
                };
                if other.reversed {
                    other_interval = other_interval.reverse();
                }
                if other_interval.span() != current.span() {
                    return Ok(None);
                }
                let original = self.source.original.as_ref();
                for (other, current) in other_interval
                    .spherical_stations(original)
                    .iter()
                    .zip(current.spherical_stations(original).iter())
                {
                    if !original.compare_stations(other, current)?.is_eq() {
                        return Ok(None);
                    }
                }
            }
            for parameter in [ExactRational::zero(), ExactRational::one()] {
                let original = current.at(&parameter)?;
                if original.try_cmp(&ExactRational::zero())?.is_lt()
                    || original.try_cmp(&ExactRational::one())?.is_gt()
                {
                    return Ok(None);
                }
            }
            for node in self.span_nodes(span).into_iter().filter(|_| !areal) {
                let site = self.site(node);
                let circle = circle
                    .as_ref()
                    .expect("a nonareal native carrier retains its coordinate-circle law");
                if !circle.ordinary_point(self.source_catalog(), site.point) {
                    return Ok(None);
                }
                let mut ordinary = true;
                self.visit_node_field_sources(node, &site.requests.requests, |_, point| {
                    ordinary &= circle.ordinary_point(self.source_catalog(), point);
                    Ok(())
                })?;
                if !ordinary {
                    return Ok(None);
                }
            }
            carriers.push(CarrierRun {
                carrier: Carrier {
                    span,
                    base_span: native.span,
                    base: base.clone(),
                    current,
                    selected,
                },
                cuts: Vec::new(),
            });
        }
        drop(domain_index);
        let original = self.source.original.as_ref();
        for CarrierRun { carrier, cuts } in &mut carriers {
            let endpoints = carrier
                .current
                .spherical_stations(original)
                .into_iter()
                .zip(carrier.current.directed())
                .zip(self.span_nodes(carrier.span));
            cuts.reserve_exact(2);
            for ((station, execution), node) in endpoints {
                let base_parameter = carrier
                    .base
                    .parameter(execution)?
                    .expect("a retained native carrier has a nonzero base interval");
                cuts.push(Cut {
                    station,
                    execution: execution.clone(),
                    point: self.site(node).point,
                    site: CutSite::Old(node),
                    base_parameter: SourceSampleParameter::numerical(base_parameter),
                    sides: 0,
                });
            }
        }
        let mut contact_work = BTreeMap::<usize, NativeContactWork>::new();
        for (index, CarrierRun { carrier, .. }) in carriers.iter().enumerate() {
            let mut limits = carrier.current.spherical_stations(original);
            if original.compare_stations(&limits[0], &limits[1])?.is_gt() {
                limits.reverse();
            }
            let [lower, upper] = limits;
            contact_work
                .entry(carrier.current.span())
                .or_default()
                .intervals
                .push(ContactInterval {
                    lower,
                    upper,
                    carrier: index,
                });
        }
        for (&span, work) in &mut contact_work {
            let NativeContactWork {
                contacts, overlaps, ..
            } = work;
            for &window in windows {
                original.visit_semantic_window_band(
                    span,
                    window,
                    |station, sides| {
                        let native_node = station.semantic_node(original);
                        let parameter = original.nominate_station(&station)?;
                        let point = super::window_point(
                            self.source.frame(),
                            original.sample_even(span, &parameter)?,
                            window,
                        )?;
                        contacts.push(NativeContact {
                            station,
                            parameter,
                            point: super::drawing::pin_contact(point, sides, window),
                            window,
                            native_node,
                            sides,
                        });
                        Ok(())
                    },
                    |ends, sides| {
                        overlaps.push((ends, sides));
                        Ok(())
                    },
                )?;
            }
        }
        // Sort both sides of the closed-interval join. A fragmented single
        // original edge visits only intervals active at that contact; neither
        // the original-span grouping nor a prefix maximum alone provides that
        // bound when many intervals are nested or already expired.
        let mut contact_sites = Vec::new();
        let mut coincident = BTreeMap::new();
        for (span, mut work) in contact_work {
            if areal && !work.overlaps.is_empty() {
                coincident.insert(span, work.overlaps);
            }
            try_sort_by(&mut work.intervals, |a, b| {
                original.compare_stations(&a.lower, &b.lower)
            })?;
            #[expect(
                clippy::indexing_slicing,
                reason = "departure ordinals enumerate this admitted interval roster"
            )]
            let interval_at = |slot: usize| &work.intervals[slot];
            let mut ends = (0..work.intervals.len()).collect::<Vec<_>>();
            try_sort_by(&mut ends, |&a, &b| {
                original.compare_stations(&interval_at(a).upper, &interval_at(b).upper)
            })?;
            try_sort_by(&mut work.contacts, |a, b| {
                original.compare_stations(&a.station, &b.station)
            })?;
            let mut groups = Vec::new();
            let mut pending = StationGroups::new(&mut work.contacts);
            while let Some(group) = pending.next(|first, candidate| {
                Ok(original
                    .compare_stations(&first.station, &candidate.station)?
                    .is_eq())
            })? {
                if group.first.native_node.is_none() {
                    let station = group.first.parameter.clone();
                    groups.push(StationNomination {
                        root: group,
                        station,
                    });
                }
            }
            separate_nominations(&mut groups, |group, probe| {
                original.station_against(&group.first.station, probe)
            })?;
            for StationNomination {
                root: StationGroup { first, aliases },
                station: parameter,
            } in groups
            {
                for contact in std::iter::once(first).chain(aliases) {
                    if contact.parameter != parameter {
                        let point = original.sample_even(contact.station.span(), &parameter)?;
                        contact.point = super::drawing::pin_contact(
                            super::window_point(self.source.frame(), point, contact.window)?,
                            contact.sides,
                            contact.window,
                        );
                        contact.parameter = parameter.clone();
                    }
                }
            }
            let mut active = std::collections::BTreeSet::new();
            let mut arrivals = work.intervals.iter().enumerate().peekable();
            let mut departures = ends.into_iter().peekable();
            let mut previous_station: Option<SphericalCarrierStation> = None;
            let mut station_site = None;
            for contact in work.contacts {
                let same_station = match &previous_station {
                    Some(previous) => original
                        .compare_stations(previous, &contact.station)?
                        .is_eq(),
                    None => false,
                };
                if !same_station {
                    station_site = None;
                }
                while let Some(&(slot, interval)) = arrivals.peek()
                    && original
                        .compare_stations(&interval.lower, &contact.station)?
                        .is_le()
                {
                    active.insert(slot);
                    let _ = arrivals.next();
                }
                while let Some(&slot) = departures.peek()
                    && original
                        .compare_stations(&interval_at(slot).upper, &contact.station)?
                        .is_lt()
                {
                    active.remove(&slot);
                    let _ = departures.next();
                }
                for &index in &active {
                    let index = interval_at(index).carrier;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "each native interval was emitted by the carrier row it names"
                    )]
                    let CarrierRun { carrier, cuts } = &mut carriers[index];
                    let position = carrier
                        .current
                        .position_of_station(original, &contact.station)?;
                    let local = match position {
                        NativeIntervalPosition::Collapsed => return Ok(None),
                        NativeIntervalPosition::Outside => continue,
                        NativeIntervalPosition::End(_) | NativeIntervalPosition::Interior => {
                            position
                        },
                    };
                    let point = contact.point;
                    if areal && contact.sides.count_ones() > 2 {
                        return Ok(None);
                    }
                    if let NativeIntervalPosition::End(end) = local {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "endpoint cuts occupy the two leading slots until all native contacts have been applied"
                        )]
                        let old = &mut cuts[usize::from(end.is_last())];
                        if point != old.point {
                            // A native node nomination identifies the same
                            // physical source event, not a replacement spelling.
                            // Keep its existing input only when the literal
                            // contacted axes agree with this declared window.
                            if contact.native_node.is_none()
                                || areal_window.is_none_or(|window| {
                                    literal_sides(old.point, window, contact.sides)
                                        .any(|(_, matches)| !matches)
                                })
                            {
                                return Ok(None);
                            }
                        }
                        if contact.native_node.is_none()
                            && matches!(
                                self.site(old.site.old_node().expect("an existing current endpoint")).origin,
                                SiteOrigin::Node(node) if self.source.semantic_node(node).is_some()
                            )
                        {
                            // A rounded contact parameter cannot acquire
                            // a genuine native vertex or its field records.
                            return Ok(None);
                        }
                        // Existing endpoint data keeps its current authority.
                        // A native contact cannot restore an excluded record.
                        old.sides |= contact.sides;
                        continue;
                    }
                    let NativeIntervalPosition::Interior = local else {
                        unreachable!("only an interior contact reaches the sampler");
                    };
                    cuts.push(Cut {
                        station: contact.station.clone(),
                        execution: contact.parameter.clone(),
                        point,
                        site: CutSite::Contact(*station_site.get_or_insert_with(|| {
                            let id = contact_sites.len();
                            contact_sites.push(None);
                            id
                        })),
                        base_parameter: SourceSampleParameter::numerical(
                            carrier
                                .base
                                .parameter(&contact.parameter)?
                                .expect("the current native contact has its nonzero base"),
                        ),
                        sides: contact.sides,
                    });
                }
                previous_station = Some(contact.station);
            }
        }
        // The same window union answers every sample, cut and isolated-site
        // question. Its rectangle envelopes are the membership law itself, so
        // closed point intersection needs no geometric refinement or full scan.
        let window_index = window_union_index(windows);
        let contained = |point: Point| {
            window_index
                .locate_in_envelope_intersecting(rstar::AABB::from_point([point.x, point.y]))
                .next()
                .is_some()
        };
        let mut sites = Vec::new();
        let mut old_nodes = Vec::new();
        let mut old_ids = BTreeMap::new();
        let mut staged = Vec::new();
        let mut previous_darts = Vec::new();
        let mut drawing_edges = Vec::new();
        let mut changed = false;
        let mut selected_nodes = Vec::new();
        let mut guard_ports = BTreeMap::<u32, u8>::new();
        let mut coincident_edges = BTreeMap::<[u32; 2], u8>::new();
        for CarrierRun { carrier, cuts } in &mut carriers {
            let [first, last] = carrier.current.spherical_stations(original);
            let reversed = original.compare_stations(&first, &last)?.is_gt();
            try_sort_by(cuts, |a, b| {
                let order = original.compare_stations(&a.station, &b.station)?;
                Ok(if reversed { order.reverse() } else { order })
            })?;
            if !coalesce_cut_roles(cuts, |first, later| {
                Ok(original.compare_stations(first, later)?.is_eq())
            })? {
                return Ok(None);
            }
            let mut runs = Vec::<[usize; 2]>::new();
            for (index, [start, end]) in cuts.array_windows().enumerate() {
                // Complete native contacts partition this monotone primitive.
                // Read an actual intervening input rather than interpolating
                // latitude or treating genuine endpoint values as ray limits.
                let bounds = self
                    .source
                    .original
                    .bounds_between([start.station.clone(), end.station.clone()]);
                let Some(interior) = bounds.interior_nomination()? else {
                    return Ok(None);
                };
                let interior = carrier
                    .base
                    .parameter(&interior)?
                    .expect("a retained native carrier has a nonzero base interval");
                let middle = self.source.sample_native_interval(
                    carrier.base_span,
                    [&interior, &interior],
                    0.5,
                )?;
                let keep = contained(middle);
                if !keep {
                    changed = true;
                    continue;
                }
                if let Some(last) = runs.last_mut()
                    && last[1] == index
                    && (!areal || start.sides == 0)
                {
                    last[1] = index.wrapping_add(1);
                } else {
                    runs.push([index, index.wrapping_add(1)]);
                }
            }
            // Adjacent selected windows do not create output-sized source
            // scaffolding. Preserve existing nodes and actual gaps, while
            // omitting newly nominated contacts inside one retained interval.
            for &[first, last] in &runs {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "run limits were issued while traversing this sorted cut row"
                )]
                let ends = [&cuts[first], &cuts[last]];
                if ends.iter().any(|end| !contained(end.point)) {
                    // A one-sided numerical limit can differ from a genuine
                    // endpoint. Preserve that current input until an actor can
                    // retain its separate limit/tie, rather than moving it.
                    return Ok(None);
                }
                let mut mask = 0;
                if let (Some(window), Some(overlaps)) =
                    (areal_window, coincident.get(&carrier.current.span()))
                {
                    let [lower, upper] = if reversed { [ends[1], ends[0]] } else { ends };
                    for ([first, last], sides) in overlaps {
                        if original.compare_stations(first, &lower.station)?.is_le()
                            && original.compare_stations(last, &upper.station)?.is_ge()
                        {
                            mask |= *sides;
                        }
                    }
                    if ends.iter().any(|end| {
                        literal_sides(end.point, window, mask).any(|(_, matches)| !matches)
                    }) {
                        return Ok(None);
                    }
                }
                let mut nodes = [0; 2];
                for (node, end) in nodes.iter_mut().zip(ends) {
                    *node = intern_cut(
                        self,
                        carrier,
                        end,
                        &mut sites,
                        &mut old_nodes,
                        &mut old_ids,
                        &mut contact_sites,
                        &mut selected_nodes,
                    )?;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the interner publishes a selection slot for every new site"
                    )]
                    {
                        selected_nodes[*node as usize] |= carrier.selected;
                    }
                    *guard_ports.entry(*node).or_default() |= end.sides | mask;
                }
                drawing_edges.push(nodes);
                if mask != 0 {
                    let mut key = nodes;
                    key.sort_unstable();
                    coincident_edges.insert(key, mask);
                }
                let dart = (carrier.span as u32).wrapping_mul(2);
                let retained = OriginalNativeInterval::spherical(
                    self.source
                        .original
                        .bounds_between(ends.map(|end| end.station.clone())),
                    ends.map(|end| end.execution.clone()),
                );
                staged.push(StagedInput {
                    nodes,
                    native: Some(NativeInterval {
                        span: carrier.base_span,
                        parameters: ends.map(|end| end.base_parameter.clone()),
                        retained: Some(retained),
                    }),
                    faces: [
                        self.original_face(self.left_face(dart)),
                        self.original_face(self.left_face(dart ^ 1)),
                    ],
                    selected: carrier.selected,
                });
                previous_darts.push(Some(dart));
            }
            // Runs are emitted in order and can share only an endpoint.
            // Skip each finished run once, rather than searching them for every cut.
            let mut pending = runs.into_iter().peekable();
            for (index, cut) in cuts.iter().enumerate() {
                while pending.peek().is_some_and(|&[_, end]| end <= index) {
                    let _ = pending.next();
                }
                let interior = pending.peek().is_some_and(|&[start, _]| start < index);
                if contained(cut.point) && (cut.site.old_node().is_some() || !interior) {
                    let node = intern_cut(
                        self,
                        carrier,
                        cut,
                        &mut sites,
                        &mut old_nodes,
                        &mut old_ids,
                        &mut contact_sites,
                        &mut selected_nodes,
                    )?;
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "intern_cut returned an ID in the selected node column it just populated"
                    )]
                    let selected = &mut selected_nodes[node as usize];
                    *selected |= carrier.selected;
                    *guard_ports.entry(node).or_default() |= cut.sides;
                }
            }
        }
        drop((carriers, contact_sites));
        // Selected old sites remain independently relevant even when no open
        // interval survives. Field-only sites carry their own old requests.
        for (node, &selected) in self.nodes.iter().enumerate() {
            let node = node as u32;
            let old = self.site(node);
            if !selected && old.requests.requests.is_empty() {
                continue;
            }
            if !contained(old.point) {
                changed |= !old_ids.contains_key(&node);
                continue;
            }
            let id = intern_old(
                self,
                node,
                &mut sites,
                &mut old_nodes,
                &mut old_ids,
                &mut selected_nodes,
            )?;
            #[expect(
                clippy::indexing_slicing,
                reason = "intern_old returned the ID it admitted in this selected node census"
            )]
            let slot = &mut selected_nodes[id as usize];
            *slot |= selected;
            if let Some(window) = areal_window {
                for (side, matches) in literal_sides(old.point, window, ALL_LITERAL_SIDES) {
                    if matches {
                        *guard_ports.entry(id).or_default() |= 1 << side;
                    }
                }
            }
        }
        drop(old_ids);
        if let Some(window) = areal_window {
            let current_faces = self
                .parents
                .iter()
                .flatten()
                .copied()
                .collect::<std::collections::BTreeSet<_>>();
            // Only the native producer nominates a carrier contact. An
            // unrelated old site cannot acquire a guard tie from rounded XY.
            for (node, site) in sites.iter().enumerate() {
                if literal_sides(site.point, window, ALL_LITERAL_SIDES).any(|(_, matches)| matches)
                    && guard_ports.get(&(node as u32)).copied().unwrap_or(0) == 0
                {
                    return Ok(None);
                }
            }
            let corners = [
                Point::new_raw_xy(window.minx(), window.miny()),
                Point::new_raw_xy(window.maxx(), window.miny()),
                Point::new_raw_xy(window.maxx(), window.maxy()),
                Point::new_raw_xy(window.minx(), window.maxy()),
            ];
            let corner_faces = self.source.original.face_germs_at_points(corners)?;
            let mut corner_nodes = [0; 4];
            for (corner, ((point, parent), output)) in corners
                .into_iter()
                .zip(corner_faces)
                .zip(&mut corner_nodes)
                .enumerate()
            {
                let mask = match corner {
                    0 => 1 | 2,
                    1 => 2 | 4,
                    2 => 4 | 8,
                    _ => 8 | 1,
                };
                let mut nominated = guard_ports
                    .iter()
                    .filter_map(|(&node, &sides)| (sides & mask == mask).then_some(node));
                if let Some(node) = nominated.next() {
                    if nominated.next().is_some() || staged_point(&sites, node) != point {
                        return Ok(None);
                    }
                    *output = node;
                    continue;
                }
                if !current_faces.contains(&parent) {
                    return Ok(None);
                }
                let node = u32::try_from(sites.len()).map_err(|_| ResourceError::SizeOverflow)?;
                *output = node;
                sites.push(Site {
                    point,
                    requests: RequestRowInput {
                        axes: CoordinateAxes::XY,
                        requests: Vec::new(),
                    },
                    origin: SiteOrigin::Guard { face: parent },
                    physical: sites.len(),
                });
                old_nodes.push(None);
                selected_nodes.push(false);
                guard_ports.insert(node, mask);
            }
            let mut pending_guards = Vec::new();
            let [southwest, southeast, northeast, northwest] = corner_nodes;
            let side_corners = [
                [southwest, northwest],
                [southwest, southeast],
                [southeast, northeast],
                [northwest, northeast],
            ];
            for (side, [first, last]) in side_corners.into_iter().enumerate() {
                let mut ports = guard_ports
                    .iter()
                    .filter_map(|(&node, &mask)| (mask & (1 << side) != 0).then_some(node))
                    .collect::<Vec<_>>();
                ports.sort_unstable_by(|&a, &b| {
                    let [a, b] = [a, b].map(|node| staged_point(&sites, node));
                    if side & 1 == 0 {
                        a.y.total_cmp(&b.y)
                    } else {
                        a.x.total_cmp(&b.x)
                    }
                });
                if ports.first() != Some(&first) || ports.last() != Some(&last) {
                    return Ok(None);
                }
                for pair in ports.array_windows::<2>() {
                    let mut key = *pair;
                    key.sort_unstable();
                    if coincident_edges
                        .get(&key)
                        .is_some_and(|mask| mask & (1 << side) != 0)
                    {
                        continue;
                    }
                    let [a, b] = pair.map(|node| staged_point(&sites, node));
                    if a == b {
                        return Ok(None);
                    }
                    let mut nodes = *pair;
                    // Bottom/right travel forwards, top/left backwards:
                    // every literal guard has the requested interior on its left.
                    if side == 0 || side == 3 {
                        nodes.reverse();
                    }
                    pending_guards.push((
                        nodes,
                        Point::new_raw_xy(a.x.midpoint(b.x), a.y.midpoint(b.y)),
                    ));
                }
            }
            let faces = self
                .source
                .original
                .face_germs_at_points(pending_guards.iter().map(|&(_, point)| point))?;
            for ((nodes, _), face) in pending_guards.into_iter().zip(faces) {
                // The requested rectangle lies in the CURRENT closed declared
                // domain and every surviving native boundary contact divided its
                // guards. Native germs label these open segments; an older base
                // domain does not grant selected support outside the current one.
                if !current_faces.contains(&face) {
                    return Ok(None);
                }
                drawing_edges.push(nodes);
                staged.push(StagedInput {
                    nodes,
                    native: None,
                    faces: [Some(face), None],
                    selected: false,
                });
                previous_darts.push(None);
            }
            changed = true;
        }
        drop((guard_ports, coincident_edges));
        if !changed {
            return Ok(None);
        }
        let cells = match RoundedCells::from_literal(
            sites.iter().map(|site| XY::from(site.point)).collect(),
            &drawing_edges,
            &mut Unmetered,
        )? {
            ControlFlow::Continue(cells) => cells,
            ControlFlow::Break(_) => return Ok(None),
        };
        if !areal && cells.face_count() != 1 {
            return Ok(None);
        }
        // Existing branching fans belong to the CURRENT source. New numerical
        // native contacts cannot rederive that order from their endpoint chords.
        // Preserve the surviving old departure cycle before importing its cells.
        for (node, &site) in cells.graph.representatives.iter().enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "rounded representatives index the admitted literal site roster"
            )]
            let old = old_nodes[site as usize];
            let Some(old) = old else {
                continue;
            };
            let expected = self.incident_darts(old).collect::<Vec<_>>();
            if expected.len() <= 2 {
                continue;
            }
            let mut actual = Vec::new();
            let mut guard = false;
            for dart in cells.incident_darts(node as u32) {
                let mut previous = None;
                for item in cells.span_inputs((dart / 2) as usize) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "rounded span uses index their original staged inputs"
                    )]
                    let origin = previous_darts[item.input];
                    let Some(origin) = origin else {
                        guard = true;
                        continue;
                    };
                    let origin = origin ^ (dart & 1) ^ u32::from(item.reversed);
                    if previous.is_some_and(|previous| previous != origin) {
                        return Ok(None);
                    }
                    previous = Some(origin);
                }
                actual.push(previous);
            }
            if guard {
                let [window] = windows else {
                    return Ok(None);
                };
                let point = staged_point(&sites, site);
                if !literal_sides(point, *window, ALL_LITERAL_SIDES).any(|(_, matches)| matches) {
                    return Ok(None);
                }
                // Complete native contacts kept every surviving departure
                // inside the rectangle. Its literal guard rays delimit that
                // closed sector; incidence admission rejects chord overlaps.
                // Native departure order still belongs to the old fan below.
            }
            if !retained_fan_matches(&expected, &actual) {
                return Ok(None);
            }
        }
        drop(previous_darts);
        let Ok(WindowLabels { parents, spans }) = WindowLabels::inherit(&cells, &staged, areal)
        else {
            return Ok(None);
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "rounded representatives index the parallel selected and old-node columns"
        )]
        let labels = |&node: &u32| (selected_nodes[node as usize], old_nodes[node as usize]);
        let (nodes, old_nodes) = cells.graph.representatives.iter().map(labels).unzip();
        Ok(Some(CurrentSourceDrawing::Restricted(Box::new(
            RestrictedSourceDrawing {
                domains: intersect_domains(&self.domains, &window_index),
                cells,
                sites,
                inputs: staged
                    .into_iter()
                    .map(|input| Input {
                        nodes: input.nodes,
                        native: input.native,
                    })
                    .collect(),
                spans,
                nodes,
                parents,
                old_nodes,
            },
        ))))
    }

    /// Attach a prepared child to the same base sampler, dropping old derived cells.
    pub(in crate::geometry::space_conversion::regions) fn restrict_current(
        mut self,
        drawing: CurrentSourceDrawing,
    ) -> (Self, Vec<Option<u32>>) {
        let (domains, cells, sites, inputs, spans, nodes, parents, old_nodes) = match drawing {
            CurrentSourceDrawing::GeometryEmpty => {
                let old_nodes = (0..self.node_count())
                    .map(|node| Some(node as u32))
                    .collect();
                self.domains.clear();
                self.parents.fill(None);
                self.spans.fill(false);
                self.nodes.fill(false);
                let catalog = self.source.source_catalog();
                for site in &mut self.sites {
                    site.requests
                        .requests
                        .retain(|request| catalog.source_polygon(request.root()).is_some());
                }
                return (self, old_nodes);
            },
            CurrentSourceDrawing::Restricted(drawing) => {
                let RestrictedSourceDrawing {
                    domains,
                    cells,
                    sites,
                    inputs,
                    spans,
                    nodes,
                    parents,
                    old_nodes,
                } = *drawing;
                (
                    domains, cells, sites, inputs, spans, nodes, parents, old_nodes,
                )
            },
        };
        let Self { source, .. } = self;
        (
            Self {
                source,
                domains,
                cells,
                sites,
                inputs,
                parents,
                spans,
                nodes,
                both_banks: false,
            },
            old_nodes,
        )
    }
}

/// Match native departure identity, including the sector bounded by new guards.
///
/// Without guards the source cycle is rotation invariant. A guard sector gives
/// a linear anchor: retained native departures must form the same single block
/// between discarded old departures and between the new literal guard rays.
fn retained_fan_matches(expected: &[u32], actual: &[Option<u32>]) -> bool {
    let native = actual.iter().flatten().copied().collect::<Vec<_>>();
    let retained = native
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    let expected_native = expected
        .iter()
        .copied()
        .filter(|dart| retained.contains(dart))
        .collect::<Vec<_>>();
    if expected_native.len() != native.len() {
        return false;
    }
    let Some(&first) = native.first() else {
        return true;
    };
    if actual.iter().all(Option::is_some) {
        let Some(offset) = expected_native.iter().position(|&dart| dart == first) else {
            return false;
        };
        return expected_native
            .iter()
            .cycle()
            .skip(offset)
            .take(native.len())
            .copied()
            .eq(native);
    }
    let tagged = expected
        .iter()
        .map(|&dart| retained.contains(&dart).then_some(dart))
        .collect::<Vec<_>>();
    let block =
        |cycle: &[Option<u32>]| {
            let predecessors = cycle.last().into_iter().chain(cycle);
            let mut starts = cycle.iter().zip(predecessors).enumerate().filter_map(
                |(index, (dart, previous))| (dart.is_some() && previous.is_none()).then_some(index),
            );
            let start = starts.next()?;
            if starts.next().is_some() {
                return None;
            }
            Some(
                cycle
                    .iter()
                    .cycle()
                    .skip(start)
                    .take(cycle.len())
                    .take_while(|dart| dart.is_some())
                    .flatten()
                    .copied()
                    .collect::<Vec<_>>(),
            )
        };
    matches!((block(&tagged), block(actual)), (Some(expected), Some(actual)) if expected == actual)
}

/// Includes all four literal sides, in west, south, east, north order.
const ALL_LITERAL_SIDES: u8 = 0b1111;

/// Test the nominated sides' written ordinates without inferring native contact.
/// A corner (or a degenerate axis) can match more than one side.
/// Keep the first exact station receipt and add the roles from its aliases.
/// A different literal at the same station declines the entire cut row.
fn coalesce_cut_roles(
    cuts: &mut Vec<Cut>,
    mut same_station: impl FnMut(&SphericalCarrierStation, &SphericalCarrierStation) -> Result<bool>,
) -> Result<bool> {
    let mut settled = Ok(true);
    cuts.dedup_by(|later, first| {
        if !matches!(settled, Ok(true)) {
            return false;
        }
        match same_station(&first.station, &later.station) {
            Ok(false) => false,
            Ok(true) if first.point == later.point => {
                first.sides |= later.sides;
                true
            },
            verdict => {
                settled = verdict.map(|_| false);
                false
            },
        }
    });
    settled
}

fn literal_sides(point: Point, bounds: Bounds, mask: u8) -> impl Iterator<Item = (usize, bool)> {
    [
        (point.x, bounds.minx()),
        (point.y, bounds.miny()),
        (point.x, bounds.maxx()),
        (point.y, bounds.maxy()),
    ]
    .into_iter()
    .enumerate()
    .filter(move |(side, _)| mask & (1 << side) != 0)
    .map(|(side, (coordinate, value))| (side, same_topological_coordinate(coordinate, value)))
}

/// Prepare closed membership and overlap over declared literal source windows.
fn window_union_index(
    windows: &[Bounds],
) -> crate::geometry::BulkRTree<rstar::primitives::Rectangle<[f64; 2]>> {
    crate::geometry::BulkRTree::bulk_load_with_params(
        windows
            .iter()
            .filter(|window| window.minx() <= window.maxx() && window.miny() <= window.maxy())
            .map(|window| {
                rstar::primitives::Rectangle::from_corners([window.minx(), window.miny()], [
                    window.maxx(),
                    window.maxy(),
                ])
            })
            .collect(),
    )
}

/// Recognize a rectangle union equal to one of its supplied members.
fn single_window_union(windows: &[Bounds]) -> Option<Bounds> {
    let mut union = *windows.first()?;
    for window in windows {
        if ![window.minx(), window.miny(), window.maxx(), window.maxy()]
            .into_iter()
            .all(f64::is_finite)
            || window.minx() > window.maxx()
            || window.miny() > window.maxy()
        {
            return None;
        }
        union = Bounds::new_raw(
            union.minx().min(window.minx()),
            union.miny().min(window.miny()),
            union.maxx().max(window.maxx()),
            union.maxy().max(window.maxy()),
        );
    }
    windows.contains(&union).then_some(union)
}

/// Intersect declared current domains without scanning every requested window.
fn intersect_domains(
    current: &[Bounds],
    requested: &crate::geometry::BulkRTree<rstar::primitives::Rectangle<[f64; 2]>>,
) -> Vec<Bounds> {
    let mut domains = Vec::new();
    for domain in current {
        let envelope = rstar::AABB::from_corners([domain.minx(), domain.miny()], [
            domain.maxx(),
            domain.maxy(),
        ]);
        for window in requested.locate_in_envelope_intersecting(envelope) {
            let lower = window.lower();
            let upper = window.upper();
            domains.push(Bounds::new_raw(
                domain.minx().max(lower[0]),
                domain.miny().max(lower[1]),
                domain.maxx().min(upper[0]),
                domain.maxy().min(upper[1]),
            ));
        }
    }
    domains.sort_unstable_by(|a, b| {
        a.minx()
            .total_cmp(&b.minx())
            .then(a.miny().total_cmp(&b.miny()))
            .then(a.maxx().total_cmp(&b.maxx()))
            .then(a.maxy().total_cmp(&b.maxy()))
    });
    domains.dedup();
    domains
}

/// Preserve an existing current site and its literal input/field authority once.
fn intern_old(
    source: &SphericalWindowSource,
    node: u32,
    sites: &mut Vec<Site>,
    old_nodes: &mut Vec<Option<u32>>,
    ids: &mut BTreeMap<u32, u32>,
    selected: &mut Vec<bool>,
) -> Result<u32> {
    if let Some(&id) = ids.get(&node) {
        return Ok(id);
    }
    let old = source.site(node);
    let id = u32::try_from(sites.len()).map_err(|_| ResourceError::SizeOverflow)?;
    sites.push(Site {
        point: old.point,
        requests: RequestRowInput {
            axes: old.requests.axes,
            requests: old.requests.requests.clone(),
        },
        origin: old.origin.clone(),
        physical: sites.len(),
    });
    old_nodes.push(Some(node));
    selected.push(false);
    ids.insert(node, id);
    Ok(id)
}

/// Literal coordinate of a node issued while staging the current drawing.
#[expect(
    clippy::indexing_slicing,
    reason = "current input and guard IDs index the same staged site roster"
)]
const fn staged_point(sites: &[Site], node: u32) -> Point {
    sites[node as usize].point
}

/// Retain a native interior contact without acquiring original endpoint authority.
fn intern_cut(
    source: &SphericalWindowSource,
    carrier: &Carrier,
    cut: &Cut,
    sites: &mut Vec<Site>,
    old_nodes: &mut Vec<Option<u32>>,
    old: &mut BTreeMap<u32, u32>,
    contacts: &mut [Option<u32>],
    selected: &mut Vec<bool>,
) -> Result<u32> {
    #[expect(
        clippy::indexing_slicing,
        reason = "native contact IDs were issued by this same sweep"
    )]
    let contact = match cut.site {
        CutSite::Old(node) => return intern_old(source, node, sites, old_nodes, old, selected),
        CutSite::Contact(contact) => &mut contacts[contact],
    };
    if let Some(id) = *contact {
        return Ok(id);
    }
    let mut requests = Vec::new();
    for (root, interval) in super::super::coalesced_intervals(
        source
            .source
            .source_intervals((carrier.base_span as u32).wrapping_mul(2))?,
    ) {
        let curve = crate::geometry::SourceCurve::<GeodesicMetric>::from_root(
            source
                .source
                .source_catalog()
                .source_root(root)
                .expect("the retained original root"),
            None,
        )?;
        requests.push(RootRequest::projected_with_work(
            root,
            ExactRational::from_f64(
                curve
                    .projection_parameter(cut.point)?
                    .clamp(interval[0], interval[1]),
            ),
            SourceParameterUncertainty::Unqualified,
            &mut Unmetered,
        )?);
    }
    let id = u32::try_from(sites.len()).map_err(|_| ResourceError::SizeOverflow)?;
    sites.push(Site {
        point: cut.point,
        requests: RequestRowInput {
            axes: source
                .site(source.span_endpoint(carrier.span, false))
                .requests
                .axes,
            requests,
        },
        origin: SiteOrigin::Span {
            span: carrier.base_span,
            receipt: SpanSiteReceipt::Station(cut.station.clone()),
        },
        physical: sites.len(),
    });
    old_nodes.push(None);
    selected.push(false);
    *contact = Some(id);
    Ok(id)
}
