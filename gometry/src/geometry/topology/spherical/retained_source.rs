//! Feature and member selection over one original spherical atlas.
//!
//! Semantic traversal borrows the original event graph. Computational
//! face hosts borrow the same atlas but keep their own namespace.

mod rectangle;
use std::cmp::Ordering;
use std::sync::Arc;

pub(crate) use rectangle::{SphericalRectangleQuery, SphericalRectangleSource};

use super::cells::OriginalCells;
use super::decomposition::original::{OriginalCell, SpanNominations};
use super::selected_complex::SphericalSourceBinding;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::OriginalSphericalAngle;
use crate::geographic::spherical_angles::predicates::{
    ArcContact, Direction, OriginalDirection, ShortBandMembership, WallDirection,
};
use crate::geometry::graph::support::{
    CellSupport, OriginalSupport, PolygonMembership, RowSupport,
};
use crate::geometry::graph::{CellSelection, CellTopology, SelectedLayout, selected_layout};
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::{RequestRowInput, RootId};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::{
    Bounds, CoordinateAxes, ExactDyadic, ExactRational, GeometryErrorKind, OverlayOp, Point, Shape,
    TopologyDomain, same_topological_coordinate,
};

/// Original cells together with the feature and polygon labels for this scope.
pub(in crate::geometry) struct RetainedSphericalSource {
    cells: OriginalCells,
    support: OriginalSupport,
}

/// One exact bound in this source's computational atlas. A strict wall
/// contact is retained separately from any numerical execution station.
#[derive(Clone)]
enum AtlasBound {
    Port(u32),
    Wall(Arc<WallDirection>),
    /// A station deliberately issued on the even semantic carrier itself.
    /// Window wall contacts are never converted into this variant.
    Probe(ExactRational),
}

/// One strict prescribed contact on a named computational piece. Its
/// algebraic direction supplies identity and order in that piece's clock.
#[derive(Clone)]
pub(in crate::geometry) struct SphericalWindowContact {
    dart: u32,
    direction: Arc<WallDirection>,
}

/// The geometry of a side contact, preceding selection of a bank spelling.
#[derive(Clone)]
pub(in crate::geometry) enum OriginalWindowSite {
    Port(u32),
    Interior(SphericalWindowContact),
}

/// A wall in the physical normal frame. Meridian direction names the forward
/// equatorial branch; the opposite longitude is not the same finite wall.
#[derive(Clone, Copy)]
enum WindowWall<'a> {
    Parallel(&'a OriginalSphericalAngle),
    Meridian(&'a OriginalDirection),
}

/// Original angular walls of one short longitude bank. The index of a
/// prepared end remains the native-coordinate side even on reversed axes.
struct WindowBand {
    meridians: [OriginalDirection; 2],
    parallels: [OriginalDirection; 2],
    pole_sides: u8,
    reverses_longitude: bool,
    reverses_latitude: bool,
    singleton: bool,
}

impl WindowBand {
    fn new(source: &RetainedSphericalSource, bounds: Bounds) -> Result<Self> {
        let frame = source.sources().spherical_frame();
        Self::in_frame(source, frame, bounds)
    }

    /// The generated chart boundary is one physical meridian, not two stored
    /// longitude samples. Express the half turn exactly even in a radian CRS;
    /// native ±π records still use their own original angles, not this wall.
    fn chart_cut(source: &RetainedSphericalSource) -> Result<Self> {
        let frame = source.sources().spherical_frame();
        let wall = GeographicFrame::try_new_with_orientation(
            GeographicFrame::crs84().longitude().unit(),
            frame.latitude_unit(),
            frame.prime_meridian_radians(),
            frame.orientation(),
        )
        .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        Self::in_frame(
            source,
            wall,
            Bounds::new_raw(-180.0, -frame.pole(), -180.0, frame.pole()),
        )
    }

    fn in_frame(
        source: &RetainedSphericalSource,
        frame: GeographicFrame,
        bounds: Bounds,
    ) -> Result<Self> {
        let predicates = source.cells.atlas.events().predicates();
        let equator = |x| predicates.original(frame, Point::new_raw_xy(x, 0.0));
        let latitude = |y| predicates.original(frame, Point::new_raw_xy(0.0, y));
        Ok(Self {
            meridians: [equator(bounds.minx())?, equator(bounds.maxx())?],
            parallels: [latitude(bounds.miny())?, latitude(bounds.maxy())?],
            pole_sides: (u8::from(frame.is_pole_latitude(bounds.miny())) << 1)
                | (u8::from(frame.is_pole_latitude(bounds.maxy())) << 3),
            reverses_longitude: frame.longitude_orientation_sign().is_sign_negative(),
            reverses_latitude: frame.latitude_orientation_sign().is_sign_negative(),
            singleton: same_topological_coordinate(bounds.minx(), bounds.maxx()),
        })
    }

    fn wall(&self, side: usize) -> WindowWall<'_> {
        match side {
            0 => WindowWall::Meridian(&self.meridians[0]),
            1 => WindowWall::Parallel(self.parallels[0].site().latitude()),
            2 => WindowWall::Meridian(&self.meridians[1]),
            3 => WindowWall::Parallel(self.parallels[1].site().latitude()),
            _ => unreachable!("four window sides"),
        }
    }

    /// None outside, Some(0) strictly inside, otherwise all finite sides
    /// touched. Independent receipts of a corner have the same mask.
    fn contact_sides(
        &self,
        compare_latitude: impl Fn(&OriginalSphericalAngle) -> Result<ExactSign>,
        longitude_sides: impl FnOnce([&OriginalDirection; 2], bool) -> Result<Option<[bool; 2]>>,
    ) -> Result<Option<u8>> {
        let [first, last] = self.parallels.each_ref();
        let [south, north] = if self.reverses_latitude {
            [last, first]
        } else {
            [first, last]
        };
        let lower = compare_latitude(south.site().latitude())?;
        let upper = compare_latitude(north.site().latitude())?;
        if lower == ExactSign::Negative || upper == ExactSign::Positive {
            return Ok(None);
        }
        let mut latitude = [lower == ExactSign::Zero, upper == ExactSign::Zero];
        if self.reverses_latitude {
            latitude.reverse();
        }
        let latitude_sides = (u8::from(latitude[0]) << 1) | (u8::from(latitude[1]) << 3);
        if latitude_sides & self.pole_sides != 0 {
            // Both meridian walls meet at the pole; neither owns its spelling.
            return Ok(Some(latitude_sides | 0b0101));
        }
        let mut meridians = self.meridians.each_ref();
        if self.reverses_longitude {
            meridians.reverse();
        }
        let Some(mut longitude) = longitude_sides(meridians, self.singleton)? else {
            return Ok(None);
        };
        if self.reverses_longitude {
            longitude.reverse();
        }
        Ok(Some(
            latitude_sides | u8::from(longitude[0]) | (u8::from(longitude[1]) << 2),
        ))
    }
}

struct BandContacts {
    /// Ordered, settled stations on the computational traversal.
    points: Vec<(AtlasBound, u8)>,
    /// Finite sides containing the open interval between successive stations.
    coincident: Vec<u8>,
}

/// Closed traversal bounds on the even semantic carrier. Reversing a use
/// swaps these bounds; it never complements the underlying clock.
#[derive(Clone)]
pub(in crate::geometry) struct SphericalCarrierBounds {
    original: Arc<RetainedSphericalSource>,
    span: usize,
    directed: [AtlasBound; 2],
}

/// An atlas-issued exact station on one immutable even semantic carrier.
/// The station can be compared and nominated without publishing it as XY.
#[derive(Clone)]
pub(in crate::geometry) struct SphericalCarrierStation {
    span: usize,
    bound: AtlasBound,
}

impl SphericalCarrierStation {
    pub(in crate::geometry) const fn span(&self) -> usize {
        self.span
    }

    /// Translate a retained port through its original atlas. A computational
    /// cut, rational probe or strict wall contact grants no semantic node.
    pub(in crate::geometry) fn semantic_node(
        &self,
        source: &RetainedSphericalSource,
    ) -> Option<u32> {
        match self.bound {
            AtlasBound::Port(node) => source.semantic_node(node),
            AtlasBound::Wall(_) | AtlasBound::Probe(_) => None,
        }
    }
}

impl SphericalCarrierBounds {
    /// Source authority for this retained interval.
    pub(in crate::geometry) fn original(&self) -> &RetainedSphericalSource {
        &self.original
    }

    pub(in crate::geometry) const fn span(&self) -> usize {
        self.span
    }

    pub(in crate::geometry) fn stations(&self) -> [SphericalCarrierStation; 2] {
        self.directed.clone().map(|bound| SphericalCarrierStation {
            span: self.span,
            bound,
        })
    }

    pub(in crate::geometry) fn compare_bounds(&self) -> Result<Ordering> {
        let [first, last] = &self.directed;
        first.compare_on(last, &self.original, self.span)
    }

    /// Compare in traversal order against a contact on the same semantic
    /// carrier. The receipt, rather than its execution station, owns ties.
    pub(in crate::geometry) fn against_station(
        &self,
        station: &SphericalCarrierStation,
    ) -> Result<[Ordering; 2]> {
        debug_assert_eq!(station.span, self.span);
        let [first, last] = &self.directed;
        Ok([
            first.compare_on(&station.bound, &self.original, self.span)?,
            last.compare_on(&station.bound, &self.original, self.span)?,
        ])
    }

    /// Reverse traversal over the same semantic station domain.
    pub(in crate::geometry) fn reversed(&self) -> Self {
        let mut result = self.clone();
        result.directed.reverse();
        result
    }

    /// Split at an already settled bound strictly inside this directed use.
    /// A rounded nominee cannot split or widen the retained source interval.
    #[cfg(test)]
    fn split_at(&self, bound: AtlasBound) -> Result<Option<[Self; 2]>> {
        let [first, last] = &self.directed;
        let before = first.compare_on(&bound, &self.original, self.span)?;
        let after = bound.compare_on(last, &self.original, self.span)?;
        if before == Ordering::Equal || before != after {
            return Ok(None);
        }
        Ok(Some([
            Self {
                directed: [first.clone(), bound.clone()],
                ..self.clone()
            },
            Self {
                directed: [bound, last.clone()],
                ..self.clone()
            },
        ]))
    }

    /// Difference in order from a probe on the even semantic clock, in
    /// traversal endpoint order. This does not choose a sampler station.
    pub(in crate::geometry) fn against_probe(
        &self,
        probe: &ExactRational,
    ) -> Result<[Ordering; 2]> {
        let [first, last] = &self.directed;
        Ok([
            first.against_probe(&self.original, self.span, probe)?,
            last.against_probe(&self.original, self.span, probe)?,
        ])
    }

    /// Restrict by closed absolute probes on the even carrier clock.
    /// An existing bound wins on equality and keeps its original receipt.
    #[cfg(test)]
    pub(in crate::geometry) fn intersect_probes(
        &self,
        [a, b]: [&ExactRational; 2],
    ) -> Result<Option<Self>> {
        let [low, high] = if a.try_cmp(b)?.is_gt() {
            [b, a]
        } else {
            [a, b]
        };
        let descending = self.compare_bounds()?.is_gt();
        let ascending = |[a, b]: [Ordering; 2]| if descending { [b, a] } else { [a, b] };
        let [low_to_start, low_to_end] = ascending(self.against_probe(low)?);
        let [high_to_start, high_to_end] = ascending(self.against_probe(high)?);
        if low_to_end.is_lt() || high_to_start.is_gt() {
            return Ok(None);
        }
        let mut result = self.clone();
        let [first, last] = &mut result.directed;
        let [start, end] = if descending {
            [last, first]
        } else {
            [first, last]
        };
        if low_to_start.is_lt() {
            *start = AtlasBound::Probe(low.clone());
        }
        if high_to_end.is_gt() {
            *end = AtlasBound::Probe(high.clone());
        }
        Ok(Some(result))
    }

    /// Restrict between two stations of a retained traversal. `None` means
    /// reuse this exact endpoint; a supplied station must lie on the use.
    pub(in crate::geometry) fn restrict_stations(
        &self,
        stations: [Option<ExactRational>; 2],
    ) -> Result<Option<Self>> {
        let mut result = self.clone();
        let ascending = self.compare_bounds()?.is_le();
        let [first, last] = &self.directed;
        for (bound, station) in result.directed.iter_mut().zip(stations) {
            let Some(station) = station else { continue };
            let order = self.against_probe(&station)?;
            let mut ascending_order = order;
            if !ascending {
                ascending_order.reverse();
            }
            if ascending_order[0].is_gt() || ascending_order[1].is_lt() {
                return Ok(None);
            }
            *bound = match order {
                [Ordering::Equal, _] => first.clone(),
                [_, Ordering::Equal] => last.clone(),
                _ => AtlasBound::Probe(station),
            };
        }
        Ok(Some(result))
    }

    /// Compose a sampler restriction. A local endpoint retains its exact
    /// receipt even if the station used to execute it is only a nomination.
    pub(in crate::geometry) fn restrict_execution(
        &self,
        local: [&ExactRational; 2],
        execution: &[ExactRational; 2],
    ) -> Result<Self> {
        let [first, last] = local;
        let [start, end] = execution;
        let probe = |parameter: &ExactRational, execution: &ExactRational| {
            (!parameter.is_zero() && !parameter.is_one()).then(|| execution.clone())
        };
        let probes = [probe(first, start), probe(last, end)];
        let mut restriction = self.restrict_stations(probes)?.ok_or_else(|| {
            GeometryErrorKind::message("sample station leaves the exact spherical carrier use")
        })?;
        let [first, last] = &self.directed;
        for (bound, parameter) in restriction.directed.iter_mut().zip(local) {
            if parameter.is_zero() {
                *bound = first.clone();
            } else if parameter.is_one() {
                *bound = last.clone();
            }
        }
        Ok(restriction)
    }

    /// Choose a numerical station strictly between the exact traversal
    /// bounds. Bisection narrows the probe domain, never either bound.
    pub(in crate::geometry) fn interior_nomination(&self) -> Result<Option<ExactRational>> {
        let order = self.compare_bounds()?;
        if order.is_eq() {
            return Ok(None);
        }
        let mut low = ExactRational::zero();
        let mut high = ExactRational::one();
        loop {
            let probe = low.try_midpoint(&high)?;
            let [a, b] = self.against_probe(&probe)?;
            let [lower, upper] = if order.is_lt() { [a, b] } else { [b, a] };
            if lower.is_lt() && upper.is_gt() {
                return Ok(Some(probe));
            }
            if lower.is_ge() {
                low = probe;
            } else {
                high = probe;
            }
        }
    }
}

impl AtlasBound {
    /// Identify a literal carrier end through the port's semantic ancestry.
    fn carrier_end(&self, original: &RetainedSphericalSource, span: usize) -> Option<usize> {
        let Self::Port(port) = self else {
            return None;
        };
        let node = original.semantic_node(*port)?;
        original
            .span_nodes(span)
            .into_iter()
            .position(|end| end == node)
    }

    fn against_probe(
        &self,
        original: &RetainedSphericalSource,
        span: usize,
        probe: &ExactRational,
    ) -> Result<Ordering> {
        // These bounds are admitted on the closed minor carrier. Do not
        // extrapolate its oriented probe plane beyond the admitted arc.
        if probe.try_cmp(&ExactRational::zero())?.is_lt() {
            return Ok(Ordering::Greater);
        }
        if probe.try_cmp(&ExactRational::one())?.is_gt() {
            return Ok(Ordering::Less);
        }
        if let Some(end) = self.carrier_end(original, span) {
            return Ok(match end {
                0 if probe.is_zero() => Ordering::Equal,
                0 => Ordering::Less,
                _ if probe.is_one() => Ordering::Equal,
                _ => Ordering::Greater,
            });
        }
        let atlas = &original.cells.atlas;
        let events = atlas.events();
        let predicates = events.predicates();
        let port;
        let direction = match self {
            Self::Probe(station) => return station.try_cmp(probe),
            Self::Port(node) => {
                port = predicates.wall_direction(atlas.direction(*node))?;
                &port
            },
            Self::Wall(direction) => direction,
        };
        let ends = original.span_nodes(span).map(|node| events.direction(node));
        Ok(sign_order(
            predicates.compare_wall_probe(ends, direction, probe)?,
        ))
    }

    fn compare_on(
        &self,
        other: &Self,
        original: &RetainedSphericalSource,
        span: usize,
    ) -> Result<Ordering> {
        let atlas = &original.cells.atlas;
        if let (Self::Port(first), Self::Port(last)) = (self, other) {
            return atlas.compare_carrier_ports(span, [*first, *last]);
        }
        let predicates = atlas.events().predicates();
        let endpoints = original
            .span_nodes(span)
            .map(|node| atlas.events().direction(node));
        match (self, other) {
            (_, Self::Probe(probe)) => self.against_probe(original, span, probe),
            (Self::Probe(probe), _) => Ok(other.against_probe(original, span, probe)?.reverse()),
            (Self::Wall(a), Self::Wall(b)) => {
                // A contact loan and its clones share one exact direction.
                if Arc::ptr_eq(a, b) {
                    return Ok(Ordering::Equal);
                }
                predicates.compare_wall_stations(endpoints, a, b)
            },
            // A semantic carrier endpoint has a known projective clock. Use
            // its transverse station plane rather than normalizing the endpoint
            // and comparing two almost equal projections along the carrier.
            (Self::Port(_), Self::Wall(_)) if let Some(end) = self.carrier_end(original, span) => {
                let clock = if end == 0 {
                    ExactRational::zero()
                } else {
                    ExactRational::one()
                };
                Ok(other.against_probe(original, span, &clock)?.reverse())
            },
            (Self::Wall(_), Self::Port(_)) if let Some(end) = other.carrier_end(original, span) => {
                let clock = if end == 0 {
                    ExactRational::zero()
                } else {
                    ExactRational::one()
                };
                self.against_probe(original, span, &clock)
            },
            (Self::Port(port), Self::Wall(wall)) => predicates.compare_wall_stations(
                endpoints,
                &predicates.wall_direction(atlas.direction(*port))?,
                wall,
            ),
            (Self::Wall(wall), Self::Port(port)) => predicates.compare_wall_stations(
                endpoints,
                wall,
                &predicates.wall_direction(atlas.direction(*port))?,
            ),
            (Self::Port(_), Self::Port(_)) => unreachable!("handled exact atlas ports"),
        }
    }
}

impl RetainedSphericalSource {
    /// Enclose a range of the even carrier sampler, including its numerical
    /// angular evaluation. Literal endpoint spellings are a separate cover.
    pub(in crate::geometry) fn sampler_cover(
        &self,
        span: usize,
        parameters: Interval,
    ) -> Result<Option<Vec<Bounds>>> {
        let Some(components) = self.carrier_component_bounds(span)? else {
            return Ok(None);
        };
        crate::geographic::original_carrier_coordinate_cover(
            self.sources().spherical_frame(),
            components,
            parameters,
        )
    }

    /// Outward endpoint components at one common positive scale for this
    /// semantic span. No rounded direction is used as an incidence witness.
    pub(in crate::geometry) fn carrier_component_bounds(
        &self,
        span: usize,
    ) -> Result<Option<[[Interval; 3]; 2]>> {
        let events = self.cells.atlas.events();
        let endpoints = self.span_nodes(span).map(|node| events.direction(node));
        events.predicates().carrier_component_bounds(endpoints)
    }

    /// Cover the raw computational sampler on its own projective clock.
    pub(in crate::geometry) fn computational_sampler_cover(
        &self,
        dart: u32,
        parameters: Interval,
    ) -> Result<Option<Vec<Bounds>>> {
        let atlas = &self.cells.atlas;
        let endpoints = atlas
            .window_carrier(dart)
            .0
            .map(|node| atlas.direction(node));
        let Some(components) = atlas
            .events()
            .predicates()
            .carrier_component_bounds(endpoints)?
        else {
            return Ok(None);
        };
        crate::geographic::original_carrier_coordinate_cover(
            self.sources().spherical_frame(),
            components,
            parameters,
        )
    }

    /// Embed an actual rational geometry station in the same comparison
    /// domain as algebraic spherical receipts.
    pub(in crate::geometry) fn rational_station(
        &self,
        span: usize,
        parameter: ExactRational,
    ) -> SphericalCarrierStation {
        let bound = if parameter.is_zero() || parameter.is_one() {
            AtlasBound::Port(self.span_endpoint(span, parameter.is_one()))
        } else {
            AtlasBound::Probe(parameter)
        };
        SphericalCarrierStation { span, bound }
    }

    /// Compare a numerical sample in the original clock without lending it
    /// the provenance of an authored endpoint, even at zero or one.
    pub(in crate::geometry) const fn probe_station(
        &self,
        span: usize,
        parameter: ExactRational,
    ) -> SphericalCarrierStation {
        SphericalCarrierStation {
            span,
            bound: AtlasBound::Probe(parameter),
        }
    }

    /// Find the unique exact latitude contact on a semantic original span.
    ///
    /// Uses the same endpoint directions as its even native execution clock.
    /// The caller owns whole-branch and longitude qualification.
    pub(in crate::geometry) fn latitude_station(
        &self,
        span: usize,
        latitude: &ExactRational,
    ) -> Result<Option<SphericalCarrierStation>> {
        let events = self.cells.atlas.events();
        let nodes = self.span_nodes(span);
        let frame = self.sources().spherical_frame();
        let angle = OriginalSphericalAngle::latitude_native(frame, latitude)?
            .try_scale(&ExactRational::from_f64(frame.latitude_orientation_sign()))?;
        let Some(mut contacts) = events
            .predicates()
            .parallel_wall_contacts(nodes.map(|node| events.direction(node)), &angle)?
        else {
            return Ok(None);
        };
        if contacts.len() != 1 {
            return Ok(None);
        }
        let (contact, role) = contacts.pop().expect("one admitted latitude contact");
        let bound = match role {
            ArcContact::First => AtlasBound::Port(nodes[0]),
            ArcContact::Last => AtlasBound::Port(nodes[1]),
            ArcContact::Interior => AtlasBound::Wall(Arc::new(contact)),
            ArcContact::Outside => return Ok(None),
        };
        Ok(Some(SphericalCarrierStation { span, bound }))
    }

    /// Visit exact contacts on a named original carrier, without inserting
    /// computational cut sites into the current drawing's topology.
    pub(in crate::geometry) fn visit_semantic_window_contacts(
        &self,
        span: usize,
        bounds: Bounds,
        visit: impl FnMut(SphericalCarrierStation, u8) -> Result<()>,
    ) -> Result<()> {
        self.visit_semantic_window_band(span, bounds, visit, |_, _| Ok(()))
    }

    /// Visit the contacts of one lower window side. Only a coincident carrier
    /// needs the other side equations to delimit its finite overlap.
    pub(in crate::geometry) fn visit_semantic_lower_window_side(
        &self,
        span: usize,
        bounds: Bounds,
        axis: usize,
        mut visit: impl FnMut(SphericalCarrierStation) -> Result<()>,
    ) -> Result<()> {
        let mask = 1 << axis;
        let nodes = self.span_nodes(span);
        let mut roots = None;
        for (bank, _) in self.window_banks(bounds) {
            let band = WindowBand::new(self, bank)?;
            if roots.is_none() {
                roots = self.carrier_wall_contacts(nodes, band.wall(axis))?;
                if roots.is_none() {
                    return self.visit_semantic_window_contacts(span, bounds, |station, sides| {
                        if sides & mask != 0 {
                            visit(station)?;
                        }
                        Ok(())
                    });
                }
            }
            if let Some(roots) = &roots {
                for bound in roots {
                    if self.band_sides(&band, bound, Some(axis))? & mask != 0 {
                        visit(SphericalCarrierStation {
                            span,
                            bound: bound.clone(),
                        })?;
                    }
                }
            }
            if axis == 0 {
                break;
            }
        }
        Ok(())
    }

    /// Split an admitted window into short native longitude banks in order.
    /// The mask keeps the authored south and north walls in every bank, and
    /// identifies the real west and east walls rather than conditioning cuts.
    pub(in crate::geometry) fn window_banks(
        &self,
        bounds: Bounds,
    ) -> impl Iterator<Item = (Bounds, u8)> + use<> {
        Self::banks_in_frame(self.sources().spherical_frame(), bounds)
    }

    fn banks_in_frame(
        frame: GeographicFrame,
        bounds: Bounds,
    ) -> impl Iterator<Item = (Bounds, u8)> {
        let quarter = frame.longitude().period() * 0.25;
        let mut west = bounds.minx();
        [-quarter, 0.0, quarter, bounds.maxx()]
            .into_iter()
            .scan(false, move |done, east| {
                if *done {
                    return None;
                }
                if east < west
                    || east > bounds.maxx()
                    || same_topological_coordinate(east, west)
                        && !same_topological_coordinate(bounds.minx(), bounds.maxx())
                {
                    return Some(None);
                }
                let bank = Bounds::new_raw(west, bounds.miny(), east, bounds.maxy());
                *done = same_topological_coordinate(east, bounds.maxx());
                let mask = 0b1010
                    | u8::from(same_topological_coordinate(west, bounds.minx()))
                    | (u8::from(*done) << 2);
                west = east;
                Some(Some((bank, mask)))
            })
            .flatten()
    }

    pub(in crate::geometry) fn visit_semantic_window_band(
        &self,
        span: usize,
        bounds: Bounds,
        mut visit: impl FnMut(SphericalCarrierStation, u8) -> Result<()>,
        mut overlap: impl FnMut([SphericalCarrierStation; 2], u8) -> Result<()>,
    ) -> Result<()> {
        let mut coincident: [Vec<[SphericalCarrierStation; 2]>; 4] =
            std::array::from_fn(|_| Vec::new());
        let nodes = self.span_nodes(span);
        // Conditioning meridians change the finite window, not either
        // parallel's intersection with this carrier. Share those loans.
        let mut parallels = None;
        for (bank, mask) in self.window_banks(bounds) {
            let band = WindowBand::new(self, bank)?;
            if parallels.is_none() {
                parallels = Some([
                    self.carrier_wall_contacts(nodes, band.wall(1))?,
                    self.carrier_wall_contacts(nodes, band.wall(3))?,
                ]);
            }
            let contacts = self.carrier_band_contacts(nodes, &band, parallels.as_ref())?;
            for (ends, sides) in contacts
                .points
                .array_windows::<2>()
                .zip(contacts.coincident)
            {
                for (side, pieces) in coincident.iter_mut().enumerate() {
                    if sides & mask & (1 << side) != 0 {
                        pieces.push(ends.each_ref().map(|(bound, _)| SphericalCarrierStation {
                            span,
                            bound: bound.clone(),
                        }));
                    }
                }
            }
            for (bound, sides) in contacts.points {
                let sides = sides & mask;
                if sides != 0 {
                    visit(SphericalCarrierStation { span, bound }, sides)?;
                }
            }
        }
        // Internal conditioning meridians can divide a single finite
        // parallel overlap. Rejoin only exact touching or overlapping uses,
        // in carrier order (which can run opposite to the band traversal).
        for (side, mut pieces) in coincident.into_iter().enumerate() {
            try_sort_by(&mut pieces, |a, b| self.compare_stations(&a[0], &b[0]))?;
            let mut pieces = pieces.into_iter();
            let Some(mut merged) = pieces.next() else {
                continue;
            };
            for [first, last] in pieces {
                if self.compare_stations(&merged[1], &first)?.is_lt() {
                    overlap(merged, 1 << side)?;
                    merged = [first, last];
                } else if self.compare_stations(&merged[1], &last)?.is_lt() {
                    merged[1] = last;
                }
            }
            overlap(merged, 1 << side)?;
        }
        Ok(())
    }

    pub(in crate::geometry) fn compare_stations(
        &self,
        a: &SphericalCarrierStation,
        b: &SphericalCarrierStation,
    ) -> Result<Ordering> {
        debug_assert_eq!(a.span, b.span);
        a.bound.compare_on(&b.bound, self, a.span)
    }

    pub(in crate::geometry) fn station_against(
        &self,
        station: &SphericalCarrierStation,
        probe: &ExactRational,
    ) -> Result<Ordering> {
        station.bound.against_probe(self, station.span, probe)
    }

    pub(in crate::geometry) fn nominate_station(
        &self,
        station: &SphericalCarrierStation,
    ) -> Result<ExactRational> {
        let events = self.cells.atlas.events();
        let predicates = events.predicates();
        let port;
        let contact = match &station.bound {
            AtlasBound::Probe(probe) => return Ok(probe.clone()),
            AtlasBound::Wall(contact) => contact,
            AtlasBound::Port(node) => {
                if let Some(end) = station.bound.carrier_end(self, station.span) {
                    return Ok(if end == 0 {
                        ExactRational::zero()
                    } else {
                        ExactRational::one()
                    });
                }
                port = predicates.wall_direction(self.cells.atlas.direction(*node))?;
                &port
            },
        };
        let endpoints = self
            .span_nodes(station.span)
            .map(|node| events.direction(node));
        let probes = predicates.prepare_wall_probes(endpoints, contact)?;
        nominate_station(probes.bracket, |probe| {
            Ok(sign_order((probes.compare)(probe)?))
        })
    }

    /// Order two strict contacts in the traversal that issued them. Different
    /// windows can issue the same contact through independent wall equations.
    #[expect(
        clippy::panic_in_result_fn,
        reason = "window settlement compares receipts within one piece bucket, keyed by the even dart of the issuing atlas"
    )]
    pub(in crate::geometry) fn compare_window_contacts(
        &self,
        a: &SphericalWindowContact,
        b: &SphericalWindowContact,
    ) -> Result<Ordering> {
        assert_eq!(a.dart, b.dart, "one computational contact traversal");
        let atlas = &self.cells.atlas;
        let (ends, _) = atlas.window_carrier(a.dart);
        atlas.events().predicates().compare_wall_stations(
            ends.map(|node| atlas.direction(node)),
            &a.direction,
            &b.direction,
        )
    }

    /// Compare the exact contact to an execution probe in the raw
    /// computational clock, independently of any semantic carrier's clock.
    pub(in crate::geometry) fn window_contact_against(
        &self,
        contact: &SphericalWindowContact,
        parameter: &ExactRational,
    ) -> Result<Ordering> {
        let atlas = &self.cells.atlas;
        let (ends, _) = atlas.window_carrier(contact.dart);
        Ok(sign_order(atlas.events().predicates().compare_wall_probe(
            ends.map(|node| atlas.direction(node)),
            &contact.direction,
            parameter,
        )?))
    }

    /// Choose a working clock value for one strict window contact. The
    /// caller separates nominees of neighboring exact contacts afterward.
    pub(in crate::geometry) fn nominate_window_contact(
        &self,
        contact: &SphericalWindowContact,
    ) -> Result<ExactRational> {
        let atlas = &self.cells.atlas;
        let (ends, _) = atlas.window_carrier(contact.dart);
        let probes = atlas
            .events()
            .predicates()
            .prepare_wall_probes(ends.map(|node| atlas.direction(node)), &contact.direction)?;
        nominate_station(probes.bracket, |probe| {
            Ok(sign_order((probes.compare)(probe)?))
        })
    }

    /// Numerical coordinate on a computational carrier, used for proof
    /// execution. Only a settled port can supply a literal semantic record.
    pub(in crate::geometry) fn sample_computational(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<Point> {
        let atlas = &self.cells.atlas;
        let (ends, _) = atlas.window_carrier(dart);
        let events = atlas.events();
        self.nominate_xy(
            events
                .predicates()
                .carrier_nomination(ends.map(|node| atlas.direction(node)), parameter)?,
        )
    }

    /// Invert a working coordinate to a sampler hint. This cannot establish
    /// geometric incidence or identify a retained station.
    pub(in crate::geometry) fn project_carrier(
        &self,
        computational: bool,
        dart: u32,
        point: Point,
    ) -> Result<f64> {
        let atlas = &self.cells.atlas;
        let events = atlas.events();
        let predicates = events.predicates();
        let endpoints = if computational {
            atlas
                .window_carrier(dart)
                .0
                .map(|node| atlas.direction(node))
        } else {
            let nodes = self.dart_nodes(dart);
            nodes.map(|node| events.direction(node))
        };
        let directions = predicates.minor_span_nomination(endpoints)?;
        let scale = directions
            .iter()
            .flatten()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("two carrier ends")
            .clone()
            .abs();
        let round = |direction: [ExactDyadic; 3]| -> Result<[f64; 3]> {
            let [x, y, z] = direction.map(|v| ExactRational::new(v, scale.clone())?.round());
            Ok([x?, y?, z?])
        };
        let [a, b] = directions.map(round);
        let query = self
            .sources()
            .spherical_frame()
            .spherical_direction(point)?;
        Ok(super::points::projection_parameter([a?, b?], query))
    }

    /// Invert the semantic sampler without losing its shared endpoint scale or
    /// a parameter near either end when the two recipes have unequal magnitude.
    /// This projects a working query, not an exact incidence witness.
    pub(in crate::geometry) fn project_semantic_execution(
        &self,
        dart: u32,
        point: Point,
    ) -> Result<ExactRational> {
        let events = self.cells.atlas.events();
        let ends = self.dart_nodes(dart);
        let [a, b] = events
            .predicates()
            .minor_span_nomination(ends.map(|node| events.direction(node)))?;
        let p = self
            .sources()
            .spherical_frame()
            .spherical_direction(point)?
            .map(ExactDyadic::from_f64);
        let cross =
            |[ax, ay, az]: &[ExactDyadic; 3], [bx, by, bz]: &[ExactDyadic; 3]| -> Result<_> {
                let lane = |a: &ExactDyadic, b: &ExactDyadic, c: &ExactDyadic, d: &ExactDyadic| {
                    a.try_product(b)?.try_subtract_ref(&c.try_product(d)?)
                };
                Ok([
                    lane(ay, bz, az, by)?,
                    lane(az, bx, ax, bz)?,
                    lane(ax, by, ay, bx)?,
                ])
            };
        let normal = cross(&a, &b)?;
        let weight = |cross: [ExactDyadic; 3]| {
            cross
                .iter()
                .zip(&normal)
                .try_fold(ExactDyadic::zero(), |sum, (a, b)| {
                    ExactDyadic::try_add_refs(&sum, &a.try_product(b)?)
                })
        };
        // Only the projected point's in-plane part contributes to these
        // triple products. The normal term cancels without forming that point.
        let last = weight(cross(&a, &p)?)?;
        let first = weight(cross(&p, &b)?)?;
        let total = ExactDyadic::try_add_refs(&first, &last)?;
        if total.is_zero() {
            return Ok(ExactRational::from_f64(0.5));
        }
        let value = ExactRational::new(last, total)?;
        if value.try_cmp(&ExactRational::zero())?.is_lt() {
            Ok(ExactRational::zero())
        } else if value.try_cmp(&ExactRational::one())?.is_gt() {
            Ok(ExactRational::one())
        } else {
            Ok(value)
        }
    }

    /// Compare a computational or semantic sampler station against a
    /// literal latitude without decoding the station's longitude/latitude.
    pub(in crate::geometry) fn compare_sample_latitude(
        &self,
        computational: bool,
        dart: u32,
        station: &ExactRational,
        latitude: f64,
    ) -> Result<Ordering> {
        let atlas = &self.cells.atlas;
        let events = atlas.events();
        let predicates = events.predicates();
        let endpoints = if computational {
            atlas
                .window_carrier(dart)
                .0
                .map(|node| atlas.direction(node))
        } else {
            let nodes = self.dart_nodes(dart);
            nodes.map(|node| events.direction(node))
        };
        let contact = predicates.wall_carrier_station(endpoints, station)?;
        self.compare_wall_latitude(&contact, latitude)
    }

    pub(in crate::geometry) fn compare_port_latitude(
        &self,
        node: u32,
        latitude: f64,
    ) -> Result<Ordering> {
        let atlas = &self.cells.atlas;
        let port = atlas
            .events()
            .predicates()
            .wall_direction(atlas.direction(node))?;
        self.compare_wall_latitude(&port, latitude)
    }

    pub(in crate::geometry) fn compare_contact_latitude(
        &self,
        contact: &SphericalWindowContact,
        latitude: f64,
    ) -> Result<Ordering> {
        self.compare_wall_latitude(&contact.direction, latitude)
    }

    fn compare_wall_latitude(&self, contact: &WallDirection, latitude: f64) -> Result<Ordering> {
        let predicates = self.cells.atlas.events().predicates();
        let frame = self.sources().spherical_frame();
        let wall = predicates.original(frame, Point::new_raw_xy(0.0, latitude))?;
        let order = sign_order(predicates.compare_wall_latitude(contact, wall.site().latitude())?);
        Ok(if frame.latitude_orientation_sign().is_sign_negative() {
            order.reverse()
        } else {
            order
        })
    }

    /// Only the generated whole-chart window has mathematical half-turn walls.
    /// A finite viewport instead names literal source longitudes.
    pub(in crate::geometry) fn is_chart_window(&self, bounds: Bounds) -> bool {
        let frame = self.sources().spherical_frame();
        let seam = frame.longitude().half_period();
        same_topological_coordinate(bounds.minx(), -seam)
            && same_topological_coordinate(bounds.maxx(), seam)
            && same_topological_coordinate(bounds.miny(), -frame.pole())
            && same_topological_coordinate(bounds.maxy(), frame.pole())
    }

    /// Native longitude sign for a computational port nominated at the chart
    /// cut. Zero denotes incidence with the meridian plane (including poles).
    pub(in crate::geometry) fn chart_port_side(&self, node: u32) -> Result<Ordering> {
        let atlas = &self.cells.atlas;
        let band = WindowBand::chart_cut(self)?;
        let side = atlas.events().predicates().orientation(
            Direction::Native([0.0, 0.0, 1.0]),
            Direction::Original(&band.meridians[0]),
            atlas.direction(node),
        )?;
        // Positive orientation is east of the cut, i.e. negative longitude
        // in an east-positive frame.
        let order = sign_order(side);
        Ok(if band.reverses_longitude {
            order
        } else {
            order.reverse()
        })
    }

    /// Visit the physical sides of a drawing window. The mask excludes
    /// conditioning meridians, never the two literal roles of a chart cut.
    pub(in crate::geometry) fn visit_drawing_window(
        &self,
        bounds: Bounds,
        mut visit_isolated: impl FnMut(u32, u8) -> Result<()>,
        mut visit_piece: impl FnMut(u32, &[(OriginalWindowSite, u8)], &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut visit = |band: WindowBand, mask| {
            self.visit_window_band(&band, mask, &mut visit_isolated, &mut visit_piece)
        };
        if self.is_chart_window(bounds) {
            return visit(WindowBand::chart_cut(self)?, 0b1111);
        }
        for (bank, mask) in self.window_banks(bounds) {
            visit(WindowBand::new(self, bank)?, mask)?;
        }
        Ok(())
    }

    /// Report finite coincident intervals by their two settled contact
    /// ordinals on the same piece and band.
    fn visit_window_band(
        &self,
        band: &WindowBand,
        mask: u8,
        mut visit_isolated: impl FnMut(u32, u8) -> Result<()>,
        mut visit_piece: impl FnMut(u32, &[(OriginalWindowSite, u8)], &[u8]) -> Result<()>,
    ) -> Result<()> {
        self.visit_band_isolated_contacts(band, |node, sides| visit_isolated(node, sides & mask))?;
        for span in 0..self.computational_topology().span_count() {
            let dart = u32::try_from(span)
                .ok()
                .and_then(|span| span.checked_mul(2))
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            if band.singleton {
                // Every finite side of this band lies in one meridian plane,
                // including its polar endpoints. A minor arc consists of
                // positive combinations of its end rays, so two equal strict
                // signs exclude all contacts. Keep zero and opposite signs
                // for exact endpoint, overlap and branch classification.
                let atlas = &self.cells.atlas;
                let side = |node| {
                    atlas.events().predicates().orientation(
                        Direction::Native([0.0, 0.0, 1.0]),
                        Direction::Original(&band.meridians[0]),
                        atlas.direction(node),
                    )
                };
                let [first, last] = atlas.window_carrier(dart).0;
                let sign = side(first)?;
                if sign != ExactSign::Zero && sign == side(last)? {
                    continue;
                }
            }
            let BandContacts {
                points,
                mut coincident,
            } = self.piece_band_contacts(dart, band)?;
            if points.is_empty() {
                continue;
            }
            let points = points
                .into_iter()
                .map(|(bound, sides)| {
                    let site = match bound {
                        AtlasBound::Port(node) => OriginalWindowSite::Port(node),
                        AtlasBound::Wall(direction) => {
                            OriginalWindowSite::Interior(SphericalWindowContact { dart, direction })
                        },
                        AtlasBound::Probe(_) => {
                            unreachable!("window receipt is a port or a wall contact")
                        },
                    };
                    (site, sides & mask)
                })
                .collect::<Vec<_>>();
            for sides in &mut coincident {
                *sides &= mask;
            }
            visit_piece(dart, &points, &coincident)?;
        }
        Ok(())
    }

    /// Exact semantic bounds for a computational piece between two settled
    /// contacts, or its original piece ends where no contact is supplied.
    /// The drawing supplies adjacent cuts in the issuing traversal’s order.
    pub(in crate::geometry) fn window_carrier_bounds(
        self: &Arc<Self>,
        dart: u32,
        contacts: [Option<&SphericalWindowContact>; 2],
    ) -> Option<SphericalCarrierBounds> {
        let mut bounds = self.carrier_bounds(dart)?;
        for (bound, contact) in bounds.directed.iter_mut().zip(contacts) {
            if let Some(contact) = contact {
                debug_assert_eq!(contact.dart, dart);
                *bound = AtlasBound::Wall(Arc::clone(&contact.direction));
            }
        }
        Some(bounds)
    }

    /// Retain the computational piece's exact ends in its original semantic
    /// carrier clock. A structural wall has no original interval.
    pub(in crate::geometry) fn carrier_bounds(
        self: &Arc<Self>,
        dart: u32,
    ) -> Option<SphericalCarrierBounds> {
        let (nodes, semantic) = self.cells.atlas.window_carrier(dart);
        Some(SphericalCarrierBounds {
            original: Arc::clone(self),
            span: (semantic? / 2) as usize,
            directed: nodes.map(AtlasBound::Port),
        })
    }

    /// Retain two settled stations on the same semantic carrier in traversal order.
    pub(in crate::geometry) fn bounds_between(
        self: &Arc<Self>,
        [first, last]: [SphericalCarrierStation; 2],
    ) -> SphericalCarrierBounds {
        debug_assert_eq!(first.span, last.span);
        SphericalCarrierBounds {
            original: Arc::clone(self),
            span: first.span,
            directed: [first.bound, last.bound],
        }
    }

    /// Classify the supporting wall against one finite computational piece.
    /// `None` is carrier coincidence. The caller must still clip to the
    /// requested side's finite window and meridian branch.
    #[cfg(test)]
    fn piece_wall_contacts(
        &self,
        dart: u32,
        wall: WindowWall<'_>,
    ) -> Result<Option<Vec<AtlasBound>>> {
        self.carrier_wall_contacts(self.cells.atlas.window_carrier(dart).0, wall)
    }

    fn carrier_wall_contacts(
        &self,
        nodes: [u32; 2],
        wall: WindowWall<'_>,
    ) -> Result<Option<Vec<AtlasBound>>> {
        let atlas = &self.cells.atlas;
        let predicates = atlas.events().predicates();
        let ends = nodes.map(|node| atlas.direction(node));
        let contacts = match wall {
            WindowWall::Parallel(latitude) => predicates.parallel_wall_contacts(ends, latitude)?,
            WindowWall::Meridian(direction) => {
                predicates.meridian_wall_contacts(ends, direction)?
            },
        };
        let Some(contacts) = contacts else {
            return Ok(None);
        };
        Ok(Some(
            contacts
                .into_iter()
                .filter_map(|(direction, role)| match role {
                    ArcContact::Outside => None,
                    ArcContact::First => Some(AtlasBound::Port(nodes[0])),
                    ArcContact::Last => Some(AtlasBound::Port(nodes[1])),
                    ArcContact::Interior => Some(AtlasBound::Wall(Arc::new(direction))),
                })
                .collect(),
        ))
    }

    fn band_sides(
        &self,
        band: &WindowBand,
        contact: &AtlasBound,
        issued_side: Option<usize>,
    ) -> Result<u8> {
        Ok(self
            .band_membership(band, contact, issued_side)?
            .unwrap_or(0))
    }

    fn band_membership(
        &self,
        band: &WindowBand,
        contact: &AtlasBound,
        issued_side: Option<usize>,
    ) -> Result<Option<u8>> {
        let atlas = &self.cells.atlas;
        let predicates = atlas.events().predicates();
        let issued_latitude = match issued_side.map(|side| band.wall(side)) {
            Some(WindowWall::Parallel(latitude)) => Some(latitude),
            Some(WindowWall::Meridian(_)) | None => None,
        };
        let algebraic_sides = |direction: &WallDirection| {
            band.contact_sides(
                |latitude| {
                    if let Some(issued) = issued_latitude {
                        // A parallel root was constructed with exactly this
                        // unit height. Keep it even at coincident latitudes.
                        return predicates.original_latitude_side(issued, latitude);
                    }
                    predicates.compare_wall_latitude(direction, latitude)
                },
                |meridians, singleton| {
                    predicates.wall_longitude_sides(direction, meridians, singleton)
                },
            )
        };
        match contact {
            AtlasBound::Port(node) => match atlas.direction(*node) {
                Direction::Original(site) => band.contact_sides(
                    |latitude| predicates.original_latitude_side(site.site().latitude(), latitude),
                    |meridians, singleton| {
                        match predicates.original_short_band_sides(
                            site.site().longitude(),
                            meridians,
                            singleton,
                        )? {
                            ShortBandMembership::Inside(sides) => return Ok(Some(sides)),
                            ShortBandMembership::Outside => return Ok(None),
                            ShortBandMembership::Unsupported => {},
                        }
                        predicates.wall_longitude_sides(
                            &predicates.wall_direction(Direction::Original(site))?,
                            meridians,
                            singleton,
                        )
                    },
                ),
                direction @ (Direction::Native(_)
                | Direction::Half(_)
                | Direction::Crossing { .. }
                | Direction::FixedPlaneCut { .. }) => {
                    algebraic_sides(&predicates.wall_direction(direction)?)
                },
            },
            AtlasBound::Wall(direction) => algebraic_sides(direction),
            AtlasBound::Probe(_) => unreachable!("window receipt is a port or a wall contact"),
        }
    }

    /// Isolated original sites do not appear in the carrier sweep. Contact
    /// their finite sides directly, retaining their computational node IDs.
    fn visit_band_isolated_contacts(
        &self,
        band: &WindowBand,
        mut visit: impl FnMut(u32, u8) -> Result<()>,
    ) -> Result<()> {
        for (node, _) in self.computational_topology().isolated_hosts() {
            let sides = self.band_sides(band, &AtlasBound::Port(node), None)?;
            if sides != 0 {
                visit(node, sides)?;
            }
        }
        Ok(())
    }

    /// Group exact contacts on one atlas piece before issuing drawing nodes.
    /// Equal roots from different angular side equations share the same
    /// drawing identity. A coincident plane supplies no finite side by itself.
    fn piece_band_contacts(&self, dart: u32, band: &WindowBand) -> Result<BandContacts> {
        self.carrier_band_contacts(self.cells.atlas.window_carrier(dart).0, band, None)
    }

    fn carrier_band_contacts(
        &self,
        nodes: [u32; 2],
        band: &WindowBand,
        parallels: Option<&[Option<Vec<AtlasBound>>; 2]>,
    ) -> Result<BandContacts> {
        let mut interior = Vec::<(Arc<WallDirection>, u8)>::new();
        let atlas = &self.cells.atlas;
        let endpoints = nodes.map(|node| atlas.direction(node));
        let predicates = atlas.events().predicates();
        let mut coincident_carriers = 0;
        let prepared = match parallels {
            Some([lower, upper]) => [None, Some(lower), None, Some(upper)],
            None => [None; 4],
        };
        for (side, cached) in prepared.into_iter().enumerate() {
            // A singleton has one physical meridian with two side roles.
            // Issue its roots once rather than proving two identical algebraic
            // constructions equal. Coincident intervals need both roles too.
            let wall_sides = match side {
                0 if band.singleton => 0b0101,
                2 if band.singleton => continue,
                _ => 1 << side,
            };
            let fresh;
            let roots = if let Some(roots) = cached {
                roots
            } else {
                fresh = self.carrier_wall_contacts(nodes, band.wall(side))?;
                &fresh
            };
            let Some(roots) = roots else {
                coincident_carriers |= wall_sides;
                continue;
            };
            'roots: for bound in roots {
                let AtlasBound::Wall(direction) = bound else {
                    continue;
                };
                let sides = self.band_sides(band, bound, Some(side))?;
                if sides & wall_sides == 0 {
                    continue;
                }
                // Four finite sides contribute at most two roots apiece. Settle
                // order and equality together: an exact comparison of adjacent
                // algebraic roots should not be repeated in a second dedup pass.
                let mut insertion = interior.len();
                for (index, (previous, mask)) in interior.iter_mut().enumerate() {
                    match predicates.compare_wall_stations(endpoints, direction, previous)? {
                        Ordering::Less => {
                            insertion = index;
                            break;
                        },
                        Ordering::Equal => {
                            *mask |= sides;
                            continue 'roots;
                        },
                        Ordering::Greater => {},
                    }
                }
                interior.insert(insertion, (Arc::clone(direction), sides));
            }
        }
        // The wall issuer has classified each remaining root as strictly
        // interior. Literal endpoints bracket that sequence by construction.
        let mut grouped = Vec::with_capacity(interior.len().wrapping_add(2));
        let endpoint = |node| -> Result<_> {
            let bound = AtlasBound::Port(node);
            let sides = self.band_sides(band, &bound, None)?;
            Ok((sides != 0).then_some((bound, sides)))
        };
        grouped.extend(endpoint(nodes[0])?);
        grouped.extend(
            interior
                .into_iter()
                .map(|(direction, sides)| (AtlasBound::Wall(direction), sides)),
        );
        grouped.extend(endpoint(nodes[1])?);
        // A coincident finite side is an equatorial or forward-meridian
        // subarc of at most a half turn. Its overlap with this minor piece
        // is bounded by piece endpoints or transverse side roots.
        let coincident = grouped
            .array_windows()
            .map(|[start, end]| coincident_carriers & start.1 & end.1)
            .collect();
        Ok(BandContacts {
            points: grouped,
            coincident,
        })
    }

    pub(in crate::geometry) fn build(
        shapes: &[Shape],
        frame: GeographicFrame,
        coverage: Option<&'static str>,
    ) -> Result<Self> {
        let axes = shapes
            .iter()
            .fold(CoordinateAxes::XY, |axes, shape| axes.union(shape.axes()));
        let cells = OriginalCells::build(SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            shapes.iter(),
            axes,
        )?)?;
        let semantic = cells.support_cells();
        let (winding, rules) = semantic.original_ring_rules()?;
        let support = semantic.compose_original(true, &winding, &rules)?;
        if let Some(operation) = coverage
            && !super::coverage::retained_coverage_is_valid(&cells, &support.rows, &winding, &rules)
        {
            return Err(GeometryErrorKind::InvalidCoverage { operation }.into());
        }
        Ok(Self { cells, support })
    }

    pub(in crate::geometry) const fn sources(&self) -> &SourceCatalog {
        &self.cells.sources
    }

    /// Proof topology with computational nodes and faces. Its IDs are
    /// deliberately distinct from those of `Self`'s semantic topology.
    pub(in crate::geometry) fn computational_topology(&self) -> impl CellTopology + '_ {
        self.cells.atlas.computation()
    }

    /// Translate ancestry only for semantic consumers. Guard hosts remain
    /// computational face IDs when they enter the proof graph.
    pub(in crate::geometry) fn semantic_face(&self, computational: u32) -> u32 {
        self.cells.atlas.semantic_face(computational)
    }

    /// Actual semantic traversal behind a proof edge, if it has a carrier.
    pub(in crate::geometry) fn semantic_dart(&self, computational: u32) -> Option<u32> {
        self.cells.atlas.window_carrier(computational).1
    }

    pub(in crate::geometry) fn semantic_node(&self, computational: u32) -> Option<u32> {
        use super::decomposition::CutOrigin;

        match self.cells.atlas.node_origin(computational) {
            CutOrigin::Semantic(node) => Some(*node),
            CutOrigin::Carrier { .. } | CutOrigin::Corner => None,
        }
    }

    /// Semantic carrier of a non-semantic port, if it subdivides a source
    /// atom rather than belonging solely to the computational scaffold.
    pub(in crate::geometry) fn carrier_at_port(&self, computational: u32) -> Option<usize> {
        use super::decomposition::CutOrigin;

        let atlas = &self.cells.atlas;
        let CutOrigin::Carrier { atom, .. } = atlas.node_origin(computational) else {
            return None;
        };
        // Span atoms are stored in atom order, with point atoms skipped.
        let atom = u32::try_from(*atom).expect("admitted source atom");
        atlas.semantic.span_atoms().binary_search(&atom).ok()
    }

    /// Computational port ancestry without sampling its angular spelling.
    pub(in crate::geometry) fn carrier_station_at_port(
        &self,
        node: u32,
    ) -> Option<SphericalCarrierStation> {
        self.carrier_at_port(node)
            .map(|span| SphericalCarrierStation {
                span,
                bound: AtlasBound::Port(node),
            })
    }

    pub(in crate::geometry) fn face_selected(&self, face: u32) -> bool {
        self.row_support().any_face(face)
    }

    pub(in crate::geometry) fn proof_roles(&self, dart: u32) -> (bool, bool) {
        let atlas = self.cells.atlas.computation();
        let span = (dart / 2) as usize;
        let shared = atlas.world.span_atom(atlas.atoms, span).faces.count_ones() > 1;
        let constraint = self.semantic_dart(dart).is_some_and(|semantic| {
            self.face_selected(self.left_face(semantic))
                != self.face_selected(self.left_face(semantic ^ 1))
        });
        (shared, constraint)
    }

    /// Working coordinates of a computational port. A semantic node shares
    /// its geometry nomination with the original carrier.
    pub(in crate::geometry) fn computational_site(&self, node: u32) -> Result<Point> {
        if let Some(node) = self.semantic_node(node) {
            return self.source_site(node);
        }
        let atlas = &self.cells.atlas;
        self.nominate_xy(
            atlas
                .events()
                .predicates()
                .direction_nomination(atlas.direction(node))?,
        )
    }

    /// Use the shared mesh/source emission path for a settled atlas port.
    /// It retains actual endpoint visits and does not turn a numerical
    /// port spelling into a field contributor.
    pub(in crate::geometry) fn computational_field_requests(
        &self,
        node: u32,
        axes: CoordinateAxes,
    ) -> Result<RequestRowInput> {
        self.cells.computational_field_requests::<true>(node, axes)
    }

    /// Requests at a strict window root inherit only that carrier's eligible
    /// source intervals. The computational sampler provides a numerical seed
    /// for the existing unqualified original field projection.
    pub(in crate::geometry) fn window_field_requests(
        &self,
        contact: &SphericalWindowContact,
        station: &ExactRational,
        axes: CoordinateAxes,
    ) -> Result<RequestRowInput> {
        let Some(dart) = self.semantic_dart(contact.dart) else {
            return Ok(RequestRowInput {
                axes,
                requests: Vec::new(),
            });
        };
        let roots = self
            .span_bindings(dart)
            .filter_map(|(binding, _)| Some((binding.root(), binding.interval()?)))
            .collect();
        let atlas = &self.cells.atlas;
        let (ends, _) = atlas.window_carrier(contact.dart);
        super::emission::interior_field_requests::<true>(self.sources(), axes, roots, || {
            atlas
                .events()
                .predicates()
                .carrier_nomination(ends.map(|node| atlas.direction(node)), station)
        })
    }

    pub(in crate::geometry) const fn row_support(&self) -> &RowSupport {
        &self.support.rows
    }

    pub(in crate::geometry) fn conversion_scope_support(
        &self,
        scope: Option<OriginalScope>,
    ) -> CellSupport<'_> {
        let rows = self.row_support();
        match scope {
            None => rows.scope(None),
            Some(OriginalScope::Feature(row)) => rows.scope(Some(row)),
            Some(OriginalScope::Polygon(polygon)) => {
                self.support
                    .polygons
                    .support(rows, polygon, self.sources().polygon_row(polygon))
            },
        }
    }

    pub(in crate::geometry) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.selected_cells())
    }

    /// Earliest original roots on selected antimeridian components, with
    /// prime-meridian endpoints excluded from component adjacency.
    pub(in crate::geometry) fn scope_seam_component_roots(
        &self,
        residual_only: bool,
        scope: Option<OriginalScope>,
    ) -> Result<Vec<Option<usize>>> {
        let support = self.conversion_scope_support(scope);
        let events = self.cells.atlas.events();
        let predicates = events.predicates();
        let mut signs = vec![None; self.node_count()];
        let mut eligible = vec![false; self.span_count()];
        for (span, eligible) in eligible.iter_mut().enumerate() {
            let dart = (span as u32).wrapping_mul(2);
            if !support.span(span)
                || residual_only
                    && [dart, dart ^ 1]
                        .map(|d| self.left_face(d))
                        .into_iter()
                        .any(|face| support.face(face))
            {
                continue;
            }
            let mut ends = [[ExactSign::Zero; 2]; 2];
            for (node, end) in self.span_nodes(span).into_iter().zip(&mut ends) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "span endpoints belong to the retained source node census"
                )]
                let cached = &mut signs[node as usize];
                *end = match *cached {
                    Some(signs) => signs,
                    None => *cached.insert(predicates.equatorial_signs(events.direction(node))?),
                };
            }
            *eligible = ends.iter().all(|end| end[1] == ExactSign::Zero)
                && ends.iter().any(|end| end[0] == ExactSign::Negative);
        }
        let mut roots = vec![None; self.span_count()];
        let mut pending = Vec::new();
        let mut component = Vec::new();
        let span_count = eligible.len();
        #[expect(
            clippy::indexing_slicing,
            reason = "seeds and incident darts name spans in the same retained source"
        )]
        let mut take_pending = |span: usize| std::mem::take(&mut eligible[span]);
        for seed in 0..span_count {
            if !take_pending(seed) {
                continue;
            }
            pending.push(seed);
            let mut earliest = None;
            while let Some(span) = pending.pop() {
                component.push(span);
                let dart = (span as u32).wrapping_mul(2);
                for (binding, _) in self.span_bindings(dart) {
                    let root = binding.root();
                    if binding.interval().is_some()
                        && scope.is_none_or(|scope| scope.includes_root(self.sources(), root))
                    {
                        let ordinal = root.index();
                        earliest = Some(earliest.map_or(ordinal, |old: usize| old.min(ordinal)));
                    }
                }
                for node in self.span_nodes(span) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "each endpoint of an eligible span was enrolled in the original node sign table"
                    )]
                    let sign = signs[node as usize];
                    if sign.is_some_and(|signs| signs[0] == ExactSign::Positive) {
                        continue;
                    }
                    for dart in self.incident_darts(node) {
                        let neighbor = (dart / 2) as usize;
                        if take_pending(neighbor) {
                            pending.push(neighbor);
                        }
                    }
                }
            }
            for &span in &component {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the component contains only spans taken from the eligible source rows"
                )]
                let root = &mut roots[span];
                *root = earliest;
            }
            component.clear();
        }
        Ok(roots)
    }

    pub(in crate::geometry) fn selected_cells(&self) -> CellSelection {
        CellSelection::overlay(self.row_support(), OverlayOp::Union)
    }

    /// Conservative Greenwich normal-sphere support in radians.
    pub(in crate::geometry) fn selected_support_enclosure(&self) -> Result<Option<[f64; 4]>> {
        use crate::geometry::graph::ArealLayout;
        use crate::geometry::interval::{HALF_PI_UPPER, PI_LOWER, PI_UPPER};

        let layout = self.selected_layout();
        let [north_pole, south_pole] = self.covered_poles()?;
        let globe = [-PI_UPPER, -HALF_PI_UPPER, PI_UPPER, HALF_PI_UPPER];
        if matches!(layout.areal, ArealLayout::Full) || north_pole && south_pole {
            return Ok(Some(globe));
        }

        let events = self.cells.atlas.events();
        let predicates = events.predicates();
        let mut enclosure: Option<[f64; 4]> = None;
        let mut include = |nodes: [u32; 2]| -> Result<bool> {
            // Each cap encloses its complete projective subinterval. A single
            // isotropic cap around a long meridian or parallel would extend by
            // its length in both axes, unnecessarily admitting remote tiles.
            const COVER_PARTS: u32 = 8;

            let Some(components) =
                predicates.carrier_component_bounds(nodes.map(|node| events.direction(node)))?
            else {
                return Ok(false);
            };
            let [first, last] = nodes;
            let parts = if first == last { 1 } else { COVER_PARTS };
            let scale = f64::from(parts);
            for end in 1..=parts {
                let parameter = Interval::from_bounds(
                    f64::from(end.wrapping_sub(1)) / scale,
                    f64::from(end) / scale,
                );
                let Some(covers) = crate::geographic::original_carrier_coordinate_cover(
                    GeographicFrame::crs84(),
                    components,
                    parameter,
                )?
                else {
                    return Ok(false);
                };
                for cover in covers {
                    let radians_per_degree =
                        Interval::from_bounds(PI_LOWER, PI_UPPER).div(Interval::exact(180.0));
                    let radians = |degrees| Interval::exact(degrees).mul(radians_per_degree);
                    let [west, south, east, north] = [
                        radians(cover.minx()).lower(),
                        radians(cover.miny()).lower(),
                        radians(cover.maxx()).upper(),
                        radians(cover.maxy()).upper(),
                    ];
                    enclosure = Some(enclosure.map_or([west, south, east, north], |old| {
                        [
                            old[0].min(west),
                            old[1].min(south),
                            old[2].max(east),
                            old[3].max(north),
                        ]
                    }));
                }
            }
            Ok(true)
        };
        let boundaries = match &layout.areal {
            ArealLayout::Boundaries(walks) => walks.as_slice(),
            ArealLayout::Empty | ArealLayout::Full => &[],
        };
        for walk in boundaries
            .iter()
            .map(|(_, walk)| walk)
            .chain(layout.lines.iter())
        {
            for &dart in walk.darts() {
                if !include(self.span_nodes((dart / 2) as usize))? {
                    return Ok(Some(globe));
                }
            }
        }
        for node in layout.points {
            if !include([node, node])? {
                return Ok(Some(globe));
            }
        }
        // Away from covered poles, areal latitude extrema occur on the boundary.
        // Every occupied meridian also meets the boundary on its way to an
        // uncovered pole. At a covered pole include the full longitude domain.
        Ok(enclosure.map(|[west, south, east, north]| {
            [
                if north_pole || south_pole {
                    -PI_UPPER
                } else {
                    west.max(-PI_UPPER)
                },
                if south_pole {
                    -HALF_PI_UPPER
                } else {
                    south.max(-HALF_PI_UPPER)
                },
                if north_pole || south_pole {
                    PI_UPPER
                } else {
                    east.min(PI_UPPER)
                },
                if north_pole {
                    HALF_PI_UPPER
                } else {
                    north.min(HALF_PI_UPPER)
                },
            ]
        }))
    }

    pub(in crate::geometry) fn selected_row_cells(&self, row: usize) -> CellSelection {
        CellSelection::row(self.row_support(), row)
    }

    /// Verify strict area interior against the same atlas used for row
    /// support. A genuine semantic edge or node is interior only if every
    /// incident open sector is occupied.
    pub(in crate::geometry) fn area_interior(&self, point: Point) -> Result<bool> {
        self.cells
            .locate_area_interior(self.row_support(), point, &mut SpanNominations::default())
    }

    pub(in crate::geometry) fn conversion_polygon_selection(
        &self,
        polygon: usize,
    ) -> CellSelection {
        self.support.polygons.selection(
            self.row_support(),
            polygon,
            self.sources().polygon_row(polygon),
        )
    }

    pub(in crate::geometry) const fn conversion_polygon_support(&self) -> PolygonMembership<'_> {
        self.support
            .polygons
            .membership(self.row_support(), self.sources())
    }

    /// Nominate a semantic event for numerical geometry execution. Only this
    /// working coordinate uses the point executor's longitude sheet. Applying
    /// it before construction would overwrite literal field inputs and, for
    /// radians, subtract a rounded turn from the exact authored ray.
    #[expect(
        clippy::same_name_method,
        reason = "RegionSource intentionally delegates to this original spherical site owner"
    )]
    pub(in crate::geometry) fn source_site(&self, node: u32) -> Result<Point> {
        if let Some(point) = self.cells.authored_node_point(node) {
            let sheet =
                crate::crs::SourceCoordinateSheet::Geographic(self.sources().spherical_frame());
            return Ok(Point::new_raw_xy(sheet.longitude(point.x)?, point.y));
        }
        let [x, y] = self.cells.node_xy(node)?;
        Ok(Point::new_raw_xy(x, y))
    }

    pub(in crate::geometry) fn request_sites(
        &self,
        nodes: &[u32],
        axes: CoordinateAxes,
    ) -> Result<Vec<RequestRowInput>> {
        let events = self.cells.atlas.events();
        self.cells.support_cells().site_requests::<true>(
            nodes,
            axes,
            |_, _| true,
            |node| {
                events
                    .predicates()
                    .direction_nomination(events.direction(node))
            },
        )
    }

    /// Sample a rational execution station of the even semantic carrier.
    /// Direction reversal belongs to the interval, not the endpoint scales.
    pub(in crate::geometry) fn sample_even(
        &self,
        span: usize,
        parameter: &ExactRational,
    ) -> Result<Point> {
        let [first, last] = self.span_nodes(span);
        if parameter.is_zero() {
            return self.source_site(first);
        }
        if parameter.is_one() {
            return self.source_site(last);
        }
        let events = self.cells.atlas.events();
        let direction = events
            .predicates()
            .carrier_nomination([events.direction(first), events.direction(last)], parameter)?;
        self.nominate_xy(direction)
    }

    fn nominate_xy(&self, direction: [ExactDyadic; 3]) -> Result<Point> {
        let scale = direction
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("three components")
            .clone()
            .abs();
        let [x, y, z] = direction;
        let lane = |value| ExactRational::new(value, scale.clone())?.round();
        self.sources()
            .spherical_frame()
            .point_from_spherical_direction([lane(x)?, lane(y)?, lane(z)?])
    }

    /// Original input ends, in the semantic node namespace, before encoding.
    pub(in crate::geometry) fn original_images(&self, root: RootId) -> Option<[u32; 2]> {
        let events = self.cells.atlas.events();
        let source = root.index();
        if source < self.sources().edge_count() {
            Some(events.original_edge_endpoints(source))
        } else {
            events
                .original_point_endpoint(source.wrapping_sub(self.sources().edge_count()))
                .map(|node| [node; 2])
        }
    }

    pub(in crate::geometry) fn node_bindings<'a>(
        &'a self,
        node: u32,
        scratch: &'a mut Vec<u32>,
    ) -> impl Iterator<Item = SphericalSourceBinding<'a>> + 'a {
        let events = self.cells.atlas.events();
        self.cells.support_cells().node_inputs(node, scratch);
        scratch.sort_unstable();
        scratch.dedup();
        scratch
            .iter()
            .map(|&input| SphericalSourceBinding::from_input(self.sources(), events, input))
    }

    /// The source records of a semantic traversal. Computational walls do
    /// not enter this namespace and cannot acquire source bindings.
    pub(in crate::geometry) fn span_bindings(
        &self,
        dart: u32,
    ) -> impl Iterator<Item = (SphericalSourceBinding<'_>, bool)> {
        self.cells.span_bindings(dart)
    }

    /// Bind one independent dyadic ray to a semantic open face. Work in the
    /// least populated cube chart, where clipped original arcs are straight.
    /// A scanline between vertex heights avoids horizontal walls and isolated
    /// sites; the widest interval between crossings nominates a well-separated
    /// point. Only exact location of the resulting ray can certify the host.
    pub(in crate::geometry) fn open_face_ray(&self) -> Result<Option<(u32, [f64; 3])>> {
        fn widest_gap(mut cuts: Vec<f64>) -> f64 {
            cuts.extend([-1.0, 1.0]);
            cuts.sort_unstable_by(f64::total_cmp);
            let [a, b] = *cuts
                .array_windows::<2>()
                .max_by(|[a, b], [c, d]| (b - a).total_cmp(&(d - c)))
                .expect("both chart bounds");
            a.midpoint(b)
        }
        let atlas = &self.cells.atlas;
        let (id, (chart, _)) = atlas
            .patches()
            .enumerate()
            .min_by_key(|(_, (chart, _))| chart.world_nodes.len())
            .expect("six cube faces");
        let axes = atlas.patch_axes(id);
        let points = chart
            .world_nodes
            .iter()
            .map(|&node| {
                let [[x, y], [u, v]] = atlas.direction(node).cube_bounds(axes);
                [x.midpoint(u), y.midpoint(v)]
            })
            .collect::<Vec<_>>();
        let y = widest_gap(points.iter().map(|p| p[1]).collect());
        let x = widest_gap(
            chart
                .edges
                .iter()
                .filter_map(|&[a, b]| {
                    let &[ax, ay] = points.get(a as usize).expect("chart endpoint");
                    let &[bx, by] = points.get(b as usize).expect("chart endpoint");
                    if y <= ay.min(by) || y >= ay.max(by) {
                        return None;
                    }
                    Some(ax + (y - ay) / (by - ay) * (bx - ax))
                })
                .collect(),
        );
        let ray = axes.to_world([x, y, 1.0]);
        let host = atlas.locate(&[Direction::Native(ray)], &mut SpanNominations::default())?;
        Ok(match host.as_slice() {
            [OriginalCell::Face(face)] => Some((*face, ray)),
            _ => None,
        })
    }

    /// An exterior host is available only at a point absent from every
    /// dimension of selected support.
    pub(in crate::geometry) fn unoccupied_face_at(&self, point: Point) -> Result<Option<u32>> {
        let frame = self.sources().spherical_frame();
        let atlas = &self.cells.atlas;
        let support = self.row_support().scope(None);
        let mut spans = SpanNominations::default();
        let cell = atlas.locate_point(frame, point, &mut spans)?;
        match cell {
            OriginalCell::Face(face) => Ok((!support.face(face)).then_some(face)),
            OriginalCell::Span(span) if support.span(span) => Ok(None),
            OriginalCell::Node(node) if support.node(node as usize) => Ok(None),
            OriginalCell::Span(_) | OriginalCell::Node(_) => {
                let hosts = self.computational_face_germs(std::iter::once(point))?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "one successfully located query returns exactly one host"
                )]
                let host = hosts[0];
                Ok(Some(atlas.semantic_face(host)))
            },
        }
    }

    /// Certify an uncut principal chart when its displayed half period rounds
    /// inward. In radians, for example, neither literal ±PI reaches the cut.
    /// A closed Chart drawing would identify these distinct original rays.
    pub(in crate::geometry) fn inside_rounded_chart_limits(&self) -> Result<bool> {
        let sources = self.sources();
        let frame = sources.spherical_frame();
        let axis = frame.longitude();
        if axis.unit().recognized_period().is_some() {
            // Exact half turns are actual contacts, never interior sites.
            return Ok(false);
        }
        let half = axis.half_period();
        let inside = |x: f64, y: f64| x.abs() <= half && y.abs() < frame.pole();
        if sources
            .points
            .iter()
            .any(|site| !inside(site.point.x, site.point.y))
        {
            return Ok(false);
        }
        for path in &sources.paths {
            let xs = path.coordinates.xs();
            if xs
                .iter()
                .zip(path.coordinates.ys())
                .any(|(&x, &y)| !inside(x, y))
                || xs.array_windows::<2>().any(|&[a, b]| (a - b).abs() >= half)
            {
                return Ok(false);
            }
        }
        // Confirm that the displayed positive limit lies strictly before
        // the physical half turn, accounting for the axis and prime meridian.
        let predicates = self.cells.atlas.events().predicates();
        let prime = predicates.original(frame, Point::new_raw_xy(0.0, 0.0))?;
        let limit = predicates.original(frame, Point::new_raw_xy(half, 0.0))?;
        let side = predicates.orientation(
            Direction::Native([0.0, 0.0, 1.0]),
            Direction::Original(&prime),
            Direction::Original(&limit),
        )?;
        let expected = if frame.orientation().longitude_east() {
            ExactSign::Positive
        } else {
            ExactSign::Negative
        };
        // Each minor arc now stays in its endpoints' longitude interval:
        // its rays are positive combinations in an open half turn. The seam
        // and poles form one connected set disjoint from all carriers. A pole
        // test therefore also rules out selecting the exterior of a ring.
        Ok(side == expected
            && !self
                .covered_poles()?
                .into_iter()
                .any(std::convert::identity))
    }

    /// North and south pole membership in the original selected closed cells.
    pub(in crate::geometry) fn covered_poles(&self) -> Result<[bool; 2]> {
        use crate::geographic::GeodeticPole::{North, South};
        let frame = self.sources().spherical_frame();
        let [north, south] = [North, South].map(|pole| {
            self.unoccupied_face_at(Point::new_raw_xy(0.0, frame.native_latitude_pole(pole)))
                .map(|face| face.is_none())
        });
        Ok([north?, south?])
    }

    /// Compute guard hosts directly in the computational atlas. The source
    /// records are admitted as original directions, not decoded from rays.
    pub(in crate::geometry) fn computational_face_germs(
        &self,
        points: impl IntoIterator<Item = Point>,
    ) -> Result<Vec<u32>> {
        let predicates = self.cells.atlas.events().predicates();
        let frame = self.sources().spherical_frame();
        let directions = points
            .into_iter()
            .map(|point| predicates.original(frame, point))
            .collect::<Result<Vec<_>>>()?;
        let directions = directions
            .iter()
            .map(Direction::Original)
            .collect::<Vec<_>>();
        self.cells.atlas.computational_face_germs(&directions)
    }

    /// Face germs in the immutable semantic quotient, for current drawings
    /// whose host labels were already translated out of the proof atlas.
    pub(in crate::geometry) fn face_germs_at_points(
        &self,
        points: impl IntoIterator<Item = Point>,
    ) -> Result<Vec<u32>> {
        let mut faces = self.computational_face_germs(points)?;
        for face in &mut faces {
            *face = self.semantic_face(*face);
        }
        Ok(faces)
    }
}

const fn sign_order(sign: ExactSign) -> Ordering {
    match sign {
        ExactSign::Negative => Ordering::Less,
        ExactSign::Zero => Ordering::Equal,
        ExactSign::Positive => Ordering::Greater,
    }
}

fn nominate_station(
    bracket: Option<[ExactRational; 2]>,
    compare: impl Fn(&ExactRational) -> Result<Ordering>,
) -> Result<ExactRational> {
    // The optional outward bracket is already certified. Both callers
    // handle actual endpoint events before nominating a strict contact.
    let mut bracket = bracket.unwrap_or_else(|| [ExactRational::zero(), ExactRational::one()]);
    loop {
        let low = bracket[0].round()?;
        let high = bracket[1].round()?;
        // Rounded rational bounds are finite here, including either spelling of zero.
        if low.next_up() >= high {
            return bracket[0].try_midpoint(&bracket[1]);
        }
        // Bisect the *representable working values*, not the real interval's
        // width. A strict contact near zero otherwise spends up to a thousand
        // probes crossing binary exponents before resolving its significand.
        let middle =
            ExactRational::from_f64(f64::from_bits(low.to_bits().midpoint(high.to_bits())));
        match compare(&middle)? {
            Ordering::Less => bracket[1] = middle,
            Ordering::Greater => bracket[0] = middle,
            Ordering::Equal => return Ok(middle),
        }
    }
}

impl CellTopology for RetainedSphericalSource {
    fn node_count(&self) -> usize {
        self.cells.support_cells().node_count()
    }

    fn span_count(&self) -> usize {
        self.cells.support_cells().span_count()
    }

    fn face_count(&self) -> usize {
        self.cells.support_cells().face_count()
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.support_cells().span_nodes(span)
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.cells.support_cells().left_face(dart)
    }

    fn successor(&self, dart: u32) -> u32 {
        self.cells.support_cells().successor(dart)
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells
            .atlas
            .semantic
            .incident_darts(node)
            .iter()
            .copied()
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells
            .atlas
            .semantic
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face))
    }
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use super::*;

    fn only_carrier(source: &RetainedSphericalSource) -> u32 {
        let atlas = &source.cells.atlas;
        (0..source.computational_topology().span_count())
            .flat_map(|span| {
                let even = u32::try_from(span).unwrap().wrapping_mul(2);
                [even, even | 1]
            })
            .find(|&dart| atlas.window_carrier(dart).1 == Some(0))
            .expect("the authored arc lies in a single cube patch")
    }

    #[test]
    fn chart_cut_separates_the_two_literal_radian_longitudes() -> Result<()> {
        use std::f64::consts::PI;

        let radians = crate::geographic::AngularFactor::try_new("radians", 1.0).unwrap();
        let frame = GeographicFrame::try_new(radians, radians, 0.3).unwrap();
        let line = crate::io::parse_wkt("LINESTRING (3 0.2, -3 0.2)")?;
        let source = RetainedSphericalSource::build(&[line], frame, None)?;
        let cut = WindowBand::chart_cut(&source)?;
        let predicates = source.cells.atlas.events().predicates();
        let side = |x| {
            predicates.orientation(
                Direction::Native([0.0, 0.0, 1.0]),
                Direction::Original(&cut.meridians[0]),
                Direction::Original(&predicates.original(frame, Point::new_raw_xy(x, 0.0))?),
            )
        };
        // Binary64 PI is strictly less than a physical half turn. The two
        // stored longitudes straddle the wall; neither is a contact with it.
        assert_eq!(side(PI)?, ExactSign::Negative);
        assert_eq!(side(-PI)?, ExactSign::Positive);
        Ok(())
    }

    #[test]
    fn chart_cut_retains_both_banks_at_crossings_and_along_the_seam() -> Result<()> {
        let frame = GeographicFrame::crs84();
        let crossing = crate::io::parse_wkt("LINESTRING (170 10, -170 20)")?;
        let source = RetainedSphericalSource::build(&[crossing], frame, None)?;
        let cut = WindowBand::chart_cut(&source)?;
        let contacts = source.piece_band_contacts(only_carrier(&source), &cut)?;
        assert!(matches!(contacts.points.as_slice(), [(
            AtlasBound::Wall(_),
            0b0101
        )]));
        assert!(contacts.coincident.is_empty());

        let seam = crate::io::parse_wkt("LINESTRING (180 10, -180 20)")?;
        let source = RetainedSphericalSource::build(&[seam], frame, None)?;
        let cut = WindowBand::chart_cut(&source)?;
        let dart = only_carrier(&source);
        for traversal in [dart, dart ^ 1] {
            let contacts = source.piece_band_contacts(traversal, &cut)?;
            assert!(matches!(contacts.points.as_slice(), [
                (AtlasBound::Port(_), 0b0101),
                (AtlasBound::Port(_), 0b0101)
            ]));
            assert_eq!(contacts.coincident, [0b0101]);
        }
        let opposite = WindowBand::new(&source, Bounds::new_raw(-0.0, -90.0, 0.0, 90.0))?;
        let excluded = source.piece_band_contacts(dart, &opposite)?;
        assert!(excluded.points.is_empty());
        assert!(excluded.coincident.is_empty());
        Ok(())
    }

    #[test]
    fn conditioning_banks_preserve_only_the_authored_west_and_east_walls() -> Result<()> {
        let frame = GeographicFrame::crs84();
        let line = crate::io::parse_wkt("LINESTRING (10 0, 40 0)")?;
        let source = RetainedSphericalSource::build(&[line], frame, None)?;
        let band = |west, east| Bounds::new_raw(west, -5.0, east, 5.0);
        assert_eq!(
            source.window_banks(band(-120.0, 120.0)).collect::<Vec<_>>(),
            [
                (band(-120.0, -90.0), 0b1011),
                (band(-90.0, 0.0), 0b1010),
                (band(0.0, 90.0), 0b1010),
                (band(90.0, 120.0), 0b1110)
            ]
        );
        assert_eq!(source.window_banks(band(90.0, 90.0)).collect::<Vec<_>>(), [
            (band(90.0, 90.0), 0b1111)
        ]);
        Ok(())
    }

    #[test]
    fn coincident_side_is_limited_by_the_transverse_window_ends() -> Result<()> {
        let frame = GeographicFrame::crs84();
        let line = crate::io::parse_wkt("LINESTRING (10 0, 40 0)")?;
        let source = RetainedSphericalSource::build(&[line], frame, None)?;
        let dart = only_carrier(&source);
        let band = WindowBand::new(&source, Bounds::new_raw(20.0, 0.0, 30.0, 10.0))?;
        let forward = source.piece_band_contacts(dart, &band)?;
        let backward = source.piece_band_contacts(dart ^ 1, &band)?;
        assert_eq!(forward.coincident, [0b0010]);
        assert_eq!(backward.coincident, [0b0010]);
        let masks = |contacts: BandContacts| {
            contacts
                .points
                .into_iter()
                .map(|(_, mask)| mask)
                .collect::<Vec<_>>()
        };
        let a = masks(forward);
        let b = masks(backward);
        assert_eq!(a, b.iter().copied().rev().collect::<Vec<_>>());
        assert!(a == [0b0011, 0b0110] || a == [0b0110, 0b0011]);
        let opposite = WindowBand::new(&source, Bounds::new_raw(-160.0, 0.0, -150.0, 10.0))?;
        let excluded = source.piece_band_contacts(dart, &opposite)?;
        assert!(excluded.points.is_empty());
        assert!(excluded.coincident.is_empty());
        Ok(())
    }

    #[test]
    fn isolated_seam_site_has_exact_roles_on_both_literal_banks() -> Result<()> {
        let frame = GeographicFrame::crs84();
        let points = crate::io::parse_wkt("MULTIPOINT ((180 5), (180 30), (0 5))")?;
        let source = RetainedSphericalSource::build(&[points], frame, None)?;
        let contacts = |bounds| -> Result<Vec<_>> {
            let band = WindowBand::new(&source, bounds)?;
            let mut points = Vec::new();
            source.visit_band_isolated_contacts(&band, |node, sides| {
                points.push((node, sides));
                Ok(())
            })?;
            Ok(points)
        };
        let west = contacts(Bounds::new_raw(-180.0, 0.0, -150.0, 10.0))?;
        let east = contacts(Bounds::new_raw(150.0, 0.0, 180.0, 10.0))?;
        assert_eq!(west.len(), 1);
        assert_eq!(east, [(west[0].0, 0b0100)]);
        assert_eq!(west[0].1, 0b0001);
        Ok(())
    }

    #[test]
    fn independently_issued_wall_contacts_share_one_exact_corner() -> Result<()> {
        let frame = GeographicFrame::crs84();
        // Half-turn reflection about the equatorial ray at 25° exchanges
        // the endpoints. Their minor arc passes through that ray exactly.
        let line = crate::io::parse_wkt("LINESTRING (10 -15, 40 15)")?;
        let source = RetainedSphericalSource::build(&[line], frame, None)?;
        let dart = only_carrier(&source);
        let band = WindowBand::new(&source, Bounds::new_raw(25.0, 0.0, 40.0, 15.0))?;
        let contacts = source.piece_band_contacts(dart, &band)?;
        assert_eq!(contacts.coincident, [0]);
        assert!(matches!(
            contacts.points.as_slice(),
            [(AtlasBound::Wall(_), 0b0011), (AtlasBound::Port(_), 0b1100)]
                | [(AtlasBound::Port(_), 0b1100), (AtlasBound::Wall(_), 0b0011)]
        ));
        Ok(())
    }

    #[test]
    fn exact_midpoint_splits_an_atlas_carrier_in_both_traversals() -> Result<()> {
        let frame = GeographicFrame::crs84();
        let line = crate::io::parse_wkt("LINESTRING (10 0, 40 0)")?;
        let source = Arc::new(RetainedSphericalSource::build(&[line], frame, None)?);
        let atlas = &source.cells.atlas;
        let predicates = atlas.events().predicates();
        let wall = predicates.original(frame, Point::new_raw_xy(25.0, 0.0))?;
        let dart = only_carrier(&source);
        let bounds = source.carrier_bounds(dart).expect("one original carrier");
        let contacts = source
            .piece_wall_contacts(dart, WindowWall::Meridian(&wall))?
            .expect("the equator is not coincident with a meridian");
        let [contact]: [AtlasBound; 1] = contacts.try_into().ok().expect("one strict contact");
        assert!(matches!(contact, AtlasBound::Wall(_)));
        let middle = ExactRational::from_f64(0.5);
        let [first, last] = bounds.split_at(contact.clone())?.expect("strict split");
        let [reverse_last, reverse_first] = bounds
            .reversed()
            .split_at(contact)?
            .expect("strict reverse split");
        assert_eq!(first.against_probe(&middle)?[1], Ordering::Equal);
        assert_eq!(last.against_probe(&middle)?[0], Ordering::Equal);
        assert_eq!(reverse_first.against_probe(&middle)?[0], Ordering::Equal);
        assert_eq!(reverse_last.against_probe(&middle)?[1], Ordering::Equal);
        let station = last.interior_nomination()?.expect("nonempty interval");
        let shortened = last
            .restrict_stations([None, Some(station.clone())])?
            .expect("an interior station shortens the use");
        assert!(matches!(shortened.directed[0], AtlasBound::Wall(_)));
        assert_eq!(shortened.against_probe(&station)?[1], Ordering::Equal);
        let exact_contact = shortened
            .intersect_probes([&middle, &middle])?
            .expect("closed interval includes the exact wall contact");
        assert!(exact_contact.compare_bounds()?.is_eq());
        assert!(matches!(exact_contact.directed[0], AtlasBound::Wall(_)));
        let point = source.sample_even(last.span(), &station)?;
        if last.compare_bounds()?.is_lt() {
            assert_eq!(last.against_probe(&station)?, [
                Ordering::Less,
                Ordering::Greater
            ]);
        } else {
            assert_eq!(last.against_probe(&station)?, [
                Ordering::Greater,
                Ordering::Less
            ]);
        }
        assert!(point.x > 10.0 && point.x < 40.0 && !same_topological_coordinate(point.x, 25.0));
        assert!(same_topological_coordinate(point.y, 0.0));
        Ok(())
    }
}
