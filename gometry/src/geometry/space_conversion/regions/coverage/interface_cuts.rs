//! Canonical original-interface sample intent for one joint rendering operation.
//!
//! Qualified interfaces retain immutable native-span/root bindings. This module
//! unions their exact common fractions and returns original geometry addresses;
//! current source views issue the projection used to execute those addresses.

use std::collections::{BTreeMap, HashMap};

use super::contacts::ContactEvent;
use super::input::CapturedCoverage;
use super::interfaces::{OriginalContactRotation, OriginalHostGerm, OriginalPairRelations};
use super::relation::PairSide;
use super::shared::{ExactMeridian, MeridianStation, RetainedSharedInterval};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::retained_exact::edges::retained_source_parameter_exact;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::source_curve::SourceCurve;
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryCarrier as OriginalKey, OriginalGeometryLocation, OriginalSampleSet,
};
use crate::geometry::{ExactRational, GeometryErrorKind, OriginalSource, Point};

mod chart;

pub(super) use chart::CurrentChartInterface;

/// An indexed original use of one admitted shared relationship.
#[derive(Clone, Copy)]
enum InterfaceUse {
    Carrier { interface: usize, interval: usize },
    Foreign { interface: usize, interval: usize },
}

/// Directory slot owning physical meridian order for both directed uses.
#[derive(Clone, Copy)]
struct MeridianOwner(usize);

impl MeridianOwner {
    /// Whether this contributor owns the shared physical sequence.
    const fn owns(self, index: usize) -> bool {
        self.0 == index
    }

    /// Resolve a column allocated once over the complete shared-interface directory.
    #[expect(
        clippy::indexing_slicing,
        reason = "the station and merge columns each have one entry per directory slot"
    )]
    const fn read<T>(self, column: &[T]) -> &T {
        &column[self.0]
    }

    /// Submit to the joint physical meridian, not to its other directed spelling.
    #[expect(
        clippy::indexing_slicing,
        reason = "only the issuing interface directory chooses a meridian owner"
    )]
    fn nominate(self, column: &mut [Vec<MeridianStation>], station: MeridianStation) {
        column[self.0].push(station);
    }
}

/// One qualified interval between its actual immutable original groups.
struct SharedInterface {
    groups: [usize; 2],
    original: RetainedSharedInterval,
    /// Whole mixed meridian law and its operation-local station owner.
    meridian: Option<(ExactMeridian, MeridianOwner)>,
}

impl SharedInterface {
    /// The issuing side of a known contributor of this interface.
    const fn side_for(&self, group: usize) -> PairSide {
        let [_, foreign] = self.groups;
        if foreign == group {
            PairSide::Foreign
        } else {
            PairSide::Carrier
        }
    }
}

/// Contact and host intent in one immutable ordered original-pair namespace.
struct OriginalPairEvents {
    groups: [usize; 2],
    contacts: Vec<ContactEvent>,
    hosts: Vec<OriginalHostGerm>,
    rotations: Vec<OriginalContactRotation>,
}

impl OriginalPairEvents {
    /// The event cited by a rotation from this same pair's contact directory.
    #[expect(
        clippy::indexing_slicing,
        reason = "rotation admission records the stable contact slot in its pair"
    )]
    fn rotation_contact(&self, rotation: &OriginalContactRotation) -> &ContactEvent {
        &self.contacts[rotation.contact]
    }
}

/// Qualified original relationships indexed independently of any current view.
///
/// The enclosing coverage owns the original groups in these stable positions.
/// Source coordinates, target samples and selector receipts are not cached here.
pub(super) struct OriginalInterfaceDirectory {
    pairs: Vec<OriginalPairEvents>,
    shared: Vec<SharedInterface>,
    uses: BTreeMap<(usize, OriginalKey), Vec<InterfaceUse>>,
}

/// Operation-owned common fractions; persistent interfaces remain immutable.
pub(super) struct InterfaceSamples<'original> {
    originals: &'original OriginalInterfaceDirectory,
    fractions: Vec<Vec<ExactRational>>,
    meridians: Vec<Vec<MeridianStation>>,
    /// Original endpoint recipes, distinct from current Chart and meridian events.
    original_endpoints: Vec<[std::cell::OnceCell<ContactEvent>; 2]>,
    /// Recipient recipes cached from the retained origin stations for this pass.
    events: Vec<Vec<ContactEvent>>,
    /// Prepared once from the selected source views, which station insertion
    /// does not replace. Other interface models retain their existing clocks.
    current_chart: Option<Vec<Option<CurrentChartInterface>>>,
}

/// Merge the just-submitted suffix into the existing exact schedule. An equal
/// incoming origin cannot replace the already issued recipe. The result marks
/// retained events in their original order, or is absent when nothing changed.
fn merge_meridian_stations(
    law: &ExactMeridian,
    stations: &mut Vec<MeridianStation>,
    issued: usize,
) -> Result<Option<Vec<bool>>> {
    if stations.len() == issued {
        return Ok(None);
    }
    let mut incoming = stations.split_off(issued);
    try_sort_by(&mut incoming, |a, b| law.compare(a, b))?;
    let mut unique: Vec<MeridianStation> = Vec::with_capacity(incoming.len());
    for station in incoming {
        if let Some(last) = unique.last_mut()
            && law.compare(last, &station)?.is_eq()
        {
            last.retain_equal(station);
        } else {
            unique.push(station);
        }
    }
    let mut incoming = unique.into_iter().peekable();
    let old = std::mem::take(stations);
    let mut retained = Vec::with_capacity(old.len().wrapping_add(incoming.len()));
    for station in old {
        while let Some(next) = incoming.peek() {
            match law.compare(next, &station)? {
                std::cmp::Ordering::Less => {
                    stations.push(incoming.next().expect("the incoming station was peeked"));
                    retained.push(false);
                },
                std::cmp::Ordering::Equal => {
                    incoming.next();
                    break;
                },
                std::cmp::Ordering::Greater => break,
            }
        }
        stations.push(station);
        retained.push(true);
    }
    for station in incoming {
        stations.push(station);
        retained.push(false);
    }
    Ok((stations.len() != issued).then_some(retained))
}

/// Source-cut progress, independent of native common-coordinate admission.
pub(super) struct CutUnionProgress {
    pub(super) advanced: bool,
    /// Native sampler uses still require original parameter correspondence.
    pub(super) needs_projection: bool,
}

enum InterfaceStation {
    Outside,
    At(ExactRational),
    NeedsProjection,
}

/// Classify a parameter against one retained directed affine interval.
fn interface_station(
    limits: &[ExactRational; 2],
    parameter: &ExactRational,
) -> Result<InterfaceStation> {
    let [start, end] = limits;
    let fraction = parameter
        .try_subtract(start)?
        .try_quotient(&end.try_subtract(start)?)?;
    Ok(
        if fraction.try_cmp(&ExactRational::zero())?.is_lt()
            || fraction.try_cmp(&ExactRational::one())?.is_gt()
        {
            InterfaceStation::Outside
        } else {
            InterfaceStation::At(fraction)
        },
    )
}

/// Chosen original addresses, indexed only for this union pass.
///
/// Fractions remain authoritative. Replaying an address issued by this same
/// station set must not send it through another numerical inverse round trip.
type IssuedStations = BTreeMap<(usize, usize), HashMap<OriginalGeometryLocation, ExactRational>>;

impl OriginalInterfaceDirectory {
    /// Read an original interface named by this directory's own use index.
    #[expect(
        clippy::indexing_slicing,
        reason = "interface IDs are issued by this directory after admitting the original pair"
    )]
    fn shared_interface(&self, index: usize) -> &SharedInterface {
        &self.shared[index]
    }

    /// Original cyclic relationships with their captured contact and pair IDs.
    pub(super) fn contact_rotations(
        &self,
    ) -> impl Iterator<Item = (usize, [usize; 2], &ContactEvent, &OriginalContactRotation)> {
        self.pairs.iter().enumerate().flat_map(|(index, pair)| {
            pair.rotations.iter().map(move |rotation| {
                (
                    index,
                    pair.groups,
                    pair.rotation_contact(rotation),
                    rotation,
                )
            })
        })
    }

    /// Original contact events with their stable directory-local identities.
    pub(super) fn contact_events(
        &self,
    ) -> impl Iterator<Item = (usize, usize, [usize; 2], &ContactEvent)> {
        self.pairs.iter().enumerate().flat_map(|(pair, events)| {
            events
                .contacts
                .iter()
                .enumerate()
                .map(move |(event, contact)| (pair, event, events.groups, contact))
        })
    }

    /// Immutable foreign germs whose carrier face hosts must be re-established.
    pub(super) fn host_germs(&self) -> impl Iterator<Item = ([usize; 2], &OriginalHostGerm)> {
        self.pairs
            .iter()
            .flat_map(|pair| pair.hosts.iter().map(|germ| (pair.groups, germ)))
    }

    /// Qualified original relationships, without any earlier target assignment.
    ///
    /// Every rendering operation re-admits these originals on its own held maps.
    pub(super) fn shared_intervals(
        &self,
    ) -> impl Iterator<Item = ([usize; 2], &RetainedSharedInterval)> {
        self.shared
            .iter()
            .map(|interface| (interface.groups, &interface.original))
    }

    /// Bind qualified pairs to the SAME originals used for their admission.
    ///
    /// No pending station candidate can enter OriginalPairRelations. Indexing
    /// original roots here does not project through a derived or sewn view.
    pub(super) fn new(
        captured: &CapturedCoverage,
        pairs: Vec<([usize; 2], OriginalPairRelations)>,
    ) -> Result<Self> {
        let mut events = Vec::with_capacity(pairs.len());
        let mut shared = Vec::<SharedInterface>::new();
        let mut uses = BTreeMap::<_, Vec<_>>::new();
        let mut foreign_groups = std::collections::BTreeSet::new();
        for (groups, pair) in pairs {
            events.push(OriginalPairEvents {
                groups,
                contacts: pair.contacts,
                hosts: pair.hosts,
                rotations: pair.rotations,
            });
            for original in pair.shared {
                let interface = shared.len();
                for (interval, carrier) in original.originals().carriers.iter().enumerate() {
                    let use_ = InterfaceUse::Carrier {
                        interface,
                        interval,
                    };
                    uses.entry((groups[0], OriginalKey::NativeSpan(carrier.span)))
                        .or_default()
                        .push(use_);
                    for root in captured.group(groups[0]).native_span_roots(carrier.span)? {
                        uses.entry((groups[0], OriginalKey::Root(root)))
                            .or_default()
                            .push(use_);
                    }
                }
                for (interval, foreign) in original.originals().foreign.iter().enumerate() {
                    foreign_groups.insert(groups[1]);
                    uses.entry((groups[1], OriginalKey::Root(foreign.root)))
                        .or_default()
                        .push(InterfaceUse::Foreign {
                            interface,
                            interval,
                        });
                }
                let meridian = original.exact_meridian()?.map(|law| {
                    let owner = shared
                        .iter()
                        .find_map(|other| {
                            let (reverse, owner) = other.meridian.as_ref()?;
                            let [a, b] = reverse.spans();
                            (groups == [other.groups[1], other.groups[0]] && law.spans() == [b, a])
                                .then_some(*owner)
                        })
                        .unwrap_or(MeridianOwner(interface));
                    (law, owner)
                });
                shared.push(SharedInterface {
                    groups,
                    original,
                    meridian,
                });
            }
        }
        // A native sampler exports immutable native ancestry, not a fabricated
        // Root fraction. Prepare that foreign lookup once for this directory.
        let mut scratch = Vec::new();
        for group in foreign_groups {
            let source = captured.group(group);
            let count = match &source.source {
                OriginalSource::Planar(source) => source.span_count(),
                OriginalSource::Chart(source) => source.span_count(),
                OriginalSource::Spherical(source) => source.span_count(),
            };
            for span in 0..count {
                for root in source.native_span_roots(span)? {
                    if let Some(interfaces) = uses.get(&(group, OriginalKey::Root(root))) {
                        scratch.extend(interfaces.iter().filter_map(|use_| {
                            matches!(use_, InterfaceUse::Foreign { .. }).then_some(*use_)
                        }));
                    }
                }
                if !scratch.is_empty() {
                    uses.entry((group, OriginalKey::NativeSpan(span)))
                        .or_default()
                        .append(&mut scratch);
                }
            }
        }
        Ok(Self {
            pairs: events,
            shared,
            uses,
        })
    }

    /// Begin this query's source-cut union with both actual interface endpoints.
    pub(super) fn samples(&self) -> InterfaceSamples<'_> {
        let len = self.shared.len();
        InterfaceSamples {
            originals: self,
            fractions: self
                .shared
                .iter()
                .map(|_| vec![ExactRational::zero(), ExactRational::one()])
                .collect(),
            meridians: std::iter::repeat_with(Vec::new).take(len).collect(),
            original_endpoints: std::iter::repeat_with(|| {
                [std::cell::OnceCell::new(), std::cell::OnceCell::new()]
            })
            .take(len)
            .collect(),
            events: std::iter::repeat_with(Vec::new).take(len).collect(),
            current_chart: None,
        }
    }
}

impl InterfaceSamples<'_> {
    /// The immutable relationships whose current operation fractions are owned here.
    pub(super) const fn directory(&self) -> &OriginalInterfaceDirectory {
        self.originals
    }

    /// Every chosen common source station for this directory-local interface.
    #[expect(
        clippy::indexing_slicing,
        reason = "each issued interface owns one fraction row"
    )]
    pub(super) fn shared_fractions(&self, interface: usize) -> &[ExactRational] {
        &self.fractions[interface]
    }

    /// Restrict Chart interfaces against the complete native-use directories
    /// of this render. Host germs remain original obligations on every survivor,
    /// including a use whose peer is absent over part of its range.
    pub(super) fn restrict_chart<'current>(
        &mut self,
        restricted: &[bool],
        captured: &CapturedCoverage,
        domains: impl FnOnce() -> Result<
            Vec<super::super::source_location::OriginalNativeDomain<'current>>,
        >,
    ) -> Result<()> {
        if self.current_chart.is_some() {
            return Ok(());
        }
        let applicable = |shared: &SharedInterface| {
            #[expect(
                clippy::indexing_slicing,
                reason = "one restriction is reported per captured group"
            )]
            let restricted_pair = shared.groups.iter().any(|&group| restricted[group]);
            restricted_pair
                && captured
                    .pair_groups(shared.groups)
                    .iter()
                    .all(|group| matches!(group.source, OriginalSource::Chart(_)))
                && shared.original.has_straight_original_clocks()
        };
        if !self.originals.shared.iter().any(applicable) {
            return Ok(());
        }
        let domains = domains()?;
        let mut charts = Vec::with_capacity(self.originals.shared.len());
        for (shared, fractions) in self.originals.shared.iter().zip(&mut self.fractions) {
            if !applicable(shared) {
                charts.push(None);
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the prepared native domains parallel the original group census"
            )]
            let pair_domains = shared.groups.map(|group| &domains[group]);
            let chart = CurrentChartInterface::collect(&shared.original, pair_domains)?;
            if let CurrentChartInterface::Complete(current) = &chart {
                let mut stations = current.station_seeds()?;
                for fraction in std::mem::take(fractions) {
                    if current.common_at(&fraction)? {
                        stations.push(fraction);
                    }
                }
                try_sort_by(&mut stations, ExactRational::try_cmp)?;
                stations.dedup();
                *fractions = stations;
            }
            charts.push(Some(chart));
        }
        self.current_chart = Some(charts);
        Ok(())
    }

    /// Current Chart decision, absent where this admission does not apply.
    pub(super) fn chart(&self, index: usize) -> Option<&CurrentChartInterface> {
        self.current_chart.as_ref()?.get(index)?.as_ref()
    }

    pub(super) fn sample(&self, index: usize, fraction: &ExactRational) -> Result<ContactEvent> {
        let original = &self.originals.shared_interface(index).original;
        match self.chart(index) {
            Some(CurrentChartInterface::Complete(current)) => {
                current.sample(original, fraction, fraction)
            },
            Some(CurrentChartInterface::Unresolved) | None => self.original_sample(index, fraction),
        }
    }

    /// Issue an original recipe, reusing only the same interval's exact endpoints.
    /// Current Chart recipes and meridian-origin events remain independently owned.
    pub(super) fn original_sample(
        &self,
        index: usize,
        fraction: &ExactRational,
    ) -> Result<ContactEvent> {
        let original = &self.originals.shared_interface(index).original;
        let at_start = fraction.is_zero();
        if !at_start && !fraction.is_one() {
            return original.sample(fraction);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "every original interface owns its own endpoint recipe pair"
        )]
        let [start, end] = &self.original_endpoints[index];
        let endpoint = if at_start { start } else { end };
        endpoint
            .get_or_try_init(|| original.sample(fraction))
            .cloned()
    }

    /// Import any carrier-authored seeds, retaining each in its own clock.
    pub(super) fn prepare_meridians(&mut self, captured: &CapturedCoverage) -> Result<()> {
        let mut changed = false;
        for (interface, fractions) in self.originals.shared.iter().zip(&mut self.fractions) {
            let Some((law, owner)) = &interface.meridian else {
                continue;
            };
            // Draining consumes the pending conversions while preserving capacity.
            for fraction in fractions.drain(..) {
                owner.nominate(&mut self.meridians, law.directed(&fraction)?);
                changed = true;
            }
        }
        if changed {
            // Genuine Root endpoints of a host germ are source requests,
            // not derived observations from a subsequent numerical port.
            for (groups, germ) in self.originals.host_germs() {
                let group = groups[1];
                for address in &germ.foreign {
                    let Some(uses) = self.originals.uses.get(&(group, address.carrier())) else {
                        continue;
                    };
                    for use_ in uses {
                        let index = match *use_ {
                            InterfaceUse::Carrier { interface, .. }
                            | InterfaceUse::Foreign { interface, .. } => interface,
                        };
                        let shared = self.originals.shared_interface(index);
                        let Some((law, owner)) = &shared.meridian else {
                            continue;
                        };
                        let side = shared.side_for(group);
                        if let Some(origin) =
                            law.root_origin(side, &captured.group(group).source, address)?
                        {
                            owner.nominate(&mut self.meridians, origin);
                        }
                    }
                }
            }
        }
        if changed {
            self.refresh_meridians()?;
        }
        Ok(())
    }

    /// Emit new exact origins in physical order for each contributor direction.
    /// An incoming alias does not advance the schedule or replace an issued event.
    fn refresh_meridians(&mut self) -> Result<bool> {
        use super::contacts::CarrierPoint;
        use super::projection::OriginalPointLocations;
        let mut merged = std::iter::repeat_with(|| None)
            .take(self.events.len())
            .collect::<Vec<_>>();
        let mut advanced = false;
        for (index, (((interface, stations), events), result)) in self
            .originals
            .shared
            .iter()
            .zip(&mut self.meridians)
            .zip(&self.events)
            .zip(&mut merged)
            .enumerate()
        {
            let Some((law, owner)) = &interface.meridian else {
                continue;
            };
            if owner.owns(index) {
                *result = merge_meridian_stations(law, stations, events.len())?;
                advanced |= result.is_some();
            }
        }
        for (interface, events) in self.originals.shared.iter().zip(&mut self.events) {
            let Some((law, owner)) = &interface.meridian else {
                continue;
            };
            let Some(merged) = owner.read(&merged) else {
                continue;
            };
            let mut previous = std::mem::take(events).into_iter();
            *events = owner
                .read(&self.meridians)
                .iter()
                .zip(merged)
                .map(|(station, &retained)| {
                    if retained {
                        return Ok(previous
                            .next()
                            .expect("one cached event per retained station"));
                    }
                    let [carrier, foreign] = law.addresses(station)?;
                    let (carrier, carrier_originals) = match carrier {
                        OriginalGeometryLocation::NativeSpan { span, parameter } => {
                            (vec![CarrierPoint { span, parameter }], Vec::new())
                        },
                        address @ (OriginalGeometryLocation::Root { .. }
                        | OriginalGeometryLocation::CoordinateCircleWall { .. }) => {
                            (Vec::new(), vec![address])
                        },
                    };
                    Ok(ContactEvent {
                        carrier,
                        carrier_originals,
                        foreign: vec![OriginalPointLocations {
                            roots: Vec::new(),
                            originals: vec![foreign],
                        }],
                    })
                })
                .collect::<Result<Vec<_>>>()?;
        }
        Ok(advanced)
    }

    /// Whether this report must keep exact origins apart after nomination.
    pub(super) fn is_exact_meridian(&self, index: usize) -> bool {
        self.originals.shared_interface(index).meridian.is_some()
    }

    /// Exact origins from the same schedule that supplies `shared_events`.
    pub(super) fn exact_meridian_origins(
        &self,
        index: usize,
    ) -> Option<(&ExactMeridian, &[MeridianStation])> {
        let (law, owner) = self.originals.shared_interface(index).meridian.as_ref()?;
        Some((law, owner.read(&self.meridians).as_slice()))
    }

    /// Ordered operations to issue and verify on the live sources.
    pub(super) fn shared_events(&self, index: usize) -> Result<Vec<ContactEvent>> {
        let shared = self.originals.shared_interface(index);
        if shared.meridian.is_some() {
            return Ok(self.event_row(index).to_vec());
        }
        self.shared_fractions(index)
            .iter()
            .map(|fraction| self.sample(index, fraction))
            .collect()
    }

    /// Events in this interface's contributor direction, in its shared physical order.
    #[expect(
        clippy::indexing_slicing,
        reason = "each issued interface owns an event row"
    )]
    fn event_row(&self, interface: usize) -> &[ContactEvent] {
        &self.events[interface]
    }

    /// Incorporate all chosen original stations before reprojecting peers.
    ///
    /// Common parameters come from retained source lineage, never target chords.
    /// An unprojected native use stays explicit even when no new cut was found.
    pub(super) fn union_samples(
        &mut self,
        captured: &CapturedCoverage,
        samples: impl IntoIterator<Item = (usize, OriginalSampleSet)>,
    ) -> Result<CutUnionProgress> {
        self.prepare_meridians(captured)?;
        let issued = self.issued_stations()?;
        let mut nominated_meridian = false;
        let mut pending = self
            .fractions
            .iter()
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        let mut needs_projection = false;
        for (group, samples) in samples {
            needs_projection |= !samples.unresolved_locations.is_empty();
            needs_projection |= samples.unresolved_roots.iter().any(|&root| {
                self.originals
                    .uses
                    .contains_key(&(group, OriginalKey::Root(root)))
            });
            for address in samples.locations {
                // The exact wall recipe and a ray fraction share a carrier
                // directory, never an original-address identity.
                let lookup_carrier = address
                    .native_span()
                    .map_or_else(|| address.carrier(), OriginalKey::NativeSpan);
                let Some(uses) = self.originals.uses.get(&(group, lookup_carrier)) else {
                    continue;
                };
                for &use_ in uses {
                    let interface = match use_ {
                        InterfaceUse::Carrier { interface, .. }
                        | InterfaceUse::Foreign { interface, .. } => interface,
                    };
                    let binding = self.originals.shared_interface(interface);
                    if let Some((law, owner)) = &binding.meridian {
                        let side = binding.side_for(group);
                        if self.event_row(interface).iter().any(|event| {
                            event
                                .original_locations(side)
                                .any(|issued| issued == address)
                        }) {
                            continue;
                        }
                        if let Some(origin) = law.origin(side, &address)?.or(law.root_origin(
                            side,
                            &captured.group(group).source,
                            &address,
                        )?) {
                            owner.nominate(&mut self.meridians, origin);
                            nominated_meridian = true;
                        }
                        continue;
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the interface use directory issues IDs in the pending station census"
                    )]
                    let pending_row = &mut pending[interface];
                    if let Some(fraction) = issued
                        .get(&(interface, group))
                        .and_then(|stations| stations.get(&address))
                    {
                        pending_row.push(fraction.clone());
                        continue;
                    }
                    let (interface, station) = self.station(captured, group, &address, use_)?;
                    match station {
                        InterfaceStation::Outside => {},
                        InterfaceStation::At(parameter) => {
                            if let Some(CurrentChartInterface::Complete(current)) =
                                self.chart(interface)
                                && !current.common_at(&parameter)?
                            {
                                continue;
                            }
                            pending_row.push(parameter);
                        },
                        InterfaceStation::NeedsProjection => needs_projection = true,
                    }
                }
            }
        }
        let mut advanced = nominated_meridian && self.refresh_meridians()?;
        for (fractions, incoming) in self.fractions.iter_mut().zip(pending) {
            let before = fractions.len();
            fractions.extend(incoming);
            try_sort_by(fractions, ExactRational::try_cmp)?;
            fractions.dedup();
            advanced |= fractions.len() != before;
        }
        Ok(CutUnionProgress {
            advanced,
            needs_projection,
        })
    }

    /// Derive exact address associations from the already chosen common stations.
    fn issued_stations(&self) -> Result<IssuedStations> {
        let mut issued = IssuedStations::new();
        for (interface, (shared, fractions)) in self
            .originals
            .shared
            .iter()
            .zip(&self.fractions)
            .enumerate()
        {
            for fraction in fractions {
                let event = self.sample(interface, fraction)?;
                for (group, side) in shared.groups.into_iter().zip(PairSide::ALL) {
                    for address in event.original_locations(side) {
                        // Fractions are in ascending order; an alias of an already
                        // issued address retains the earliest fraction on this interface.
                        issued
                            .entry((interface, group))
                            .or_default()
                            .entry(address)
                            .or_insert_with(|| fraction.clone());
                    }
                }
            }
        }
        Ok(issued)
    }

    /// Issue this group's set of original geometry intents for live insertion.
    ///
    /// Pair directions, contact endpoints and interface stations can name the
    /// same immutable address. Geometry intent is set-valued; field occurrence
    /// multiplicity remains in the original source's separate bindings.
    pub(super) fn addresses(&self, group: usize) -> Result<Vec<OriginalGeometryLocation>> {
        let mut output = Vec::new();
        for pair in &self.originals.pairs {
            for contact in &pair.contacts {
                append_contact(group, pair.groups, contact, &mut output);
            }
            if group == pair.groups[1] {
                for germ in &pair.hosts {
                    output.extend(germ.foreign.iter().cloned());
                }
            }
        }
        for (index, interface) in self.originals.shared.iter().enumerate() {
            if !interface.groups.contains(&group) {
                continue;
            }
            for contact in self.shared_events(index)? {
                append_contact(group, interface.groups, &contact, &mut output);
            }
        }
        super::super::source_location::order_original_addresses(&mut output)?;
        Ok(output)
    }

    fn station(
        &self,
        captured: &CapturedCoverage,
        group: usize,
        address: &OriginalGeometryLocation,
        use_: InterfaceUse,
    ) -> Result<(usize, InterfaceStation)> {
        let (interface, interval, side) = match use_ {
            InterfaceUse::Carrier {
                interface,
                interval,
            } => (interface, interval, PairSide::Carrier),
            InterfaceUse::Foreign {
                interface,
                interval,
            } => (interface, interval, PairSide::Foreign),
        };
        let retained = &self.originals.shared_interface(interface).original;
        if let RetainedSharedInterval::MercatorAxis(axis) = retained
            && !axis.is_parallel()
            && let OriginalGeometryLocation::NativeSpan { span, parameter } = address
        {
            let fraction = axis.native_fraction(side, *span, parameter)?;
            let station = match fraction {
                Some(fraction)
                    if !fraction.try_cmp(&ExactRational::zero())?.is_lt()
                        && !fraction.try_cmp(&ExactRational::one())?.is_gt() =>
                {
                    InterfaceStation::At(fraction)
                },
                _ => InterfaceStation::Outside,
            };
            return Ok((interface, station));
        }
        let carrier = matches!(side, PairSide::Carrier);
        let original = retained.originals();
        if !carrier && let OriginalGeometryLocation::NativeSpan { span, parameter } = address {
            let mut found = false;
            let mut selected = None::<ExactRational>;
            for native in original
                .foreign_native
                .iter()
                .filter(|native| native.span == *span)
            {
                found = true;
                let width = native.parameters[1].try_subtract(&native.parameters[0])?;
                if width.is_zero() {
                    return Ok((interface, InterfaceStation::NeedsProjection));
                }
                let fraction = parameter
                    .try_subtract(&native.parameters[0])?
                    .try_quotient(&width)?;
                if fraction.try_cmp(&ExactRational::zero())?.is_lt()
                    || fraction.try_cmp(&ExactRational::one())?.is_gt()
                {
                    continue;
                }
                if selected
                    .as_ref()
                    .is_some_and(|previous| previous != &fraction)
                {
                    return Ok((interface, InterfaceStation::NeedsProjection));
                }
                selected = Some(fraction);
            }
            if found {
                return Ok((
                    interface,
                    selected.map_or(InterfaceStation::Outside, InterfaceStation::At),
                ));
            }
        }
        let parameter = if carrier {
            let carrier = original.carrier(interval);
            match address {
                OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                    return Ok((interface, InterfaceStation::NeedsProjection));
                },
                OriginalGeometryLocation::NativeSpan { span, parameter } => {
                    debug_assert_eq!(*span, carrier.span);
                    parameter.clone()
                },
                OriginalGeometryLocation::Root { root, parameter } => {
                    let source = captured.group(group);
                    // A recorded root image can name a literal carrier limit.
                    // Its geometry station is already known; inverse projection
                    // can turn that endpoint into a distinct interior cut.
                    if parameter.is_zero() || parameter.is_one() {
                        let endpoints = match &source.source {
                            OriginalSource::Chart(chart) => chart
                                .conversion_original_images(*root)
                                .map(|images| (images, chart.span_nodes(carrier.span))),
                            OriginalSource::Spherical(sphere) => sphere
                                .original_images(*root)
                                .map(|images| (images, sphere.span_nodes(carrier.span))),
                            OriginalSource::Planar(_) => None,
                        };
                        if let Some(([first_image, last_image], [first_node, last_node])) =
                            endpoints
                        {
                            let image = if parameter.is_one() {
                                last_image
                            } else {
                                first_image
                            };
                            for (end, limit) in carrier.parameters.iter().enumerate() {
                                if (limit.is_zero() && first_node == image)
                                    || (limit.is_one() && last_node == image)
                                {
                                    return Ok((
                                        interface,
                                        InterfaceStation::At(if end == 0 {
                                            ExactRational::zero()
                                        } else {
                                            ExactRational::one()
                                        }),
                                    ));
                                }
                            }
                        }
                    }
                    if matches!(retained, RetainedSharedInterval::ChartEquator(_))
                        && let OriginalSource::Chart(chart) = &source.source
                    {
                        // Both retained clocks are affine in one original lift.
                        // Recover the native parameter without narrowing a root
                        // cut or rejecting an equivalent longitude spelling.
                        let point = source.geometry_at(address)?;
                        let dart = u32::try_from(carrier.span)
                            .expect("admitted native span")
                            .wrapping_mul(2);
                        let points = chart.conversion_span_points(dart)?;
                        let [first, last] = points;
                        let frame = chart.frame();
                        let connection = frame
                            .longitude()
                            .chart_connection(first.x, last.x)
                            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
                        let parameter = retained_source_parameter_exact(
                            frame,
                            connection.retained(),
                            points.map(|point| point.y),
                            &point,
                        )?;
                        return Ok((interface, match parameter {
                            Some(parameter) => interface_station(&carrier.parameters, &parameter)?,
                            None => InterfaceStation::Outside,
                        }));
                    }
                    if matches!(
                        retained,
                        RetainedSharedInterval::Meridian(_) | RetainedSharedInterval::Equator(_, _)
                    ) || matches!(retained, RetainedSharedInterval::MercatorAxis(_))
                        && matches!(&source.source, OriginalSource::Chart(_))
                    {
                        let parallel = matches!(retained, RetainedSharedInterval::Equator(_, _))
                            || matches!(
                                retained,
                                RetainedSharedInterval::MercatorAxis(axis) if axis.is_parallel()
                            );
                        let root = source
                            .source
                            .catalog()
                            .source_root(*root)
                            .expect("native ancestry references an original root");
                        let [start, end] = &carrier.parameters;
                        let [x0, y0] = source.sample_geometry(carrier.span, start)?;
                        let [x1, y1] = source.sample_geometry(carrier.span, end)?;
                        let (fixed, begin, finish) =
                            if parallel { (y0, x0, x1) } else { (x0, y0, y1) };
                        let (frame, root_points) = match root {
                            RootSourceData::ChartEdge {
                                frame,
                                points,
                                longitude,
                            } if longitude.is_none_or(|branch| branch.periods() == 0) => {
                                (frame, points)
                            },
                            RootSourceData::SphericalEdge { frame, points } => (frame, points),
                            RootSourceData::Point(_)
                            | RootSourceData::PlanarEdge(_)
                            | RootSourceData::ChartEdge { .. } => {
                                return Ok((interface, InterfaceStation::NeedsProjection));
                            },
                        };
                        if root_points.iter().any(|point| {
                            ExactRational::from_f64(if parallel { point.y } else { point.x })
                                != fixed
                                || point.y.abs() >= frame.pole()
                        }) {
                            return Ok((interface, InterfaceStation::NeedsProjection));
                        }
                        let point = SourceCurve::<GeodesicMetric>::from_root(root, None)?
                            .sample_xy(parameter.round()?)?;
                        let point = [point.x, point.y].map(ExactRational::from_f64);
                        let [low, high] = if begin.try_cmp(&finish)?.is_le() {
                            [&begin, &finish]
                        } else {
                            [&finish, &begin]
                        };
                        let [x, y] = &point;
                        let station = if parallel { x } else { y };
                        if station.try_cmp(low)?.is_lt() || station.try_cmp(high)?.is_gt() {
                            return Ok((interface, InterfaceStation::Outside));
                        }
                        source.project_geometry(carrier.span, &point)?
                    } else {
                        let Some(root_source) = source.source.catalog().source_root(*root) else {
                            return Ok((interface, InterfaceStation::NeedsProjection));
                        };
                        let point = match (&source.source, root_source) {
                            (OriginalSource::Planar(_), RootSourceData::PlanarEdge(points)) => {
                                interpolate_rational_segment(
                                    &points.map(|point| {
                                        [point.x, point.y].map(ExactRational::from_f64)
                                    }),
                                    parameter,
                                )?
                            },
                            (OriginalSource::Chart(_), root @ RootSourceData::ChartEdge { .. })
                                if matches!(
                                    retained,
                                    RetainedSharedInterval::ExactIdentity(_)
                                        | RetainedSharedInterval::FixedAffine(_)
                                ) =>
                            {
                                // A qualified straight interface shares geometry,
                                // not its native and original callback clocks.
                                let point = SourceCurve::<GeodesicMetric>::from_root(root, None)?
                                    .sample_xy(parameter.round()?)?;
                                [point.x, point.y].map(ExactRational::from_f64)
                            },
                            _ => return Ok((interface, InterfaceStation::NeedsProjection)),
                        };
                        let parameter = source.project_geometry(carrier.span, &point)?;
                        if source.sample_geometry(carrier.span, &parameter)? != point {
                            return Ok((interface, InterfaceStation::Outside));
                        }
                        parameter
                    }
                },
            }
        } else {
            match address {
                OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                    return Ok((interface, InterfaceStation::NeedsProjection));
                },
                OriginalGeometryLocation::Root { parameter, .. } => parameter.clone(),
                OriginalGeometryLocation::NativeSpan { span, parameter } => {
                    let source = captured.group(group);
                    let foreign = original.foreign_root(interval);
                    let Some(root) = source.source.catalog().source_root(foreign.root) else {
                        return Ok((interface, InterfaceStation::NeedsProjection));
                    };
                    let point = source.sample_geometry(*span, parameter)?;
                    match root {
                        RootSourceData::PlanarEdge(points) => {
                            let line =
                                points.map(|point| [point.x, point.y].map(ExactRational::from_f64));
                            let parameter = project_rational_segment(&line, &point)?;
                            if interpolate_rational_segment(&line, &parameter)? != point {
                                return Ok((interface, InterfaceStation::Outside));
                            }
                            parameter
                        },
                        original @ (RootSourceData::ChartEdge { .. }
                        | RootSourceData::SphericalEdge { .. }) => {
                            let straight_chart =
                                matches!(original, RootSourceData::ChartEdge { .. })
                                    && matches!(
                                        retained,
                                        RetainedSharedInterval::ExactIdentity(_)
                                            | RetainedSharedInterval::FixedAffine(_)
                                    );
                            if !straight_chart
                                && !matches!(
                                    retained,
                                    RetainedSharedInterval::MercatorParallel(_)
                                        | RetainedSharedInterval::Meridian(_)
                                        | RetainedSharedInterval::Equator(_, _)
                                        | RetainedSharedInterval::ChartEquator(_)
                                        | RetainedSharedInterval::MercatorAxis(_)
                                )
                            {
                                return Ok((interface, InterfaceStation::NeedsProjection));
                            }
                            let curve = SourceCurve::<GeodesicMetric>::from_root(original, None)?;
                            let point = Point::new_raw_xy(point[0].round()?, point[1].round()?);
                            ExactRational::from_f64(curve.projection_parameter(point)?)
                        },
                        RootSourceData::Point(_) => {
                            return Ok((interface, InterfaceStation::NeedsProjection));
                        },
                    }
                },
            }
        };
        let fraction = retained.fraction(side, interval, &parameter)?;
        let station = if fraction.try_cmp(&ExactRational::zero())?.is_lt()
            || fraction.try_cmp(&ExactRational::one())?.is_gt()
        {
            InterfaceStation::Outside
        } else {
            InterfaceStation::At(fraction)
        };
        Ok((interface, station))
    }
}

fn append_contact(
    group: usize,
    groups: [usize; 2],
    contact: &ContactEvent,
    output: &mut Vec<OriginalGeometryLocation>,
) {
    if group == groups[0] {
        output.extend(contact.original_locations(PairSide::Carrier));
    }
    if group == groups[1] {
        output.extend(contact.original_locations(PairSide::Foreign));
    }
}

#[cfg(test)]
mod rotation_tests;
