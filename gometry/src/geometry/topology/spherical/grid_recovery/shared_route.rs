//! Propagation of one exact route insertion to the original shared atom's owners.
//!
//! Candidate coincidence cannot create an original owner. Propagation follows
//! the live children of the same original atom in each owner's direction.

use std::collections::{BTreeMap, BTreeSet};

use super::super::atoms::AtomGeometry;
use super::{
    Carrier, JointEdit, OriginalEvents, Result, RoutedLink, SourceFragment, SourceStation, Work,
    charge_lookup, exact_edit_is_inside,
};

/// Original atoms with multiple directed owners. Built only when a drawing
/// needs exact-event repair; native coincidence cannot add an owner.
#[derive(Default)]
pub(super) struct SharedRouteAtoms {
    by_ends: BTreeMap<[u32; 2], Vec<(usize, bool)>>,
    sources: BTreeSet<usize>,
}

impl SharedRouteAtoms {
    /// Record overlap using the issuing occurrence bank, before any route edits.
    pub(super) fn new(original: &OriginalEvents, work: &mut impl Work) -> Result<Self> {
        let mut shared = Self::default();
        for atom in original.atoms().atoms() {
            work.charge_into_error(1)?;
            let AtomGeometry::Span(ends) = atom.geometry else {
                continue;
            };
            let uses = original.atoms().occurrences(atom);
            if uses.len() < 2 {
                continue;
            }
            work.charge_product_into_error(uses.len(), 1)?;
            let mut owners = Vec::with_capacity(uses.len());
            for &id in uses {
                let (occurrence, word) = original.occurrence_with_word(id);
                let SourceFragment::Edge { source, .. } = word.source() else {
                    unreachable!("an original span belongs to an edge")
                };
                let forward = occurrence.endpoints == ends;
                charge_lookup(shared.sources.len(), work)?;
                shared.sources.insert(source);
                owners.push((source, forward));
            }
            charge_lookup(shared.by_ends.len(), work)?;
            shared.by_ends.insert(ends, owners);
        }
        Ok(shared)
    }

    /// Find directed original owners for an atom's ordered physical endpoints.
    pub(super) fn owners(
        &self,
        ends: [u32; 2],
        work: &mut impl Work,
    ) -> Result<Option<&[(usize, bool)]>> {
        charge_lookup(self.by_ends.len(), work)?;
        Ok(self.by_ends.get(&ends).map(Vec::as_slice))
    }

    /// Return companion insertions on this particular child of a common atom.
    /// Earlier group edits propagated one retained ray to every owner, so
    /// endpoint event IDs and live ray certificates suffice to match children.
    pub(super) fn companions(
        &self,
        edit: &JointEdit,
        links: &[RoutedLink],
        original: &OriginalEvents,
        carriers: &[Carrier],
        work: &mut impl Work,
    ) -> Result<Option<Vec<JointEdit>>> {
        use SourceStation::{Event, Wall};
        if self.sources.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let Some(link) = links.get(edit.index) else {
            return Ok(None);
        };
        charge_lookup(self.sources.len(), work)?;
        if !self.sources.contains(&link.source) {
            return Ok(Some(Vec::new()));
        }
        let Some(first) = original_endpoint(links, edit.index, link.source, false, work)? else {
            return Ok(None);
        };
        let Some(last) = original_endpoint(links, edit.index, link.source, true, work)? else {
            return Ok(None);
        };
        let forward = first < last;
        let ends = [first.min(last), first.max(last)];
        let Some(owners) = self.owners(ends, work)? else {
            return Ok(Some(Vec::new()));
        };
        if !owners.contains(&(link.source, forward)) {
            return Ok(None);
        }
        let Wall(ray) = &edit.station else {
            return Ok(None);
        };
        let same_bound = |a: &Option<SourceStation>, b: &Option<SourceStation>| match (a, b) {
            (Some(Event(a)), Some(Event(b))) => a == b,
            (Some(Wall(a)), Some(Wall(b))) => a.same_retained_ray(b),
            _ => false,
        };
        let mut companions = Vec::new();
        for &(source, direction) in owners {
            work.charge_into_error(1)?;
            if source == link.source && direction == forward {
                continue;
            }
            let reversed = direction != forward;
            let [start, end] = &link.stations;
            let mut matched = None;
            for (index, other) in links.iter().enumerate() {
                work.charge_into_error(1)?;
                let [first, last] = &other.stations;
                let [from, to] = if reversed {
                    [last, first]
                } else {
                    [first, last]
                };
                if source == other.source
                    && same_bound(start, from)
                    && same_bound(end, to)
                    && matched.replace((index, other)).is_some()
                {
                    return Ok(None);
                }
            }
            let Some((index, other)) = matched else {
                return Ok(None);
            };
            let [Some(lo), Some(hi)] = &other.stations else {
                return Ok(None);
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "common atom owners name original source carriers in this routing invocation"
            )]
            let carrier = &carriers[source];
            let [first, last] = other.points;
            let station = carrier.shared_station(ray, work)?;
            let clock = station.fraction;
            if !(0.0 < clock
                && clock < 1.0
                && exact_edit_is_inside([lo, hi], &station, original, carrier, work)?
                && carrier.admits_link([first, edit.site], work)?
                && carrier.admits_link([edit.site, last], work)?)
            {
                return Ok(None);
            }
            companions.push(JointEdit {
                index,
                site: edit.site,
                clock,
                station: Wall(station),
            });
        }
        Ok(Some(companions))
    }
}

/// Find the original event bounding this child, skipping inserted wall rays.
fn original_endpoint(
    links: &[RoutedLink],
    mut index: usize,
    source: usize,
    downstream: bool,
    work: &mut impl Work,
) -> Result<Option<u32>> {
    loop {
        work.charge_into_error(1)?;
        let Some(link) = links.get(index).filter(|link| link.source == source) else {
            return Ok(None);
        };
        let [start, end] = &link.stations;
        match if downstream { end } else { start } {
            Some(SourceStation::Event(id)) => return Ok(Some(*id)),
            Some(SourceStation::Wall(_)) if downstream => index = index.wrapping_add(1),
            Some(SourceStation::Wall(_)) if index != 0 => index = index.wrapping_sub(1),
            _ => return Ok(None),
        }
    }
}
