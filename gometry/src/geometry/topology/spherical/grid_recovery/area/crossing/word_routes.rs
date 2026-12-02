//! Directed crossing words and their first transverse fan certificate.
//!
//! Complete original edge words supply link clocks. Collapsed contact spans
//! are omitted without transferring their clock to an adjacent link. This
//! phase prepares links only after checking the ordinary four-leg fans; the
//! caller still owns global faces, root hosting and higher-valence review.

use std::collections::BTreeSet;

use super::super::super::{OccurrenceLedger, SourceStation};
use super::{EventImage, OriginalEvents, OriginalImages, RoutedLink, Station};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::predicates::Direction;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::topology::spherical::emission::projected_field_parameter_with_work;
use crate::geometry::{ExactRational, Point};
use crate::work::Work;

/// Prepare the original words' directed links, declining on a nonmonotone
/// clock or a reversed transverse fan. Fan rows and site rows belong to the
/// original bank; neither is indexed by a routed coordinate identity.
#[expect(
    clippy::indexing_slicing,
    reason = "fan rows are issued for every original event and indexed by the original word's visit IDs"
)]
pub(super) fn prepare(
    frame: GeographicFrame,
    original: &OriginalEvents,
    ledger: &OccurrenceLedger<'_>,
    edges: &[[Point; 2]],
    images: &OriginalImages,
    contact_contractions: &BTreeSet<[u32; 2]>,
    glued: &BTreeSet<usize>,
    work: &mut impl Work,
) -> Result<Option<Vec<RoutedLink>>> {
    work.charge_product_into_error(images.len(), 1)?;
    let mut fans = vec![[None::<[u32; 2]>; 2]; images.len()];
    let mut links = Vec::new();
    let predicates = original.predicates();
    // The ledger admitted exactly one whole word per original edge.
    for (source, (word, &edge)) in ledger.edge_words().iter().zip(edges).enumerate() {
        work.charge_into_error(1)?;
        let mut previous: Option<(u32, Point, ExactRational)> = None;
        let visits = word.visits();
        // Center each interior triple on its visit; endpoints have no legs.
        // A singleton keeps the first endpoint clock, as before.
        let triples = std::iter::once(None)
            .chain(visits.array_windows::<3>().map(Some))
            .chain(std::iter::once(None));
        for (i, (&id, neighbors)) in visits.iter().zip(triples).enumerate() {
            work.charge_into_error(2)?;
            let EventImage { site, station } = images.by_event(id as usize);
            let clock = if i == 0 {
                ExactRational::zero()
            } else if let Some(&[before, _, after]) = neighbors {
                let ray = match station {
                    Station::AnchoredInterior { source: owner, ray } if source == *owner => ray,
                    Station::SharedInterior { ray } => ray,
                    Station::Crossing { ray } => {
                        let mut owners = ledger.interior_owners(id as usize);
                        work.charge_product_into_error(ledger.owners(id as usize).len(), 1)?;
                        if let (Some(a), Some(b), None) =
                            (owners.next(), owners.next(), owners.next())
                        {
                            let [first, second] = &mut fans[id as usize];
                            let legs = if source == a {
                                first
                            } else if source == b {
                                second
                            } else {
                                return Ok(None);
                            };
                            *legs = Some([before, after]);
                        }
                        ray
                    },
                    Station::Stored | Station::Detached | Station::AnchoredInterior { .. } => {
                        return Ok(None);
                    },
                };
                projected_field_parameter_with_work(frame, edge, [0., 1.], || Ok(ray), work)?
            } else {
                ExactRational::one()
            };
            if let Some((before, start, from)) = previous.take() {
                if !from.try_cmp_with_work(&clock, work)?.is_lt() {
                    return Ok(None);
                }
                let mut pair = [before, id];
                pair.sort_unstable();
                if !contact_contractions.is_empty() {
                    charge_lookup(contact_contractions.len(), work)?;
                }
                if contact_contractions.contains(&pair) {
                    // The two directed clocks survive as the exit of the
                    // incoming link and the entry of the outgoing link.
                    previous = Some((id, *site, clock));
                    continue;
                }
                links.push(RoutedLink {
                    source,
                    points: [start, *site],
                    stations: [
                        Some(SourceStation::Event(before)),
                        Some(SourceStation::Event(id)),
                    ],
                    parameters: [from, clock.try_clone_with_work(work)?],
                });
            }
            previous = Some((id, *site, clock));
        }
    }
    for (id, (EventImage { site, station }, fan)) in images.rows().zip(fans).enumerate() {
        work.charge_into_error(1)?;
        if !matches!(station, Station::Crossing { .. }) {
            continue;
        }
        if !glued.is_empty() {
            charge_lookup(glued.len(), work)?;
        }
        if glued.contains(&id) {
            continue;
        }
        let [Some([a, b]), Some([c, d])] = fan else {
            // Higher-valence events are checked by the existing exact
            // original/drawn dart permutation, not a four-slot preflight.
            continue;
        };
        let orientation = predicates.orientation_with_work(
            original.direction(id as u32),
            original.direction(a),
            original.direction(c),
            work,
        )?;
        let order = match orientation {
            ExactSign::Positive => [a, c, b, d],
            ExactSign::Negative => [a, d, b, c],
            ExactSign::Zero => return Ok(None),
        };
        let center = predicates.original_with_work(frame, *site, work)?;
        work.charge_product_into_error(order.len(), 1)?;
        let [a, b, c, d] = order;
        let mut prepare = |neighbor| {
            predicates.original_with_work(frame, images.by_event(neighbor as usize).site, work)
        };
        let neighbors = [prepare(a)?, prepare(b)?, prepare(c)?, prepare(d)?];
        // At a proper original crossing, both carrier pairs depart in
        // opposite directions. In the routed fan the four positive turns
        // (each strictly < pi) must sum to one turn, proving the exact
        // order without imposing straightness on either routed carrier.
        for (first, next) in neighbors.iter().zip(neighbors.iter().cycle().skip(1)) {
            work.charge_into_error(1)?;
            if predicates.orientation_with_work(
                Direction::Original(&center),
                Direction::Original(first),
                Direction::Original(next),
                work,
            )? != ExactSign::Positive
            {
                return Ok(None);
            }
        }
    }
    Ok(Some(links))
}
