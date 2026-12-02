//! Ordered visits and field receipts for one source-backed meridian return.

use std::collections::BTreeSet;

use super::super::grid_cells::{Carrier, ExactStation, Lattice, VisitLimit};
use super::{InducedStation, SourceSiteClocks, incomplete};
use crate::error::{ResourceError, Result};
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::predicates::Direction;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::spherical::charge_lookup;
use crate::geometry::{ExactRational, Point, PointKey, same_topological_coordinate};
use crate::work::Work;

/// A certified visit word and the source interval and field receipts it replaces.
pub(super) struct MeridianReturn {
    /// Positions of the replaced induced visits in the source word.
    pub(super) range: std::ops::Range<usize>,
    /// Replacement visits in the original source direction.
    pub(super) visits: Vec<(Point, InducedStation)>,
    /// One original source clock for each site whose visits repeat.
    pub(super) donors: Vec<(Point, ExactRational)>,
}

/// Install the geometry word and its one-per-source field receipts together.
pub(super) fn install(
    MeridianReturn {
        range,
        visits,
        donors,
    }: MeridianReturn,
    source: usize,
    offset: usize,
    induced: &mut Vec<(Point, InducedStation)>,
    repeats: &mut BTreeSet<usize>,
    clocks: &mut SourceSiteClocks,
    work: &mut impl Work,
) -> Result<()> {
    // The relative range was issued against the suffix beginning at `offset`.
    let start = offset.wrapping_add(range.start);
    let stop = offset.wrapping_add(range.end);
    let replayed = induced
        .len()
        .wrapping_sub(start)
        .checked_add(visits.len())
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_product_into_error(replayed, 1)?;
    let mut seen = BTreeSet::new();
    for (i, (site, _)) in visits.iter().enumerate() {
        charge_lookup(seen.len(), work)?;
        if !seen.insert(PointKey::new(*site)) {
            charge_lookup(repeats.len(), work)?;
            repeats.insert(start.checked_add(i).ok_or(ResourceError::SizeOverflow)?);
        }
    }
    induced.splice(start..stop, visits);
    for (site, clock) in donors {
        charge_lookup(clocks.len(), work)?;
        if clocks
            .insert((source, PointKey::new(site)), clock)
            .is_some()
        {
            return Err(incomplete("conflicting meridian return field receipts"));
        }
    }
    Ok(())
}

/// Sweep one proved whole-source return fibre exactly once, in canonical
/// physical direction. Reverse its geometry clocks for the original word,
/// while keeping the first physical component's sole field receipt.
pub(super) fn canonical_fibre(
    frame: GeographicFrame,
    [a, b]: [Point; 2],
    carrier: &Carrier,
    grid: &Lattice,
    site: Point,
    bounds: [VisitLimit<'_>; 2],
    work: &mut impl Work,
) -> Result<Option<(Vec<ExactStation>, Option<ExactRational>)>> {
    let reverse = (b.x - a.x) * frame.longitude_orientation_sign() < 0.;
    let components = if reverse {
        let Some(canonical) = Carrier::in_frame(frame, [b, a], work)? else {
            return Ok(None);
        };
        canonical.exact_components(grid, site, [bounds[1], bounds[0]], false, work)?
    } else {
        carrier.exact_components(grid, site, bounds, false, work)?
    };
    let Some(mut components) = components else {
        return Ok(None);
    };
    let mut clock = match components.as_slice() {
        [first, _, ..] => Some(ExactRational::from_f64(first.fraction)),
        _ => None,
    };
    if reverse {
        if let Some(clock) = &mut clock {
            *clock = ExactRational::one().try_subtract_with_work(clock, work)?;
        }
        components.reverse();
        for station in &mut components {
            work.charge_into_error(1)?;
            station.fraction = 1. - station.fraction;
        }
    }
    Ok(Some((components, clock)))
}

/// Nominate a whole ordinary meridian return from ordered visit components
/// between immutable authored contacts. The native reviewer still decides
/// whether the resulting segments and incidences are acceptable.
pub(super) fn prepare(
    frame: GeographicFrame,
    endpoints: [Point; 2],
    carrier: &Carrier,
    grid: &Lattice,
    site: Point,
    [first, last]: [Direction<'_>; 2],
    induced: &[(Point, InducedStation)],
    measured: bool,
    work: &mut impl Work,
) -> Result<Option<MeridianReturn>> {
    let bounds = [first, last].map(VisitLimit::Direction);
    if carrier
        .exact_components(grid, site, bounds, false, work)?
        .is_none_or(|components| components.len() != 2)
    {
        return Ok(None);
    }
    let mut begin = None;
    let mut end = 0;
    let mut visits = Vec::new();
    let mut donors = Vec::new();
    let mut west_to_east = None;
    for (index, (marker, source)) in induced.iter().enumerate() {
        work.charge_into_error(1)?;
        let probe;
        let station = match source {
            InducedStation::Wall(station) => station,
            InducedStation::Probe { time, fraction } => {
                probe = carrier.exact_probe(*time, *fraction, work)?;
                &probe
            },
        };
        if !carrier.wall_to_direction(station, first, work)?.is_gt() {
            continue;
        }
        if !carrier.wall_to_direction(station, last, work)?.is_lt() {
            break;
        }
        if !same_topological_coordinate(marker.x, site.x)
            || same_topological_coordinate(marker.y, site.y)
        {
            return Ok(None);
        }
        begin.get_or_insert(index);
        end = index.wrapping_add(1);
        let Some(components) = carrier.exact_components(grid, *marker, bounds, false, work)? else {
            return Ok(None);
        };
        match components.len() {
            0 => return Ok(None),
            1 => {
                // An existing qualified witness supplies the generated field
                // clock; an inverse component does not replace it gratuitously.
                work.charge_into_error(1)?;
                visits.push((*marker, source.clone()));
            },
            _ => {
                let mut components = components;
                if measured {
                    // This recurrence factory has no wrapped or polar lift.
                    // Exclude cut endpoints explicitly: a signed spelling
                    // there is not a physical west/east order.
                    let [a, b] = endpoints;
                    if !grid.ordinary_area_pin(a)
                        || !grid.ordinary_area_pin(b)
                        || same_topological_coordinate(a.x, b.x)
                    {
                        return Ok(None);
                    }
                    let reversed = (b.x - a.x) * frame.longitude_orientation_sign() < 0.;
                    if reversed {
                        if west_to_east.is_none() {
                            west_to_east = Carrier::in_frame(frame, [b, a], work)?;
                        }
                        let Some(canonical) = &west_to_east else {
                            return Ok(None);
                        };
                        let Some(ordered) = canonical.exact_components(
                            grid,
                            *marker,
                            [bounds[1], bounds[0]],
                            false,
                            work,
                        )?
                        else {
                            return Ok(None);
                        };
                        if ordered.len() != components.len() {
                            return Ok(None);
                        }
                        components = ordered;
                    }
                    // The first connected component in physical west-to-east
                    // order owns the vote, regardless of representative distance.
                    // Use the canonical sweep's retained clock in either input
                    // orientation; topology still consumes both directed visits.
                    let Some(first_component) = components.first() else {
                        return Ok(None);
                    };
                    let mut clock = ExactRational::from_f64(first_component.fraction);
                    if reversed {
                        clock = ExactRational::one().try_subtract_with_work(&clock, work)?;
                        components.reverse();
                        for station in &mut components {
                            work.charge_into_error(1)?;
                            station.fraction = 1. - station.fraction;
                        }
                    }
                    work.charge_into_error(1)?;
                    donors.push((*marker, clock));
                }
                work.charge_product_into_error(components.len(), 1)?;
                visits.extend(
                    components
                        .into_iter()
                        .map(|s| (*marker, InducedStation::Wall(s))),
                );
            },
        }
    }
    let Some(begin) = begin else {
        return Ok(None);
    };
    finish(
        MeridianReturn {
            range: begin..end,
            visits,
            donors,
        },
        carrier,
        site,
        work,
    )
}

pub(super) fn finish(
    mut prepared: MeridianReturn,
    carrier: &Carrier,
    site: Point,
    work: &mut impl Work,
) -> Result<Option<MeridianReturn>> {
    let visits = &mut prepared.visits;
    try_sort_by_with_work(visits, work, |a, b, w| a.1.compare(&b.1, carrier, w))?;
    // Between equal authored rows, latitude along the original minor arc
    // can turn once. Ordered visits must follow the same one-turn meridian
    // word, with both traversals backed by the independently owned cells.
    let mut before = site.y;
    let mut first_step = None;
    let mut return_step = false;
    for after in visits
        .iter()
        .map(|(p, _)| p.y)
        .chain(std::iter::once(site.y))
    {
        work.charge_into_error(1)?;
        let step = before.total_cmp(&after);
        if step.is_eq() {
            return Ok(None);
        }
        let outward = *first_step.get_or_insert(step);
        if step != outward {
            return_step = true;
        } else if return_step {
            return Ok(None);
        }
        before = after;
    }
    Ok(Some(prepared))
}
