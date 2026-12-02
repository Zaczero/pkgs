//! Source-trace admission for directed chart rings.
//!
//! The existing quotient supplies noded source occurrences. Physical simplicity
//! uses their quotient nodes; closed-lift simplicity instead restores each
//! occurrence's longitude lift. Neither test cancels nonzero retraces. A simple
//! lift still needs the complete face-winding range check before it establishes
//! a single-sheet surface region.

use super::{
    ChartSpan, ChartSpanId, ExactChartPoint, ExactGeographicChartInventory, ExactRational,
    FaceWalkStep, GeometryErrorKind, GlobalFaceWalk, QNode, QNodeId, QPort, ResourceError, Result,
    SourceEdgeKind, SourceRingId, for_each_span_ring_transition, try_sort_by,
};
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::types::SurfaceSide;

/// Source condition established before absolute face occupancy is selected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RingSourceDomain {
    /// Coordinate-plane fill retains its stored-ring winding interpretation.
    Planar,
    /// The nonconstant physical trace traverses one Jordan curve exactly once.
    PhysicalJordan,
    /// The continuous longitude lift is a simple closed planar curve.
    ///
    /// Periodized coverage must still be checked on every global open face
    /// before the surface image is admitted. The physical contact supplies a
    /// witness if that coverage rejects the source.
    ClosedLift(TraceContact),
    /// The source has only point support or a collinear closed longitude lift.
    /// It establishes no areal interior; lower-dimensional support is separate.
    Collapsed,
    /// A nonzero trace contact remains and no simple closed lift establishes a region.
    Invalid(TraceContact),
}

/// A physical source contact that invalidates a non-simple trace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TraceContact {
    /// Multiple occurrences share the interior of this nonconstant span.
    Span(ChartSpanId),
    /// More than two distinct physical departures meet at this node.
    Node(QNodeId),
}

/// A concrete source ring whose trace does not establish ordinary support.
#[derive(Clone, Copy, Debug)]
pub(super) struct SourceRegionIssue {
    /// Original stored ring that failed region admission.
    pub(super) ring: SourceRingId,
    /// A physical contact retained from that ring's source trace.
    pub(super) contact: TraceContact,
    /// Source-trace failures precede a failed closed-lift coverage certificate.
    pub(super) reason: RegionRejection,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum RegionRejection {
    NonSimpleTrace,
    NonUnitCover,
}

/// Face interpretation established once for an original source ring.
#[derive(Clone, Copy, Debug)]
pub(super) enum RingFaceRule {
    /// Coordinate-plane ring winding, independent of stored orientation.
    Planar,
    /// Known lower-dimensional support with no open areal face.
    Collapsed,
    /// The foreground of an invalid ring after choosing its compact repair gauge.
    Repair { background: i64, parity: bool },
    /// The selected directed region, or its opposite for a hole or Right side.
    Level {
        /// Winding level on the physical left side of the original traversal.
        value: i64,
        /// Select the opposite level for Right interiors or hole exclusion.
        invert: bool,
    },
}

impl RingFaceRule {
    pub(super) const fn contains(self, winding: i64) -> bool {
        match self {
            Self::Planar => winding != 0,
            Self::Collapsed => false,
            Self::Repair { background, parity } => {
                let level = if parity {
                    winding.rem_euclid(2)
                } else {
                    winding
                };
                level != background
            },
            Self::Level { value, invert } => (winding == value) ^ invert,
        }
    }
}

struct LiftedEndpoint {
    ring: SourceRingId,
    point: ExactChartPoint,
}

/// Classify source traces without consulting occupied-support products.
///
/// All slices belong to this inventory's already-noded quotient. Original ring
/// order establishes continuity, so a nonempty connected trace with degree two
/// everywhere is a Jordan cycle only when every nonzero span occurrence is unique.
pub(super) fn source_ring_domains(
    sources: &ExactGeographicChartInventory,
    ports: &[QPort],
    nodes: &[QNode],
    spans: &[ChartSpan],
) -> Result<Vec<RingSourceDomain>> {
    let mut domains = sources
        .rings
        .iter()
        .map(|ring| {
            if ring.interior.is_none() {
                RingSourceDomain::Planar
            } else {
                RingSourceDomain::Collapsed
            }
        })
        .collect::<Vec<_>>();
    if domains
        .iter()
        .all(|domain| *domain == RingSourceDomain::Planar)
    {
        return Ok(domains);
    }
    {
        let mut contacts = vec![None; sources.rings.len()];
        let mut last_span = vec![None; sources.rings.len()];
        let mut endpoints = Vec::with_capacity(sources.edges.len().saturating_mul(2));
        // Cut selection avoids source-port longitudes, hence a nonconstant
        // meridian cannot occur as two coincident west/east cut spans. A span
        // ID distinguishes physical curves, including the two sides of a
        // two-vertex pole lens; endpoint-node pairs alone cannot do that.
        for (span_index, span) in spans.iter().enumerate() {
            let first_node = nodes
                .get(span.nodes[0].0 as usize)
                .expect("span nodes belong to the quotient");
            if span.nodes[0] == span.nodes[1] && first_node.pole.is_some() {
                continue;
            }
            for owner in &span.owners {
                let edge = sources
                    .edges
                    .get(owner.source_edge.0 as usize)
                    .expect("span owners belong to the source inventory");
                let SourceEdgeKind::Ring { ring, .. } = edge.kind else {
                    continue;
                };
                let index = ring.0 as usize;
                if domains.get(index) == Some(&RingSourceDomain::Planar) {
                    continue;
                }
                let previous = last_span
                    .get_mut(index)
                    .expect("source ring IDs belong to the inventory");
                if *previous == Some(span_index) {
                    // Degree alone accepts two traversals of the same cycle.
                    contacts
                        .get_mut(index)
                        .expect("ring probe exists")
                        .get_or_insert(TraceContact::Span(span.id));
                    continue;
                }
                *previous = Some(span_index);
                endpoints.extend(span.nodes.map(|node| (ring, node)));
            }
        }
        endpoints.sort_unstable();
        for group in endpoints.chunk_by(|left, right| left == right) {
            if group.len() != 2 {
                let (ring, node) = group.first().expect("endpoint groups are nonempty");
                contacts
                    .get_mut(ring.0 as usize)
                    .expect("ring probe exists")
                    .get_or_insert(TraceContact::Node(*node));
            }
        }
        for (index, domain) in domains.iter_mut().enumerate() {
            if *domain == RingSourceDomain::Planar {
                continue;
            }
            if last_span.get(index).is_some_and(Option::is_none) {
                *domain = RingSourceDomain::Collapsed;
            } else {
                *domain = contacts
                    .get(index)
                    .copied()
                    .flatten()
                    .map_or(RingSourceDomain::PhysicalJordan, RingSourceDomain::Invalid);
            }
        }
    }

    // Physical rings need no coordinate-area background. Only unsuccessful
    // physical traces acquire the separate closed-lift certificate.
    let mut simple_lifts = sources
        .rings
        .iter()
        .zip(&domains)
        .map(|(ring, domain)| {
            matches!(domain, RingSourceDomain::Invalid(_)) && ring.summary.chart_turn == 0
        })
        .collect::<Vec<_>>();
    if !simple_lifts.iter().any(|&candidate| candidate) {
        return Ok(domains);
    }
    let period = ExactRational::from_f64(sources.frame.longitude().period());
    {
        let mut endpoints = Vec::new();
        let mut occurrences = Vec::new();
        for (span_index, span) in spans.iter().enumerate() {
            for owner in &span.owners {
                let edge = sources
                    .edges
                    .get(owner.source_edge.0 as usize)
                    .expect("span owners belong to the source inventory");
                let SourceEdgeKind::Ring { ring, .. } = edge.kind else {
                    continue;
                };
                if simple_lifts.get(ring.0 as usize) != Some(&true) {
                    continue;
                }
                occurrences.push((ring, span_index, owner.lift));
                let shift = period.try_product(&ExactRational::from_dyadic(
                    ExactDyadic::from_i64(owner.lift),
                ))?;
                for port in span.ports {
                    let point = &ports
                        .get(port.0 as usize)
                        .expect("span ports belong to the quotient")
                        .point;
                    endpoints.push(LiftedEndpoint {
                        ring,
                        point: ExactChartPoint::from_rationals(
                            point.x.try_add(&shift)?,
                            point.y.clone(),
                        ),
                    });
                }
            }
        }
        occurrences.sort_unstable();
        for group in occurrences.chunk_by(|left, right| left == right) {
            if group.len() != 1 {
                let (ring, ..) = group.first().expect("occurrence groups are nonempty");
                *simple_lifts
                    .get_mut(ring.0 as usize)
                    .expect("ring probe exists") = false;
            }
        }
        try_sort_by(&mut endpoints, |left, right| {
            let ring_order = left.ring.cmp(&right.ring);
            if !ring_order.is_eq() {
                return Ok(ring_order);
            }
            let longitude_order = left.point.x.try_cmp(&right.point.x)?;
            if longitude_order.is_eq() {
                left.point.y.try_cmp(&right.point.y)
            } else {
                Ok(longitude_order)
            }
        })?;
        for ring_endpoints in endpoints.chunk_by(|left, right| left.ring == right.ring) {
            if lifted_points_are_collinear(ring_endpoints)? {
                let first = ring_endpoints
                    .first()
                    .expect("ring endpoint groups are nonempty");
                *domains
                    .get_mut(first.ring.0 as usize)
                    .expect("ring probe exists") = RingSourceDomain::Collapsed;
                *simple_lifts
                    .get_mut(first.ring.0 as usize)
                    .expect("ring probe exists") = false;
            }
        }
        for group in endpoints.chunk_by(|left, right| {
            left.ring == right.ring
                && left.point.x == right.point.x
                && left.point.y == right.point.y
        }) {
            if group.len() != 2 {
                let endpoint = group.first().expect("endpoint groups are nonempty");
                *simple_lifts
                    .get_mut(endpoint.ring.0 as usize)
                    .expect("ring probe exists") = false;
            }
        }
    }
    for (candidate, domain) in simple_lifts.into_iter().zip(&mut domains) {
        if candidate {
            // The closed affine trace is simple and noncollinear. Its bounded
            // planar domain is nondegenerate without a separate area reduction.
            let RingSourceDomain::Invalid(contact) = *domain else {
                unreachable!("only a failed physical trace acquires a lifted certificate");
            };
            *domain = RingSourceDomain::ClosedLift(contact);
        }
    }
    Ok(domains)
}

/// Calibrate directed regions over every open global face.
///
/// Construction failures remain errors; each original ring independently keeps
/// its rule or genuine rejection contact. A reversible walk retains one winding
/// and extrema per ring, updating only rings that cross a span. No ring-by-face
/// table or sample-point coverage decision is needed.
pub(super) fn ring_face_rules(
    sources: &ExactGeographicChartInventory,
    domains: &[RingSourceDomain],
    seed_winding: &[i64],
    spans: &[ChartSpan],
    walk: Option<GlobalFaceWalk<'_, super::GlobalFaceId>>,
) -> Result<Vec<std::result::Result<RingFaceRule, SourceRegionIssue>>> {
    let mut winding = seed_winding.to_vec();
    let mut ranges = seed_winding
        .iter()
        .map(|&value| [value, value])
        .collect::<Vec<_>>();
    if let Some(mut walk) = walk {
        for step in walk.by_ref() {
            let (span, multiplier, restore) = match step {
                FaceWalkStep::Cross { arc, enters_face } => {
                    (arc.span, if arc.forward { 1 } else { -1 }, !enters_face)
                },
                FaceWalkStep::Return { span, multiplier } => (span, multiplier, false),
            };
            let span = spans.get(span).expect("dual spans belong to the quotient");
            for_each_span_ring_transition(&span.owners, &mut |transition| {
                let index = transition.ring.0 as usize;
                let current = winding
                    .get_mut(index)
                    .expect("source rings cover transitions");
                let delta = transition
                    .delta
                    .checked_mul(multiplier)
                    .ok_or(ResourceError::SizeOverflow)?;
                *current = current
                    .checked_add(delta)
                    .ok_or(ResourceError::SizeOverflow)?;
                let range = ranges.get_mut(index).expect("every winding has a range");
                range[0] = range[0].min(*current);
                range[1] = range[1].max(*current);
                if restore {
                    *current = current
                        .checked_sub(delta)
                        .ok_or(ResourceError::SizeOverflow)?;
                }
                Ok(())
            })?;
        }
        if !walk.is_complete() {
            return Err(GeometryErrorKind::Invalid(
                "the global Q face dual is disconnected".into(),
            )
            .into());
        }
    }
    let orientation = sources.frame.orientation();
    let chart_left_is_physical_left = orientation.longitude_east() == orientation.latitude_north();
    let mut rules = Vec::with_capacity(sources.rings.len());
    for ((ring, domain), &[low, high]) in sources.rings.iter().zip(domains).zip(&ranges) {
        let value = match domain {
            RingSourceDomain::Planar => {
                rules.push(Ok(RingFaceRule::Planar));
                continue;
            },
            RingSourceDomain::Collapsed => {
                rules.push(Ok(RingFaceRule::Collapsed));
                continue;
            },
            RingSourceDomain::PhysicalJordan => {
                // Pole-only detours may change the additive winding gauge, but
                // one physical Jordan curve still separates two adjacent levels.
                if low.checked_add(1) != Some(high) {
                    return Err(GeometryErrorKind::Invalid(
                        "a physical Jordan ring has inconsistent face winding".into(),
                    )
                    .into());
                }
                if chart_left_is_physical_left {
                    high
                } else {
                    low
                }
            },
            RingSourceDomain::ClosedLift(contact) => {
                // Signed periodic coverage of a simple bounded lift has one
                // orientation. Unit coverage may be constant (a chart world).
                let positive = low >= 0 && high == 1;
                let negative = low == -1 && high <= 0;
                if !positive && !negative {
                    rules.push(Err(SourceRegionIssue {
                        ring: ring.id,
                        contact: *contact,
                        reason: RegionRejection::NonUnitCover,
                    }));
                    continue;
                }
                if positive {
                    i64::from(chart_left_is_physical_left)
                } else if chart_left_is_physical_left {
                    0
                } else {
                    -1
                }
            },
            RingSourceDomain::Invalid(contact) => {
                rules.push(Err(SourceRegionIssue {
                    ring: ring.id,
                    contact: *contact,
                    reason: RegionRejection::NonSimpleTrace,
                }));
                continue;
            },
        };
        let side = ring
            .interior
            .expect("directed source domains retain an interior side");
        rules.push(Ok(RingFaceRule::Level {
            value,
            invert: ring.hole ^ matches!(side, SurfaceSide::Right),
        }));
    }
    Ok(rules)
}

fn lifted_points_are_collinear(endpoints: &[LiftedEndpoint]) -> Result<bool> {
    let first = endpoints.first().expect("a nonempty ring endpoint group");
    let Some(second) = endpoints
        .iter()
        .find(|endpoint| endpoint.point.x != first.point.x || endpoint.point.y != first.point.y)
    else {
        return Ok(true);
    };
    let dx = second.point.x.try_subtract(&first.point.x)?;
    let dy = second.point.y.try_subtract(&first.point.y)?;
    for endpoint in endpoints {
        let x = endpoint.point.x.try_subtract(&first.point.x)?;
        let y = endpoint.point.y.try_subtract(&first.point.y)?;
        if x.try_product(&dy)? != y.try_product(&dx)? {
            return Ok(false);
        }
    }
    Ok(true)
}
