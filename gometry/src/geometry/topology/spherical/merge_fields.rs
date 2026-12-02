//! Original field donors for undirected spherical line assembly. Only retained
//! authored sites query original minor arcs. Crossings between their interiors
//! are neither merge nodes nor requests for a new field value.

use std::collections::hash_map::Entry;

use super::emission::projected_field_parameter;
use super::graph::original::visit_site_edges;
use super::graph::requires_source_conditioning;
use super::publication;
use crate::collections::try_hash_map;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
use crate::geometry::ordinates::{
    RequestRowInput, RootEvaluationContext, RootEvaluationStates, RootId, RootRequest,
    SourceParameterUncertainty,
};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::{
    ChartMetric, CoordSeq, CoordinateAxes, ExactRational, HasM, HasZ, LineSeq, MOrdinate, Point,
    Shape, SourceArcContext, ZOrdinate,
};
use crate::work::Unmetered;

/// Resolve original records at retained chain vertices, preserving the written
/// XY of each occurrence. Separately stored coincident vertices each donate;
/// subdivision or incidence on two neighboring edges does not add a record.
#[expect(
    clippy::indexing_slicing,
    reason = "site and edge IDs are issued by the two aligned rosters in this operation"
)]
pub(in crate::geometry) fn resolve_merge_fields<M: ChartMetric>(
    input: &Shape,
    chains: Vec<CoordSeq>,
    frame: GeographicFrame,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let axes = input.axes();
    let mut site_of = try_hash_map()?;
    let predicates = Predicates::new()?;
    let mut directions = Vec::new();
    for point in chains.iter().flat_map(CoordSeq::iter) {
        if let Entry::Vacant(slot) = site_of.entry(frame.original_spherical_site_key(point)) {
            slot.insert(directions.len());
            directions.push(predicates.original(frame, point)?);
        }
    }
    let sources = SourceCatalog::collect(context.domain(), std::iter::once(input), axes)?;
    let mut rows = directions
        .iter()
        .map(|_| RequestRowInput {
            axes,
            requests: Vec::new(),
        })
        .collect::<Vec<_>>();
    {
        let mut roots = Vec::with_capacity(sources.edge_count());
        let mut arcs = Vec::with_capacity(sources.edge_count());
        for (index, endpoints) in sources.edges().enumerate() {
            let root = RootId::try_from(index)?;
            let slots = endpoints.map(|point| {
                site_of
                    .get(&frame.original_spherical_site_key(point))
                    .copied()
            });
            for (slot, parameter) in slots
                .into_iter()
                .zip([ExactRational::zero(), ExactRational::one()])
            {
                if let Some(slot) = slot {
                    rows[slot].requests.push(RootRequest::new_with_work(
                        root,
                        parameter,
                        &mut Unmetered,
                    )?);
                }
            }
            // Every nonconstant part survives chain assembly, including its
            // intermediate vertices. Only an omitted constant path lacks slots.
            if let [Some(a), Some(b)] = slots
                && a != b
            {
                roots.push((root, [a, b], endpoints));
                arcs.push([&directions[a], &directions[b]]);
            }
        }
        visit_site_edges(&predicates, &arcs, &directions, |site, edge| {
            let (root, ends, records) = roots[edge];
            if ends.contains(&site) {
                return Ok(());
            }
            let [first, last] = arcs[edge].map(Direction::Original);
            let point = Direction::Original(&directions[site]);
            if !predicates.on_minor_arc(first, last, point)? {
                return Ok(());
            }
            // Match the source conditioner: only a retained half station is a
            // known field parameter. Merely landing near an endpoint/midpoint
            // does not certify agreement among independent M values.
            let rays = [
                publication::site(frame, records[0])?.ray,
                publication::site(frame, records[1])?.ray,
            ];
            let section = if requires_source_conditioning(frame, records, rays, || Ok(&predicates))?
            {
                let half = Direction::Half(arcs[edge]);
                if predicates.same_direction(half, point)? {
                    rows[site].requests.push(RootRequest::new_with_work(
                        root,
                        ExactRational::from_f64(0.5),
                        &mut Unmetered,
                    )?);
                    return Ok(());
                }
                if predicates.on_minor_arc(first, half, point)? {
                    [0.0, 0.5]
                } else {
                    [0.5, 1.0]
                }
            } else {
                [0.0, 1.0]
            };
            let ray = predicates.direction_nomination(point)?;
            let parameter = projected_field_parameter(frame, records, section, || Ok(&ray))?;
            let request = RootRequest::projected_with_work(
                root,
                parameter,
                SourceParameterUncertainty::Unqualified,
                &mut Unmetered,
            )?;
            rows[site].requests.push(request);
            Ok(())
        })?;
    }
    drop(directions);
    let fields = RootEvaluationContext::new(
        &sources,
        context.metric_access(),
        &mut RootEvaluationStates::default(),
    )
    .resolve_rows(&rows, &mut Unmetered)?;
    drop(rows);
    drop(sources);
    let axes = fields.iter().fold(axes, |axes, field| {
        CoordinateAxes::new(
            HasZ(axes.has_z() && field.z_value().is_some()),
            HasM(axes.has_m() && field.m_value().is_some()),
        )
    });
    let lines = chains
        .into_iter()
        .map(|chain| {
            chain
                .try_map_points(|point| {
                    let field = fields[site_of[&frame.original_spherical_site_key(point)]];
                    Ok::<_, crate::error::Error>(Point::new_raw_axes(
                        point.x,
                        point.y,
                        ZOrdinate(field.z_value().filter(|_| axes.has_z())),
                        MOrdinate(field.m_value().filter(|_| axes.has_m())),
                    ))
                })
                .map(LineSeq::from_proven)
        })
        .collect::<Result<_>>()?;
    Ok(Shape::narrow_lines(axes, lines))
}
