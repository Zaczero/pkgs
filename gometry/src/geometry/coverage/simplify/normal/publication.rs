//! Retained native boundary nodes published in their original recipient scope.
//!
//! Component grouping comes from original row layouts. Shortcuts reconnect
//! retained coordinates directly; publication does not reuse old edge darts,
//! re-node output, or choose an input smaller-region convention.

use std::borrow::Borrow;

use super::Interface;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::graph::ArealLayout;
use crate::geometry::topology::SelectedSphericalSupport;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeqBuilder, CoordinateAxes, MOrdinate, MultiPolygon, Point, Polygon, Ring, Shape,
    SourceArcContext, ZOrdinate,
};

/// One unchanged component identity and its shortened closed native-node walk.
struct Boundary {
    component: usize,
    /// The owner places a component's shell before its holes.
    order: usize,
    nodes: Vec<u32>,
}

pub(super) fn publish<S: Borrow<Shape>>(
    rows: &[S],
    recipients: &[SelectedSphericalSupport<'_>],
    interfaces: &[Interface<'_>],
    keep: &[bool],
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
) -> Result<Vec<Shape>> {
    debug_assert_eq!(rows.len(), recipients.len());
    let mut edges = crate::collections::try_hash_map_with_capacity(interfaces.len())?;
    for interface in interfaces {
        edges.insert(interface.span.world_dart() / 2, interface.span.nodes());
    }
    rows.iter()
        .zip(recipients)
        .enumerate()
        .map(|(row, (input, recipient))| {
            let input = input.borrow();
            let ArealLayout::Boundaries(walks) = &recipient.layout().areal else {
                // Valid empty and coordinate-free Full recipients have no boundary
                // to edit; retain their kind, axes and stored member layout.
                return Ok(input.clone());
            };
            let mut boundaries = Vec::with_capacity(walks.len());
            for (order, (component, walk)) in walks.iter().enumerate() {
                let mut nodes = Vec::with_capacity(walk.darts().len().wrapping_add(1));
                for &dart in walk.darts() {
                    let &[a, b] = edges
                        .get(&(dart / 2))
                        .expect("a valid row boundary is a coverage interface");
                    let node = if dart & 1 == 0 { a } else { b };
                    if *keep
                        .get(node as usize)
                        .expect("canonical retained vertex mask")
                    {
                        nodes.push(node);
                    }
                }
                let first = *nodes
                    .first()
                    .expect("topology preservation keeps a boundary cycle");
                nodes.push(first);
                boundaries.push(Boundary {
                    component: *component,
                    order,
                    nodes,
                });
            }
            boundaries.sort_unstable_by_key(|boundary| (boundary.component, boundary.order));
            let mut live = boundaries
                .iter()
                .flat_map(|boundary| boundary.nodes.iter().copied())
                .collect::<Vec<_>>();
            live.sort_unstable();
            live.dedup();
            let coordinates = recipient.resolve_sites(&live, input.axes(), Some(row), context)?;
            let axes = coordinates.iter().fold(input.axes(), |axes, &point| {
                axes.intersection(CoordinateAxes::from_point(point))
            });
            let sequence = |nodes: &[u32]| {
                let mut coordinates_out = CoordSeqBuilder::with_capacity(axes, nodes.len());
                for node in nodes {
                    let point = *coordinates
                        .get(live.binary_search(node).expect("retained recipient site"))
                        .expect("resolved recipient site");
                    coordinates_out.push(Point::new_raw_axes(
                        point.x,
                        point.y,
                        ZOrdinate(
                            axes.has_z()
                                .then(|| point.z().expect("common recipient Z axis")),
                        ),
                        MOrdinate(
                            axes.has_m()
                                .then(|| point.m().expect("common recipient M axis")),
                        ),
                    ));
                }
                coordinates_out.finish()
            };
            let mut polygons = Vec::new();
            for component in boundaries.chunk_by(|left, right| left.component == right.component) {
                let mut rings = component
                    .iter()
                    .map(|boundary| {
                        Ok(SurfaceRing::new(
                            Ring::try_from_closed(sequence(&boundary.nodes)?)?,
                            SurfaceSide::Left,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let shell = rings.remove(0);
                polygons.push(Polygon::surface(shell, rings));
            }
            if polygons.len() == 1 && !matches!(input, Shape::MultiPolygon(_)) {
                Ok(Shape::Polygon(polygons.remove(0)))
            } else {
                Ok(MultiPolygon::from_dense(polygons).map_or_else(
                    || Shape::typed_empty(crate::geometry::GeometryKind::MultiPolygon, axes),
                    Shape::MultiPolygon,
                ))
            }
        })
        .collect()
}
