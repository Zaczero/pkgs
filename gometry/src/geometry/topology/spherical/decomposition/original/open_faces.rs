//! Certify an open face from interval-projected original cube sites. The nearest
//! strict left crossing supplies the existing chart face, not a second fill rule.
//! Vertex, edge, wall and uncertain ray hits stay with the original locator.

use rstar::primitives::GeomWithData;
use rstar::{AABB, RTreeObject as _};

use super::{OriginalAtlas, SpanNominations};
use crate::error::Result;
use crate::geographic::spherical_angles::predicates::crs84_open_face_enclosure;
use crate::geometry::interval::Interval;
use crate::geometry::{BulkRTree, Point};
use crate::work::Unmetered;

/// Enclosed projected sites and their original chart edge ordinals. Isolated
/// nodes are indexed too: even a geometrically open face can contain a point atom.
pub(super) struct OpenFaceIndex {
    nodes: Vec<[Interval; 2]>,
    entries: BulkRTree<GeomWithData<rstar::primitives::Rectangle<[f64; 2]>, Feature>>,
}

enum Feature {
    Node,
    Edge(usize),
}

impl OriginalAtlas {
    pub(super) fn open_face(
        &self,
        point: Point,
        scratch: &mut SpanNominations,
    ) -> Result<Option<u32>> {
        let ray = crs84_open_face_enclosure(point)?;
        for (id, ((chart, world_faces), cache)) in
            self.patches().zip(&mut scratch.open_faces).enumerate()
        {
            let axes = self.patch_axes(id);
            let [u, v, w] = axes.axes().map(|axis| {
                let value = *axis.select(&ray);
                if axis.is_negative() {
                    value.neg()
                } else {
                    value
                }
            });
            if w.lower() <= u.max_abs_upper().max(v.max_abs_upper()) {
                continue;
            }
            let [x, y] = [u.div(w), v.div(w)];
            let index = cache.get_or_insert_with(|| {
                let nodes: Vec<_> = chart
                    .world_nodes
                    .iter()
                    .map(|&node| {
                        let [lo, hi] = self.direction(node).cube_bounds(axes);
                        [
                            Interval::from_bounds(lo[0], hi[0]),
                            Interval::from_bounds(lo[1], hi[1]),
                        ]
                    })
                    .collect();
                let mut entries = Vec::with_capacity(nodes.len().saturating_add(chart.edges.len()));
                let mut add = |lower, upper, feature| {
                    entries.push(GeomWithData::new(
                        rstar::primitives::Rectangle::from_corners(lower, upper),
                        feature,
                    ));
                };
                for &[nx, ny] in &nodes {
                    add(
                        [nx.lower(), ny.lower()],
                        [nx.upper(), ny.upper()],
                        Feature::Node,
                    );
                }
                for (edge, &[a, b]) in chart.edges.iter().enumerate() {
                    let [ax, ay] = nodes.get(a as usize).expect("chart endpoint");
                    let [bx, by] = nodes.get(b as usize).expect("chart endpoint");
                    add(
                        [ax.lower().min(bx.lower()), ay.lower().min(by.lower())],
                        [ax.upper().max(bx.upper()), ay.upper().max(by.upper())],
                        Feature::Edge(edge),
                    );
                }
                Box::new(OpenFaceIndex {
                    nodes,
                    entries: BulkRTree::bulk_load_with_params(entries),
                })
            });
            let window = AABB::from_corners([-1.0, y.lower()], [x.upper(), y.upper()]);
            let mut best: Option<(Interval, usize, bool)> = None;
            for entry in index.entries.locate_in_envelope_intersecting(window) {
                let Feature::Edge(edge) = entry.data else {
                    if entry.envelope().upper()[0] >= x.lower() {
                        return Ok(None);
                    }
                    continue;
                };
                let [a, b] = chart.edge_ports(edge);
                let &[ax, ay] = index.nodes.get(a as usize).expect("chart endpoint");
                let &[bx, by] = index.nodes.get(b as usize).expect("chart endpoint");
                let upward = ay.upper() < y.lower() && y.upper() < by.lower();
                let downward = by.upper() < y.lower() && y.upper() < ay.lower();
                if !(upward || downward) {
                    return Ok(None);
                }
                let hit = ax.add(y.sub(ay).div(by.sub(ay)).mul(bx.sub(ax)));
                if hit.lower() > x.upper() {
                    continue;
                }
                if hit.upper() >= x.lower() {
                    return Ok(None);
                }
                if let Some((previous, ..)) = best {
                    if hit.upper() < previous.lower() {
                        continue;
                    }
                    if hit.lower() <= previous.upper() {
                        return Ok(None);
                    }
                }
                best = Some((hit, edge, upward));
            }
            let Some((_, edge, upward)) = best else {
                return Ok(None);
            };
            let face =
                chart.face_east_of_hit(chart.edge_ports(edge), edge, !upward, &mut Unmetered)?;
            return Ok(face.map(|f| self.semantic_face(f.in_world(world_faces))));
        }
        Ok(None)
    }
}
