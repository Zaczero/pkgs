//! Retire a rounded scaffold port by redirecting its sewn boundary fan.
//!
//! Only the two restrictions of a complete original span can replace the
//! boundary. Other curves retain their identity (including pole banks);
//! the collapsing face pairs just its two geometrically equal survivors.

use super::super::exact_delaunay::{FaceId, HalfedgeId, Mesh};
use super::{ChartCurve, ChartCurveGeometry, ChartCurveUse, ChartCurves, EMPTY, Rc};
use crate::error::Result;
use crate::geometry::tessellation::delaunay::chart_geometry::{NativeEdge, NativeFace};
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::{ExactDyadic, ExactRational};

/// Original sewn slots, valid until the final compaction. Face entries name
/// the first halfedge of each incident triangle.
struct Fan {
    incoming: HalfedgeId,
    outgoing: HalfedgeId,
    span: usize,
    faces: Vec<HalfedgeId>,
}

/// Original face slots stay stable until all scaffold port edits are admitted.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FaceEdit {
    Original,
    Redirected,
    Removed,
}

/// Redirection claims an entire face, including a neighbor that carries its bank.
struct FaceEdits(Vec<FaceEdit>);

impl FaceEdits {
    #[expect(
        clippy::indexing_slicing,
        reason = "fan faces and sewn neighbors are enrolled in the original complete triples"
    )]
    fn edited(&self, face: FaceId) -> bool {
        self.0[face.index()] != FaceEdit::Original
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "fan faces and sewn neighbors are enrolled in the original complete triples"
    )]
    fn mark(&mut self, face: FaceId, edit: FaceEdit) {
        self.0[face.index()] = edit;
    }
}

/// A directed use in the current seed columns, read before a fan is edited.
#[derive(Clone, Copy)]
struct SeedEdge {
    slot: HalfedgeId,
    sites: [usize; 2],
    side: ChartCurveUse,
}

impl SeedEdge {
    #[expect(
        clippy::indexing_slicing,
        reason = "the sewn halfedge and its successor index both complete seed columns"
    )]
    const fn read(edge: HalfedgeId, sites: &[usize], sides: &[ChartCurveUse]) -> Self {
        Self {
            slot: edge,
            sites: [sites[edge.index()], sites[edge.next().index()]],
            side: sides[edge.index()],
        }
    }

    fn directed_dart(self, curves: &ChartCurves) -> Option<u32> {
        let curve = curves.record(self.side);
        curve
            .source
            .map(|dart| dart ^ u32::from(curve.geometry.sites[0] != self.sites[0]))
    }

    fn ends(self, curves: &ChartCurves) -> NativeEdge {
        curves.ends(self.side, self.sites[0])
    }
}

/// Decode exterior before admitting a twin as a triangle slot.
#[expect(
    clippy::indexing_slicing,
    reason = "twins are aligned with the original halfedge column until compaction"
)]
fn twin_of(twins: &[usize], edge: HalfedgeId) -> Option<HalfedgeId> {
    let twin = twins[edge.index()];
    (twin != EMPTY).then(|| HalfedgeId::from_index(twin))
}

pub(super) fn retire(
    complex: &SelectedChartComplex,
    curves: &mut ChartCurves,
    sites: &mut Vec<usize>,
    sides: &mut Vec<ChartCurveUse>,
    twins: &[usize],
    world_nodes: &mut [Option<u32>],
) -> Result<bool> {
    // The caller appends whole triangles to both columns and sews by
    // enumerating the side slots. Every non-exterior twin is therefore a
    // slot in the same complete triple layout as the exact mesh. The columns
    // keep their original length and numbering until all fans are processed.
    // Their allocated lengths also bound the slot arithmetic well below EMPTY.
    let mut ports = crate::collections::try_hash_map()?;
    for (edge, &twin) in twins.iter().enumerate() {
        if twin != EMPTY {
            continue;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "twins and sites share the same complete triangle slots"
        )]
        let [target, start] = [
            sites[HalfedgeId::from_index(edge).next().index()],
            sites[edge],
        ];
        let note = |use_: &mut Option<usize>| {
            *use_ = Some(if use_.is_some() { EMPTY } else { edge });
        };
        let [incoming, _] = ports.entry(target).or_insert([None; 2]);
        note(incoming);
        let [_, outgoing] = ports.entry(start).or_insert([None; 2]);
        note(outgoing);
    }
    let mut fans = crate::collections::try_hash_map()?;
    #[expect(
        clippy::iter_over_hash_type,
        reason = "site admission is independent and successful candidates are sorted before edits"
    )]
    for (site, pair) in ports {
        let [Some(incoming), Some(outgoing)] = pair else {
            continue;
        };
        if incoming == EMPTY || outgoing == EMPTY {
            continue;
        }
        let incoming = HalfedgeId::from_index(incoming);
        let outgoing = HalfedgeId::from_index(outgoing);
        let before_edge = SeedEdge::read(incoming, sites, sides);
        let after_edge = SeedEdge::read(outgoing, sites, sides);
        if before_edge.sites[0] == after_edge.sites[1] {
            continue;
        }
        let Some(before) = before_edge.directed_dart(curves) else {
            continue;
        };
        let Some(after) = after_edge.directed_dart(curves) else {
            continue;
        };
        let Some(span) = complex.mesh_unsplit_span([before, after])? else {
            continue;
        };
        let [a, b] = before_edge.ends(curves);
        let [c, d] = after_edge.ends(curves);
        let dx = b[0].clone().try_subtract(c[0].clone())?;
        let [x, y] = d;
        let d = [x.try_add(dx)?, y];
        let offset = |p: &ExactDyadic, q: &ExactDyadic| p.clone().try_subtract(q.clone());
        if offset(&b[0], &a[0])?.try_product(&offset(&d[1], &a[1])?)?
            == offset(&b[1], &a[1])?.try_product(&offset(&d[0], &a[0])?)?
        {
            continue;
        }
        fans.insert(site, Fan {
            incoming,
            outgoing,
            span,
            faces: Vec::new(),
        });
    }
    if fans.is_empty() {
        return Ok(false);
    }
    for (first, corners) in (0..sites.len()).step_by(3).zip(sites.as_chunks::<3>().0) {
        for site in corners {
            if let Some(fan) = fans.get_mut(site) {
                fan.faces.push(HalfedgeId::from_index(first));
            }
        }
    }
    let mut candidates = fans.into_iter().collect::<Vec<_>>();
    candidates.sort_unstable_by_key(|&(site, _)| site);
    let mut edits = FaceEdits(vec![FaceEdit::Original; sites.len() / 3]);
    for (site, fan) in candidates {
        // A single open link must cover the entire star. Do not contract
        // across two occupied sectors that only touch at the same site.
        let mut edge = fan.incoming.next();
        let mut visited = 1_usize;
        while edge != fan.outgoing {
            let Some(twin) = twin_of(twins, edge) else {
                break;
            };
            if visited == fan.faces.len() {
                break;
            }
            edge = twin.next();
            // One advance consumes one entry of this nonempty incident fan.
            visited = visited.wrapping_add(1);
        }
        let carried_face = twin_of(twins, fan.incoming.prev()).map(HalfedgeId::face);
        if edge != fan.outgoing
            || visited != fan.faces.len()
            || fan.faces.iter().any(|&edge| edits.edited(edge.face()))
            || carried_face.is_some_and(|face| edits.edited(face))
        {
            continue;
        }
        if redirect(complex, curves, sites, sides, twins, site, &fan)? {
            #[expect(
                clippy::indexing_slicing,
                reason = "the site is enrolled in the global seed vertex and world-node columns"
            )]
            let world_node = &mut world_nodes[site];
            *world_node = None;
            if let Some(face) = carried_face {
                edits.mark(face, FaceEdit::Redirected);
            }
            for first in fan.faces {
                edits.mark(first.face(), FaceEdit::Redirected);
            }
            edits.mark(fan.incoming.face(), FaceEdit::Removed);
        }
    }
    let mut retained = 0_usize;
    let site_faces = sites.as_chunks_mut::<3>().0;
    let side_faces = sides.as_chunks_mut::<3>().0;
    for (face, edit) in edits.0.into_iter().enumerate() {
        if edit != FaceEdit::Removed {
            #[expect(
                clippy::indexing_slicing,
                reason = "both columns have one triple per enrolled face and retained never exceeds face"
            )]
            let (site_face, side_face) = (site_faces[face], side_faces[face]);
            #[expect(
                clippy::indexing_slicing,
                reason = "retained is the count of earlier surviving triples"
            )]
            let (sites, sides) = (&mut site_faces[retained], &mut side_faces[retained]);
            *sites = site_face;
            *sides = side_face;
            retained = retained.wrapping_add(1);
        }
    }
    // Compaction can only remove whole existing triples.
    let retained_slots = retained.wrapping_mul(3);
    let changed = retained_slots != sites.len();
    sites.truncate(retained_slots);
    sides.truncate(retained_slots);
    Ok(changed)
}

fn redirect(
    complex: &SelectedChartComplex,
    curves: &mut ChartCurves,
    sites: &mut [usize],
    sides: &mut [ChartCurveUse],
    twins: &[usize],
    site: usize,
    fan: &Fan,
) -> Result<bool> {
    let incoming = SeedEdge::read(fan.incoming, sites, sides);
    let target = incoming.sites[0];
    let [a, b] = incoming.ends(curves);
    let shift = a[0].clone().try_subtract(b[0].clone())?;
    let relocate = |edge: SeedEdge, ends: &mut NativeEdge| -> Result<()> {
        for (corner, end) in edge.sites.into_iter().zip(ends) {
            if corner == site {
                end[0] = end[0].clone().try_add(shift.clone())?;
                end[1] = a[1].clone();
            }
        }
        Ok(())
    };
    let geometry = |edge: SeedEdge, ends: NativeEdge| -> Result<ChartCurveGeometry> {
        let replacement = edge
            .sites
            .map(|corner| if corner == site { target } else { corner });
        curves.canonical_geometry(replacement, ends)
    };
    let disappearing = fan.incoming.next();
    let carried_curve = Mesh::side_value(sides, fan.incoming.prev());
    // The fixed side may itself be a source boundary. Move its use into
    // the surviving face; a reciprocal outside use is not required.
    let Some(disappearing_twin) = twin_of(twins, disappearing) else {
        return Ok(false);
    };
    let disappearing = SeedEdge::read(disappearing, sites, sides);
    let mut ends = disappearing.ends(curves);
    relocate(disappearing, &mut ends)?;
    if geometry(disappearing, ends)? != *curves.record(carried_curve).geometry {
        return Ok(false);
    }
    let mut updates = Vec::new();
    let mut new_curves = crate::collections::try_hash_map()?;
    let mut records = Vec::new();
    let collapsing = fan.incoming.face();
    for &first in &fan.faces {
        if first.face() == collapsing {
            continue;
        }
        let edges =
            [first, first.next(), first.prev()].map(|edge| SeedEdge::read(edge, sites, sides));
        let mut native = edges.map(|edge| edge.ends(curves));
        for (edge, ends) in edges.into_iter().zip(&mut native) {
            relocate(edge, ends)?;
        }
        // Admit the literal edges, including the directed half-turn choice
        // and each pole port, before changing any of the sewn columns.
        for edge in &native {
            let delta = edge[1][0].clone().try_subtract(edge[0][0].clone())?;
            if delta.abs().cmp(&curves.half).is_ge() {
                return Ok(false);
            }
            for point in edge {
                let written = complex.native_record(point)?;
                if !ExactRational::from_f64(written.y)
                    .try_cmp(&ExactRational::from_dyadic(point[1].clone()))?
                    .is_eq()
                {
                    return Ok(false);
                }
            }
        }
        // Intern the exact bank endpoints checked above, without relocating again.
        for (edge, ends) in edges.into_iter().zip(native) {
            let slot = edge.slot;
            let old = edge.side;
            if !edge.sites.contains(&site) {
                continue;
            }
            if slot == disappearing_twin {
                updates.push((slot, carried_curve));
                continue;
            }
            if let Some(&new) = new_curves.get(&old.curve) {
                updates.push((slot, new));
                continue;
            }
            let original_span = if slot == fan.outgoing {
                Some(fan.span)
            } else {
                if curves.is_constraint(old, complex) {
                    return Ok(false);
                }
                None
            };
            let new = ChartCurveUse {
                // Both allocated record columns are bounded by isize::MAX.
                curve: curves.records.len().wrapping_add(records.len()),
            };
            new_curves.insert(old.curve, new);
            updates.push((slot, new));
            records.push(ChartCurve {
                geometry: Rc::new(geometry(edge, ends)?),
                source: None,
                original_span,
            });
        }
    }
    for record in records {
        curves.publish(record);
    }
    for (edge, new) in updates {
        #[expect(
            clippy::indexing_slicing,
            reason = "updates originate in the unchanged sewn halfedge slots"
        )]
        let side = &mut sides[edge.index()];
        *side = new;
    }
    let site_faces = sites.as_chunks_mut::<3>().0;
    let side_faces = sides.as_chunks::<3>().0;
    for &first in &fan.faces {
        let face = first.face();
        #[expect(
            clippy::indexing_slicing,
            reason = "the enrolled incident face identifies both original seed triples"
        )]
        let (face_sites, face_sides) = (&mut site_faces[face.index()], side_faces[face.index()]);
        for corner in &mut *face_sites {
            if *corner == site {
                *corner = target;
            }
        }
        if face != collapsing
            && NativeFace::from_mesh(complex, curves, *face_sites, face_sides)?.is_none()
        {
            return Err(crate::geometry::GeometryErrorKind::triangulation(
                "retired Chart port leaves an invalid incident bank",
            ));
        }
    }
    Ok(true)
}
