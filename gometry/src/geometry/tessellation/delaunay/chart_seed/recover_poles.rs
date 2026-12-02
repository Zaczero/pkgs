//! Recover physically collapsed pole cells in the local Chart seed.
//!
//! A bigon may merge only through a shared retained curve. When no ordinary
//! neighbor exists, a verified native interior site supplies one before sewing.

use super::super::exact_delaunay::FaceSide;
use super::{ChartCurveUse, ChartCurves, SeedFace, SeedFaces};
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::{self, ExactPoint};
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::{ExactDyadic, GeometryErrorKind, Point};

/// A side use in the original seed rows, kept stable until recovery ends.
#[derive(Clone, Copy, Eq, PartialEq)]
struct SeedUse {
    face: usize,
    side: FaceSide,
}

/// Tracks which seed faces use each retained curve while pole cells are absorbed.
struct CurveIncidence(Vec<[Option<SeedUse>; 2]>);

impl CurveIncidence {
    #[expect(
        clippy::indexing_slicing,
        reason = "incidence is sized from the issuing curve records before attachment"
    )]
    fn slots(&self, curve: ChartCurveUse) -> &[Option<SeedUse>; 2] {
        &self.0[curve.curve]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "incidence is sized from the issuing curve records before attachment"
    )]
    fn slots_mut(&mut self, curve: ChartCurveUse) -> &mut [Option<SeedUse>; 2] {
        &mut self.0[curve.curve]
    }

    /// A third use fails before any later sides attach.
    fn attach_face(&mut self, face: usize, sides: [Option<ChartCurveUse>; 3]) -> Result<()> {
        for (side, curve) in FaceSide::ALL.into_iter().zip(sides) {
            if let Some(curve) = curve {
                let Some(slot) = self.slots_mut(curve).iter_mut().find(|slot| slot.is_none())
                else {
                    return Err(GeometryErrorKind::triangulation(
                        "Chart recovery produced more than two uses of one retained curve",
                    ));
                };
                *slot = Some(SeedUse { face, side });
            }
        }
        Ok(())
    }
}

/// Absorb a pole cell through a genuine shared curve, carrying its other curve
/// into the ordinary neighbor. No endpoint-pair sewing or occupied-area drop.
pub(super) fn absorb(
    complex: &SelectedChartComplex,
    faces: &mut SeedFaces,
    vertices: &mut Vec<Point>,
    world_nodes: &mut Vec<Option<u32>>,
    curves: &mut ChartCurves,
) -> Result<()> {
    let mut uses = CurveIncidence(vec![[None; 2]; curves.records.len()]);
    for (face, record) in faces.0.iter().enumerate() {
        uses.attach_face(face, record.as_ref().expect("initial seed face").sides)?;
    }
    let mut pending = faces
        .0
        .iter()
        .enumerate()
        .filter_map(|(face, record)| {
            record
                .as_ref()
                .expect("initial face")
                .is_bigon()
                .then_some(face)
        })
        .collect::<Vec<_>>();
    while let Some(face) = pending.pop() {
        let Some(record) = faces.get(face) else {
            continue;
        };
        let mut actual = FaceSide::ALL
            .into_iter()
            .zip(record.sides)
            .filter_map(|(side, curve)| curve.map(|curve| (SeedUse { face, side }, curve)));
        let (Some(first), Some(second), None) = (actual.next(), actual.next(), actual.next())
        else {
            return Err(GeometryErrorKind::triangulation(
                "polar Chart cell does not have two retained curves",
            ));
        };
        let neighbor =
            [(first, second), (second, first)]
                .into_iter()
                .find_map(|(removed, carried)| {
                    let (_, curve) = removed;
                    uses.slots(curve)
                        .iter()
                        .flatten()
                        .copied()
                        .find(|use_| {
                            use_.face != face
                                && faces.get(use_.face).is_some_and(|face| !face.is_bigon())
                        })
                        .map(|neighbor| (curve, carried, neighbor))
                });
        if let Some((removed_curve, (from, carried), neighbor)) = neighbor {
            let record = faces
                .slot(neighbor.face)
                .as_mut()
                .expect("ordinary neighbor");
            let [neighbor_curve, _, _] = neighbor.side.cycle_from(record.sides.each_mut());
            debug_assert_eq!(*neighbor_curve, Some(removed_curve));
            *neighbor_curve = Some(carried);
            *uses.slots_mut(removed_curve) = [None; 2];
            let carried_use = uses
                .slots_mut(carried)
                .iter_mut()
                .find(|use_| **use_ == Some(from))
                .expect("polar side incidence");
            *carried_use = Some(neighbor);
            *faces.slot(face) = None;
            for adjacent in uses.slots(carried).iter().flatten() {
                if faces.get(adjacent.face).is_some_and(SeedFace::is_bigon) {
                    pending.push(adjacent.face);
                }
            }
            continue;
        }
        // A two-corner component has no ordinary recipient yet. Split one
        // native triangle at an admitted encoded interior point, then absorb
        // the residual pole child into its ordinary sibling.
        let original = faces.slot(face).take().expect("pending polar cell");
        let native = original
            .pole_triangle
            .expect("polar cell retains its native triangle");
        let (point, center) = complex.native_centroid(&native)?;
        let exact_corners = native.each_ref().map(|point| {
            ExactPoint::from_homogeneous_dyadics([
                point[0].clone(),
                point[1].clone(),
                ExactDyadic::one(),
            ])
        });
        let center_point = ExactPoint::from_homogeneous_dyadics([
            center[0].clone(),
            center[1].clone(),
            ExactDyadic::one(),
        ]);
        let orientation = if complex.native_left_is_physical_left() {
            ExactSign::Positive
        } else {
            ExactSign::Negative
        };
        let [a, b, c] = exact_corners.each_ref();
        for [start, end] in [[a, b], [b, c], [c, a]] {
            if exact::incidence::orient_points(start, end, &center_point)? != orientation {
                return Err(GeometryErrorKind::triangulation(
                    "polar Chart cell has no representable native interior site",
                ));
            }
        }
        let site = vertices.len();
        vertices.push(point);
        world_nodes.push(None);
        let [a, b, c] = original.sites;
        let [first, second, third] = native.each_ref();
        for (([start, end], [start_native, end_native]), curve) in [
            ([a, b], [first, second]),
            ([b, c], [second, third]),
            ([c, a], [third, first]),
        ]
        .into_iter()
        .zip(original.sides)
        {
            if let Some(curve) = curve {
                for slot in uses.slots_mut(curve) {
                    if slot.is_some_and(|use_| use_.face == face) {
                        *slot = None;
                    }
                }
            }
            let sites = [start, end, site];
            let sides = [
                curve,
                Some(curves.intern([end, site], [end_native.clone(), center.clone()], None)?),
                Some(curves.intern([site, start], [center.clone(), start_native.clone()], None)?),
            ];
            uses.0.resize(curves.records.len(), [None; 2]);
            let child = faces.0.len();
            let mut record = SeedFace {
                sites,
                sides,
                pole_triangle: None,
            };
            if record.is_bigon() {
                record.pole_triangle = Some(Box::new([
                    start_native.clone(),
                    end_native.clone(),
                    center.clone(),
                ]));
                pending.push(child);
            }
            uses.attach_face(child, sides)?;
            faces.0.push(Some(record));
        }
    }
    Ok(())
}
