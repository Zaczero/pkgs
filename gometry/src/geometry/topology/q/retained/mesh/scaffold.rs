//! Computational mesh guards added to the canonical Q construction inputs.
//!
//! Guard provenance identifies chart cuts after native routing. It does not
//! contribute original records or decide occupied support.

use std::collections::VecDeque;
use std::ops::Range;

use super::super::{ExactChartPoint, ExactGeographicTopology, ExactRational, RetainedQDrawing};
use crate::error::{ResourceError, Result};
use crate::geographic::{ChartPole, GeographicFrame};
use crate::geometry::graph::{CellTopology as _, FaceDual, try_forward_dart};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{ExactDyadic, GeometryErrorKind};
use crate::work::Work;

/// Native chart cuts; the meridian index increases from zero through one turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum MeshCut {
    Meridian(usize),
    Equator,
}

/// Explicit input identities of transparent computational guards.
#[derive(Default)]
pub(in crate::geometry::topology::q::retained) struct MeshScaffold {
    pub(super) native_seam_inputs: Range<usize>,
    pub(super) added_inputs: Vec<(Range<usize>, MeshCut)>,
}

impl MeshScaffold {
    /// Append guards before the sole canonical router, preserving source prefix.
    pub(in crate::geometry::topology::q::retained) fn append_inputs(
        &mut self,
        frame: GeographicFrame,
        cut: &ExactRational,
        seam_inputs: Range<usize>,
        points: &mut Vec<ExactChartPoint>,
        inputs: &mut Vec<[u32; 2]>,
        work: &mut impl Work,
    ) -> Result<()> {
        self.native_seam_inputs = seam_inputs;
        let period = ExactRational::from_f64(frame.longitude().period());
        let quarter = period.try_quotient_with_work(&ExactRational::from_f64(4.0), work)?;
        let south = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::South));
        let north = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::North));
        points.reserve(16);
        inputs.reserve(8);
        self.added_inputs.reserve(8);
        // The provider's seam_inputs guard is the fixed native half-period
        // encoding seam, not the dynamically chosen Q cut. Keep it transparent
        // and register all four computational meridians by their actual inputs.
        for (index, factor) in [0.0, 1.0, 2.0, 3.0].into_iter().enumerate() {
            let longitude = cut.try_add_with_work(
                &quarter.try_product_with_work(&ExactRational::from_f64(factor), work)?,
                work,
            )?;
            self.add(
                points,
                inputs,
                [
                    ExactChartPoint::from_rationals(
                        longitude.try_clone_with_work(work)?,
                        south.try_clone_with_work(work)?,
                    ),
                    ExactChartPoint::from_rationals(longitude, north.try_clone_with_work(work)?),
                ],
                MeshCut::Meridian(index),
            )?;
        }
        for index in 0..4 {
            let start = cut.try_add_with_work(
                &quarter.try_product_with_work(&ExactRational::from_f64(f64::from(index)), work)?,
                work,
            )?;
            let end = start.try_add_with_work(&quarter, work)?;
            self.equator(points, inputs, start, end)?;
        }
        Ok(())
    }

    fn equator(
        &mut self,
        points: &mut Vec<ExactChartPoint>,
        inputs: &mut Vec<[u32; 2]>,
        start: ExactRational,
        end: ExactRational,
    ) -> Result<()> {
        self.add(
            points,
            inputs,
            [
                ExactChartPoint::from_rationals(start, ExactRational::zero()),
                ExactChartPoint::from_rationals(end, ExactRational::zero()),
            ],
            MeshCut::Equator,
        )
    }

    fn add(
        &mut self,
        points: &mut Vec<ExactChartPoint>,
        inputs: &mut Vec<[u32; 2]>,
        ends: [ExactChartPoint; 2],
        role: MeshCut,
    ) -> Result<()> {
        let first = u32::try_from(points.len()).map_err(|_| ResourceError::SizeOverflow)?;
        let second = first.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        points.extend(ends);
        self.added_inputs
            .push((inputs.len()..inputs.len().wrapping_add(1), role));
        inputs.push([first, second]);
        Ok(())
    }

    pub(super) fn role(&self, input: usize) -> Option<MeshCut> {
        self.added_inputs
            .iter()
            .find_map(|(range, role)| range.contains(&input).then_some(*role))
    }

    /// Assign computational patches from guard incidence, independently of rows.
    pub(super) fn labels(&self, drawing: &RetainedQDrawing) -> Result<Vec<usize>> {
        let mut roles = vec![None; drawing.span_count()];
        for (span, role) in roles.iter_mut().enumerate() {
            let chart_span = drawing.dart(try_forward_dart(span)?).span.0 as usize;
            for &(atom, _) in drawing.span_atoms(chart_span) {
                for contributor in drawing.graph.atom_uses(drawing.graph.atom(atom)) {
                    if let Some(found) = self.role(contributor.input) {
                        debug_assert!(role.is_none_or(|previous| previous == found));
                        *role = Some(found);
                    }
                }
            }
        }
        let mut labels = vec![None; drawing.face_count()];
        let mut queue = VecDeque::new();
        for (span, role) in roles.iter().copied().enumerate() {
            let Some(MeshCut::Meridian(index)) = role else {
                continue;
            };
            let directed = try_forward_dart(span)?;
            let dart = drawing.dart(directed);
            let a = &drawing.port(dart.from_port).point.y;
            let b = &drawing.port(dart.to_port).point.y;
            let sign = if a.is_zero() { b.sign() } else { a.sign() };
            let north = usize::from(sign == ExactSign::Positive).wrapping_mul(4);
            let west = north.wrapping_add(index.wrapping_add(3) % 4);
            let east = north.wrapping_add(index);
            let [left, right] = if a.try_cmp(b)?.is_lt() {
                [west, east]
            } else {
                [east, west]
            };
            for (face, patch) in [
                (drawing.left_face(directed) as usize, left),
                (drawing.left_face(directed ^ 1) as usize, right),
            ] {
                seed(&mut labels, &mut queue, face, patch)?;
            }
        }
        let arcs = FaceDual::from_topology(drawing);
        while let Some(face) = queue.pop_front() {
            #[expect(
                clippy::indexing_slicing,
                reason = "seed queues only labels assigned in this drawing's face column"
            )]
            let patch = labels[face].expect("queued patch label");
            for arc in arcs.arcs_from(face) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the dual and guard roles share the same native span census"
                )]
                let role = roles[arc.span];
                if role.is_none() {
                    seed(&mut labels, &mut queue, arc.to as usize, patch)?;
                }
            }
        }
        labels
            .into_iter()
            .map(|label| {
                label.ok_or_else(|| {
                    GeometryErrorKind::triangulation(
                        "canonical chart mesh guards do not reach every face",
                    )
                })
            })
            .collect()
    }

    /// Actual encoded meridian interval, never an unencoded ideal quarter.
    pub(super) fn window(
        &self,
        drawing: &RetainedQDrawing,
        topology: &ExactGeographicTopology,
        patch: usize,
    ) -> Result<[ExactDyadic; 2]> {
        let period = ExactDyadic::from_f64(topology.sources.frame.longitude().period());
        let mut positions = Vec::with_capacity(5);
        for meridian in 0..4 {
            let input = self
                .added_inputs
                .iter()
                .find_map(|(range, role)| {
                    (*role == MeshCut::Meridian(meridian)).then_some(range.start)
                })
                .expect("the scaffold owns every meridian");
            let port = drawing
                .graph
                .input_nodes(input)
                .next()
                .expect("guard start image");
            let mut longitude = ExactDyadic::from_f64(drawing.graph.site_xy(port).x);
            if positions
                .last()
                .is_some_and(|previous| longitude.cmp(previous).is_le())
            {
                longitude = longitude.try_add(period.clone())?;
            }
            positions.push(longitude);
        }
        let initial = positions
            .first()
            .expect("the scaffold records all four meridians");
        positions.push(initial.clone().try_add(period)?);
        let [first, last] = positions
            .array_windows::<2>()
            .nth(patch % 4)
            .expect("the four meridians and their wrap form four intervals");
        Ok([first.clone(), last.clone()])
    }
}

fn seed(
    labels: &mut [Option<usize>],
    queue: &mut VecDeque<usize>,
    face: usize,
    patch: usize,
) -> Result<()> {
    #[expect(
        clippy::indexing_slicing,
        reason = "paired guard faces and their dual issue IDs in the label column"
    )]
    let label = &mut labels[face];
    if let Some(previous) = *label {
        if previous != patch {
            return Err(GeometryErrorKind::triangulation(
                "canonical chart mesh guards have inconsistent face incidence",
            ));
        }
    } else {
        *label = Some(patch);
        queue.push_back(face);
    }
    Ok(())
}
