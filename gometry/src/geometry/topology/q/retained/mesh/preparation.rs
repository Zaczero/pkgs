//! Proper source-and-guard input preparation before native Q encoding.
//!
//! Original inputs are already proper. Only newly introduced guards need
//! contact queries, delegated to the canonical exact contact owner. Both uses
//! share one interned contact node and retain their exact input parameters.

use super::super::{ExactChartPoint, ExactRational, SourceInput};
use super::scaffold::{MeshCut, MeshScaffold};
use crate::error::{ResourceError, Result};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::exact::{ContactPoint, FallibleAvl, exact_segment_contacts};
use crate::work::Work;

struct InputCut {
    input: usize,
    parameter: ExactRational,
    node: u32,
}

impl MeshScaffold {
    /// Make the source/guard inventory proper before its one native encoding.
    pub(in crate::geometry::topology::q::retained) fn prepare_contacts(
        &mut self,
        points: &mut Vec<ExactChartPoint>,
        inputs: &mut Vec<[u32; 2]>,
        sources: &mut Vec<SourceInput>,
        work: &mut impl Work,
    ) -> Result<()> {
        let mut point_index = FallibleAvl::with_capacity(points.len());
        let mut remap = Vec::with_capacity(points.len());
        for node in 0..points.len() {
            let node = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
            let mut compare = |&a: &u32, &b: &u32, work: &mut _| {
                compare_points(point_at(points, a), point_at(points, b), work)
            };
            let canonical = if point_index.insert_with_work(node, work, &mut compare)? {
                node
            } else {
                *point_index
                    .get_with_work(&node, work, &mut compare)?
                    .expect("an equivalent exact point remains indexed")
            };
            remap.push(canonical);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "every original input endpoint names a node in the just-settled site census"
        )]
        let mapped_node = |node: u32| remap[node as usize];
        for ends in inputs.iter_mut() {
            *ends = ends.map(mapped_node);
        }
        drop(remap);
        let mut cuts = Vec::with_capacity(inputs.len().saturating_mul(2));
        for (input, &[start, end]) in inputs.iter().enumerate() {
            cuts.push(InputCut {
                input,
                parameter: ExactRational::zero(),
                node: start,
            });
            cuts.push(InputCut {
                input,
                parameter: ExactRational::one(),
                node: end,
            });
        }
        // Each added guard has one input before preparation. Existing source
        // and seam inputs are already mutually proper and are never renoded.
        let mut contacts = Vec::new();
        for (guard, _) in &self.added_inputs {
            debug_assert_eq!(guard.len(), 1);
            let guard = guard.start;
            let (prior, guard_tail) = inputs.split_at(guard);
            let (&guard_ends, _) = guard_tail.split_first().expect("registered guard input");
            for (input, &ends) in prior.iter().enumerate() {
                exact_segment_contacts(
                    ends.map(|node| point_at(points, node)),
                    guard_ends.map(|node| point_at(points, node)),
                    work,
                    |point, left, right, _| {
                        let point = match point {
                            ContactPoint::Endpoint(point) => point.clone(),
                            ContactPoint::Constructed(point) => point,
                        };
                        contacts.push((point, left, right));
                        Ok(())
                    },
                )?;
                #[expect(
                    clippy::iter_with_drain,
                    reason = "move owned exact point and clock data into the cut inventory and keep the contact scratch for the next pair"
                )]
                for (point, left, right) in contacts.drain(..) {
                    let node = intern_point(point, points, &mut point_index, work)?;
                    cuts.push(InputCut {
                        input,
                        parameter: left,
                        node,
                    });
                    cuts.push(InputCut {
                        input: guard,
                        parameter: right,
                        node,
                    });
                }
            }
        }
        drop(point_index);
        try_sort_by_with_work(&mut cuts, work, |a, b, work| {
            let order = a.input.cmp(&b.input);
            if order.is_eq() {
                a.parameter.try_cmp_with_work(&b.parameter, work)
            } else {
                Ok(order)
            }
        })?;
        let old_sources = std::mem::take(sources);
        let old_seam = self.native_seam_inputs.clone();
        let mut split = Vec::with_capacity(cuts.len().saturating_sub(inputs.len()));
        let mut source_sections = Vec::with_capacity(old_sources.len());
        let mut guards = Vec::<(std::ops::Range<usize>, MeshCut)>::new();
        let mut seam = 0..0;
        for group in cuts.chunk_by(|a, b| a.input == b.input) {
            let [first, tail @ ..] = group else {
                continue;
            };
            let mut previous = first;
            let input = previous.input;
            let start = split.len();
            for next in tail {
                if previous
                    .parameter
                    .try_cmp_with_work(&next.parameter, work)?
                    .is_eq()
                {
                    debug_assert_eq!(previous.node, next.node);
                    continue;
                }
                split.push([previous.node, next.node]);
                if let Some(source) = old_sources.get(input) {
                    source_sections.push(SourceInput {
                        span: source.span,
                        interval: source.interval.compose_with_work(
                            &previous.parameter,
                            &next.parameter,
                            work,
                        )?,
                    });
                }
                previous = next;
            }
            if old_seam.contains(&input) {
                if seam.is_empty() {
                    seam.start = start;
                }
                seam.end = split.len();
            } else if input >= old_sources.len() {
                let role = self
                    .role(input)
                    .expect("non-source inputs have explicit guard roles");
                guards.push((start..split.len(), role));
            }
        }
        debug_assert_eq!(source_sections.len(), seam.start);
        *sources = source_sections;
        *inputs = split;
        self.native_seam_inputs = seam;
        self.added_inputs = guards;
        Ok(())
    }
}

/// Exact site issued by this contact pass's original input or point index.
#[expect(
    clippy::indexing_slicing,
    reason = "prepared input endpoints and index keys are issued against this point column"
)]
const fn point_at(points: &[ExactChartPoint], node: u32) -> &ExactChartPoint {
    &points[node as usize]
}

fn compare_points(
    a: &ExactChartPoint,
    b: &ExactChartPoint,
    work: &mut impl Work,
) -> Result<std::cmp::Ordering> {
    let order = a.x.try_cmp_with_work(&b.x, work)?;
    if order.is_eq() {
        a.y.try_cmp_with_work(&b.y, work)
    } else {
        Ok(order)
    }
}

fn intern_point(
    point: ExactChartPoint,
    points: &mut Vec<ExactChartPoint>,
    index: &mut FallibleAvl<u32>,
    work: &mut impl Work,
) -> Result<u32> {
    let candidate = u32::try_from(points.len()).map_err(|_| ResourceError::SizeOverflow)?;
    points.push(point);
    let mut compare = |&a: &u32, &b: &u32, work: &mut _| {
        compare_points(point_at(points, a), point_at(points, b), work)
    };
    if index.insert_with_work(candidate, work, &mut compare)? {
        Ok(candidate)
    } else {
        let existing = *index
            .get_with_work(&candidate, work, &mut compare)?
            .expect("an equivalent exact contact remains indexed");
        drop(points.pop());
        Ok(existing)
    }
}
