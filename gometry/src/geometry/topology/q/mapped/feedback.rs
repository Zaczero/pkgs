//! Geographic coordinate-port adapter for shared source-directed feedback.
//!
//! Q keeps exact lifted port coordinates. Normalization supplies bounded search
//! hints, while source cells retain face, host and directed-curve authority.

use super::super::{QDartId, QNodeId, QPortId};
use super::{
    GeographicFrame, MappedQCandidate, MappedSampleRequest, ProofSpan, Result, Work, rounded_point,
};
use crate::geometry::ExactRational;
use crate::geometry::embedding_completion::areal::CellArealSignature;
use crate::geometry::embedding_completion::mapped::feedback::{
    FeedbackView, HintPoint, source_feedback,
};
use crate::geometry::graph::forward_dart;

struct QFeedback<'a> {
    candidate: &'a MappedQCandidate,
    frame: GeographicFrame,
}

impl FeedbackView for QFeedback<'_> {
    type Cells = MappedQCandidate;

    fn cells(&self) -> &Self::Cells {
        self.candidate
    }

    fn role(&self, span: usize) -> ProofSpan {
        self.candidate.span_role(span)
    }

    fn source_faces(&self, span: usize) -> [u32; 2] {
        self.candidate.span_source_faces(span)
    }

    fn input(&self, span: usize) -> usize {
        self.candidate
            .cells
            .span_departure(QDartId(forward_dart(span)))
            .span
            .owners
            .first()
            .expect("the admitted curve carries its original input")
            .source_edge
            .0 as usize
    }

    fn span_ports(&self, span: usize) -> [u32; 2] {
        let dart = self.candidate.cells.dart(QDartId(forward_dart(span)));
        [dart.from_port.0, dart.to_port.0]
    }

    fn node_ports(&self, node: usize) -> impl Iterator<Item = u32> {
        self.candidate
            .cells
            .node_port_ids(QNodeId(node as u32))
            .expect("admitted Q node membership")
            .iter()
            .map(|port| port.0)
    }

    fn point<W: Work>(&self, port: u32, work: &mut W) -> Result<HintPoint> {
        let point = &self.candidate.cells.port(QPortId(port)).point;
        let x = point
            .x
            .try_subtract_with_work(&self.candidate.cells.cut, work)?
            .try_quotient_with_work(
                &ExactRational::from_f64(self.frame.longitude().period()),
                work,
            )?
            .round_with_work(work)?;
        let y = point
            .y
            .try_quotient_with_work(&ExactRational::from_f64(self.frame.pole()), work)?
            .round_with_work(work)?;
        Ok(HintPoint {
            point: rounded_point(point, work)?,
            normalized: [2.0 * x - 1.0, y],
        })
    }
}

impl MappedQCandidate {
    pub(super) fn embedding_feedback(
        &self,
        reference: &CellArealSignature,
        candidate: &CellArealSignature,
        frame: GeographicFrame,
        vertices: &[Option<u32>],
        work: &mut impl Work,
    ) -> Result<Vec<MappedSampleRequest>> {
        source_feedback(
            &QFeedback {
                candidate: self,
                frame,
            },
            reference,
            candidate,
            vertices,
            work,
        )
    }
}
