//! Edge windows into one immutable source-trace row frame.
//!
//! Multi-recipient publication stores vertex requests once. Each trace owns
//! only its edge window and written-vertex references into those shared rows.

use std::ops::Range;
use std::sync::Arc;

use super::{ExactRational, GeometryErrorKind, Result, RootRange, RootRequest, TraceRows, Work};

pub(super) struct SourceTraceRows {
    frame: Arc<TraceRows>,
    edges: Range<usize>,
}

impl From<TraceRows> for SourceTraceRows {
    fn from(frame: TraceRows) -> Self {
        let edges = 0..frame.edge_count();
        Self {
            frame: Arc::new(frame),
            edges,
        }
    }
}

impl SourceTraceRows {
    pub(super) fn window(frame: Arc<TraceRows>, edges: Range<usize>) -> Result<Self> {
        if edges.start > edges.end || edges.end > frame.edge_count() {
            return Err(GeometryErrorKind::Invalid(
                "source trace edge window exceeds its shared row frame".into(),
            )
            .into());
        }
        Ok(Self { frame, edges })
    }

    pub(super) const fn edge_count(&self) -> usize {
        self.edges.end.wrapping_sub(self.edges.start)
    }

    fn global_edge(&self, edge: usize) -> Result<usize> {
        if edge >= self.edge_count() {
            return Err(GeometryErrorKind::Invalid(
                "source trace edge is outside its admitted window".into(),
            )
            .into());
        }
        Ok(self.edges.start.wrapping_add(edge))
    }

    pub(super) fn row(&self, edge: usize) -> Result<&[RootRange]> {
        self.frame.row(self.global_edge(edge)?)
    }

    /// Query edge support after translating the trace-local edge ordinal.
    #[cfg(test)]
    pub(super) fn request_support_at(
        &self,
        edge: usize,
        local: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(bool, bool)> {
        self.frame
            .request_support_at(self.global_edge(edge)?, local, work)
    }

    pub(super) fn append_requests_at(
        &self,
        edge: usize,
        local: &ExactRational,
        requests: &mut Vec<RootRequest>,
        work: &mut impl Work,
    ) -> Result<usize> {
        self.frame
            .append_requests_at(self.global_edge(edge)?, local, requests, work)
    }

    pub(super) fn sample_requests_at(
        &self,
        sample: usize,
        work: &mut impl Work,
    ) -> Result<Vec<RootRequest>> {
        self.frame.sample_requests_at(sample, work)
    }

    /// Process-local row identity while this shared frame remains borrowed.
    pub(super) fn sample_identity(&self, sample: usize) -> (usize, usize) {
        (Arc::as_ptr(&self.frame).addr(), sample)
    }
}
