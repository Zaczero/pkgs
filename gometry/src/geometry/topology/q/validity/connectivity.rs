//! Polygon-local connectivity retained from the canonical occupancy sweep.

use super::{
    Candidate, ExactGeographicTopology, IssueKind, RowIssues, offer, span_interior_witness,
};
use crate::error::Result;
use crate::geometry::topology::exact::SourcePolygonId;

pub(super) fn connectivity_issues(
    topology: &ExactGeographicTopology,
    best: &mut RowIssues,
) -> Result<()> {
    for (polygon, span) in topology
        .q
        .support
        .validity()
        .disconnected
        .iter()
        .enumerate()
    {
        let Some(span) = span else { continue };
        offer(
            best,
            Candidate {
                kind: IssueKind::InteriorDisconnected,
                polygon: SourcePolygonId(u32::try_from(polygon).expect("admitted polygon")),
                other_polygon: None,
                rings: None,
                witness: span_interior_witness(topology, topology.q.span_at(span.0 as usize))?,
            },
            &topology.sources,
        )?;
    }
    Ok(())
}
