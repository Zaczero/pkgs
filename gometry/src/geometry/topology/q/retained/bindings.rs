//! Original source eligibility lent by the canonical encoded Q drawing.
//!
//! Geometry and traversal remain with the drawing. These bindings compose
//! original owner ranges with pre-encoding conditioning sections; they do not
//! assign source parameters to generated routed sites.

use super::{ExactRational, QPortId, Result, RetainedQDrawing};
use crate::geometry::topology::exact::ExactSourceRange;
use crate::geometry::topology::q::QSpanOwner;
use crate::work::Work;

/// Construction evidence at the actual image of an admitted input endpoint.
pub(super) enum InputParameter {
    /// This site is generated inside the routed input.
    Absent,
    /// One unambiguous exact input parameter has this native image.
    Retained(ExactRational),
    /// Distinct input parameters coalesced; sample this original edge once.
    Coalesced,
}

/// An original edge occurrence contributing to a directed encoded span.
///
/// Both source metadata and encoded endpoint images remain borrowed from their
/// owners. A conditioning endpoint is not an original coordinate record.
pub(in crate::geometry::topology) struct RetainedQSourceBinding<'a> {
    drawing: &'a RetainedQDrawing,
    owner: &'a QSpanOwner,
    input: usize,
    /// Actual routed contributor, before physical seam aliases coalesce.
    atom: usize,
    /// Requested traversal opposes the conditioned input's endpoint order.
    #[cfg(test)]
    reversed: bool,
}

impl<'a> RetainedQSourceBinding<'a> {
    pub(super) const fn new(
        drawing: &'a RetainedQDrawing,
        owner: &'a QSpanOwner,
        input: usize,
        atom: usize,
        reversed: bool,
    ) -> Self {
        #[cfg(not(test))]
        let _ = reversed;
        Self {
            drawing,
            owner,
            input,
            atom,
            #[cfg(test)]
            reversed,
        }
    }

    /// Original chart edge, source range and continuous source longitude lift.
    ///
    /// The owner range precedes conditioning. Use `source_interval` for this
    /// binding's allowed portion; neither range certifies a routed-site inverse.
    pub(in crate::geometry::topology) const fn owner(&self) -> &QSpanOwner {
        self.owner
    }

    /// Whether this directed span follows the original edge's traversal.
    #[cfg(test)]
    pub(in crate::geometry::topology) const fn forward(&self) -> bool {
        !(self.reversed ^ self.owner.reversed)
    }

    /// Native chart ports of this actual routed contributor.
    ///
    /// Physical seam aliases may use different exact period lifts. Source
    /// projection uses these ports in the contributor's chart bank, rather than
    /// borrowing another alias's longitude from the physical span.
    pub(in crate::geometry::topology) fn atom_ports(&self) -> [QPortId; 2] {
        self.drawing.graph.atom(self.atom).ends.map(QPortId)
    }

    /// An exact conditioned or guard-contact input point is not an original record.
    pub(super) fn conditioning_parameter(
        &self,
        node: super::QNodeId,
        work: &mut impl Work,
    ) -> Result<InputParameter> {
        let known = self
            .input_images()
            .map(|port| self.drawing.cells.port(port).node == node);
        if !known[0] && !known[1] {
            return Ok(InputParameter::Absent);
        }
        let interval = self.source_interval(work)?;
        if known[0]
            && known[1]
            && !interval
                .start
                .try_cmp_with_work(&interval.end, work)?
                .is_eq()
        {
            return Ok(InputParameter::Coalesced);
        }
        let high = known[0] == self.owner.reversed;
        Ok(InputParameter::Retained(if high {
            interval.end
        } else {
            interval.start
        }))
    }

    /// Actual encoded port images in the conditioned input's original order.
    ///
    /// This includes retained conditioning points. Literal precedence still
    /// requires an original endpoint record and its actual image.
    pub(in crate::geometry::topology) fn input_images(&self) -> [QPortId; 2] {
        let mut nodes = self.drawing.graph.input_nodes(self.input);
        [
            QPortId(nodes.next().expect("an admitted input has a start image")),
            QPortId(
                nodes
                    .next_back()
                    .expect("an admitted input has an end image"),
            ),
        ]
    }

    /// Exact allowed original-edge interval, in increasing parameter order.
    ///
    /// One source atom may have several routed contributors. Consumers sample
    /// an original edge once over their combined allowed intervals rather than
    /// treating each contribution as another original record or occurrence.
    pub(in crate::geometry::topology) fn source_interval(
        &self,
        work: &mut impl Work,
    ) -> Result<ExactSourceRange> {
        let input = &self.drawing.source_input(self.input).interval;
        let [start, end] = if self.owner.reversed {
            [
                ExactRational::one().try_subtract_with_work(&input.end, work)?,
                ExactRational::one().try_subtract_with_work(&input.start, work)?,
            ]
        } else {
            [
                input.start.try_clone_with_work(work)?,
                input.end.try_clone_with_work(work)?,
            ]
        };
        self.owner
            .source_range
            .compose_with_work(&start, &end, work)
    }
}
