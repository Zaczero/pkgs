//! Roles of generated presentation edges at chart cuts and poles.

use crate::geographic::ChartPole;

/// A generated edge that restricts publication to a chart boundary.
///
/// These roles describe generated presentation geometry, not authentic source
/// intervals.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum ChartRestriction {
    CutChord,
    PolarCap { pole: ChartPole },
}
