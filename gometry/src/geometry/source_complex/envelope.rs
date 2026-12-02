//! Conservative whole-support enclosures of an existing original construction.
//!
//! The original model owns the coordinate sheet and selected area. These bounds
//! neither execute a coordinate operation nor establish membership or domain
//! admission; unavailable finite covers remain unbounded.

use std::sync::Arc;

use super::OriginalSource;
use crate::error::Result;
use crate::geometry::graph::{ArealLayout, CellTopology, SelectedLayout, selected_layout};
use crate::geometry::topology::SelectedChartCut;
use crate::geometry::{Bounds, Point};

/// Conservative original-support enclosure, never membership or image admission.
pub(crate) enum SourceEnvelope {
    /// Literal source coordinates, including an opened declared-frame chart.
    Coordinates(Bounds),
    /// Greenwich/north-positive native radians; west greater than east wraps.
    NormalSphere([f64; 4]),
    /// No finite coordinate enclosure is promised by this source view.
    Unbounded,
}

impl OriginalSource {
    /// Enclose this complete original group's selected support, including points.
    ///
    /// Coordinates belong to the declared variant's source frame. Chart covers
    /// use that frame's opened seam banks and poles. Full or unbounded coordinate
    /// views retain an unbounded enclosure.
    ///
    /// Bounds alone establish neither coordinate-operation domain nor image
    /// admission. A whole-operation image bound may consume a compatible cover
    /// without rebuilding this source or resolving its original fields.
    ///
    /// # Errors
    ///
    /// Returns errors from opening the original chart or querying native
    /// spherical support.
    pub(in crate::geometry) fn support_envelopes(&self) -> Result<Vec<SourceEnvelope>> {
        let mut output = Vec::new();
        match self {
            Self::Planar(source) => {
                if source.face_selected(0) {
                    output.push(SourceEnvelope::Unbounded);
                } else {
                    let layout = selected_layout(source.as_ref(), &source.conversion_selection());
                    append_layout_envelopes(
                        source.as_ref(),
                        &layout,
                        |node| source.node(node),
                        &mut output,
                    );
                }
            },
            Self::Chart(source) => {
                let cut = SelectedChartCut::open_complete_chart(Arc::clone(source))?;
                let layout = cut.selected_layout()?;
                output = cut.layout_envelopes(&layout);
            },
            Self::Spherical(source) => {
                if let Some(bounds) = source.selected_support_enclosure()? {
                    output.push(SourceEnvelope::NormalSphere(bounds));
                }
            },
        }
        Ok(output)
    }
}

impl SelectedChartCut {
    /// Enclose a native layout in this opened Chart's declared coordinate sheet.
    ///
    /// The caller owns selection completeness. This reuses the original
    /// enclosure owner without opening or constructing another source view.
    pub(in crate::geometry) fn layout_envelopes(
        &self,
        layout: &SelectedLayout,
    ) -> Vec<SourceEnvelope> {
        let mut output = Vec::new();
        append_layout_envelopes(self, layout, |node| self.node(node), &mut output);
        output
    }
}

/// Bound closed selected walks in an already opened literal coordinate sheet.
fn append_layout_envelopes(
    cells: &impl CellTopology,
    layout: &SelectedLayout,
    point: impl Fn(u32) -> Point,
    output: &mut Vec<SourceEnvelope>,
) {
    if matches!(layout.areal, ArealLayout::Full) {
        output.push(SourceEnvelope::Unbounded);
        return;
    }
    let boundaries = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    for walk in boundaries.iter().map(|(_, walk)| walk).chain(&layout.lines) {
        let mut bounds: Option<Bounds> = None;
        for node in walk.nodes(cells) {
            let point = point(node);
            bounds = Some(bounds.map_or_else(
                || Bounds::new_raw(point.x, point.y, point.x, point.y),
                |bounds| {
                    Bounds::new_raw(
                        bounds.minx().min(point.x),
                        bounds.miny().min(point.y),
                        bounds.maxx().max(point.x),
                        bounds.maxy().max(point.y),
                    )
                },
            ));
        }
        if let Some(bounds) = bounds {
            append_constructed_bounds(bounds, output);
        }
    }
    for &node in &layout.points {
        let point = point(node);
        append_constructed_bounds(Bounds::new_raw(point.x, point.y, point.x, point.y), output);
    }
}

/// Enclose the exact source sites behind the construction's emitted coordinates.
///
/// A live coordinate is nearest-rounded or one adjacent float. Two outward
/// steps include both that embedding displacement and its nearest-rounding
/// interval. Bounds are candidates, so an overflowing expansion is unbounded.
fn append_constructed_bounds(bounds: Bounds, output: &mut Vec<SourceEnvelope>) {
    let lower = |value: f64| value.next_down().next_down();
    let upper = |value: f64| value.next_up().next_up();
    let limits = [
        lower(bounds.minx()),
        lower(bounds.miny()),
        upper(bounds.maxx()),
        upper(bounds.maxy()),
    ];
    output.push(if limits.into_iter().all(f64::is_finite) {
        SourceEnvelope::Coordinates(Bounds::new_raw(limits[0], limits[1], limits[2], limits[3]))
    } else {
        SourceEnvelope::Unbounded
    });
}
