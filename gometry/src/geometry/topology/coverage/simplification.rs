//! Borrowed simplification products of one admitted native Chart coverage.
//!
//! Interfaces, physical sites, original bindings and recipient walks share the
//! analysis owner's drawing and row support. Only labelled layouts are derived;
//! this view cannot construct or replace native incidence.

use super::{GeographicCoverageAnalysis, RowSupport};
use crate::error::{ErrorKind, Result};
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::graph::{CellTopology as _, SelectedLayout, forward_dart, partition_layouts};
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::topology::q::{ExactGeographicTopology, QRecipient, RetainedQDrawing};
use crate::geometry::{
    CoordinateAxes, ExactDyadic, ExactRational, GeometryErrorKind, NativeChartCurve, Point, Shape,
    SourceArcContext, XY, same_point,
};
use crate::work::Unmetered;

/// One canonical forward interface and its original left/right recipients.
#[derive(Clone, Copy)]
pub(crate) struct ChartCoverageInterface {
    /// Canonical forward curve with encoded sites and exact symbolic period turns.
    pub(crate) curve: NativeChartCurve,
    /// Endpoint IDs in this same drawing's physical quotient namespace.
    pub(crate) nodes: [u32; 2],
    /// Original source rows occupying native left and right; `None` is exterior.
    pub(crate) rows: [Option<usize>; 2],
}

/// Native simplification authority borrowed only from a valid coverage analysis.
pub(crate) struct ChartCoverageSimplification<'a> {
    topology: &'a ExactGeographicTopology,
    drawing: &'a RetainedQDrawing,
    support: &'a RowSupport,
    interfaces: Vec<ChartCoverageInterface>,
    layouts: Vec<SelectedLayout>,
}

impl GeographicCoverageAnalysis {
    /// Admit simplification and lend one original-row partition of this drawing.
    pub(crate) fn simplification(&self) -> Result<ChartCoverageSimplification<'_>> {
        if !self.is_valid() {
            return Err(GeometryErrorKind::InvalidCoverage {
                operation: "coverage_simplify",
            }
            .into());
        }
        let drawing = self.admitted_drawing()?;
        let support = self.admitted_support()?;
        let owners = support
            .faces
            .iter()
            .map(|&set| support.sets.first(set))
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "owner rows occupy the admitted drawing's exact face namespace"
        )]
        let owner = |dart| owners[drawing.left_face(dart) as usize];
        let mut interfaces = Vec::new();
        for span in 0..drawing.span_count() {
            let dart = forward_dart(span);
            let rows = [dart, dart ^ 1].map(owner);
            if rows[0] == rows[1] {
                continue;
            }
            interfaces.push(ChartCoverageInterface {
                curve: drawing.encoded_curve(dart, true),
                nodes: drawing.span_nodes(span),
                rows,
            });
        }
        let layouts = partition_layouts(drawing, &owners, self.topology.sources.row_count);
        Ok(ChartCoverageSimplification {
            topology: &self.topology,
            drawing,
            support,
            interfaces,
            layouts,
        })
    }
}

impl ChartCoverageSimplification<'_> {
    /// Borrow each differing-owner interface once, including dissolved union borders.
    pub(crate) fn interfaces(&self) -> &[ChartCoverageInterface] {
        &self.interfaces
    }
    /// Size of the physical node namespace used by interfaces and publication masks.
    pub(crate) fn node_count(&self) -> usize {
        self.drawing.node_count()
    }

    /// Actual encoded native coordinates, without restoring an original root XY.
    pub(crate) fn node(&self, node: u32) -> Point {
        self.drawing.node_point(node)
    }

    /// Native seam/pole ports retain their germ and serialization connectors.
    pub(crate) fn is_chart_cut(&self, node: u32) -> bool {
        self.drawing
            .node_is_chart_cut(node, self.topology.sources.frame)
    }

    /// Enclose every original contributor's allowed affine section endpoints.
    ///
    /// Conditioning ranges are retained conservatively in full; they never
    /// qualify a projected native endpoint as an original record. Native curve
    /// geometry is bounded separately by the consumer's original native window.
    pub(crate) fn original_endpoint_cover(&self, index: usize) -> Result<Option<Vec<XY>>> {
        let interface = self
            .interfaces
            .get(index)
            .expect("borrowed interface ordinal");
        let period = ExactRational::from_f64(self.topology.sources.frame.longitude().period());
        let mut output = Vec::new();
        for binding in self
            .drawing
            .span_bindings(self.topology, interface.curve.dart)
        {
            let root = RootId::from_index(binding.owner().source_edge.0);
            let Some(RootSourceData::ChartEdge {
                points,
                longitude: Some(longitude),
                ..
            }) = self.topology.source_root(root)
            else {
                return Ok(None);
            };
            let [first, last] = longitude.endpoints();
            let start = [
                ExactRational::from_f64(first.get()),
                ExactRational::from_f64(points[0].y),
            ];
            let end = [
                ExactRational::from_f64(last.get()).try_add(&period.try_product(
                    &ExactRational::from_dyadic(ExactDyadic::from_i64(longitude.periods())),
                )?)?,
                ExactRational::from_f64(points[1].y),
            ];
            let delta = [
                end[0].try_subtract(&start[0])?,
                end[1].try_subtract(&start[1])?,
            ];
            let interval = binding.source_interval(&mut Unmetered)?;
            let middle = interval
                .start
                .try_add(&interval.end)?
                .try_quotient(&ExactRational::from_f64(2.0))?;
            let source_middle = start[0].try_add(&delta[0].try_product(&middle)?)?;
            let native_middle = ExactRational::from_f64(interface.curve.points[0].x)
                .try_add(&ExactRational::from_f64(interface.curve.points[1].x))?
                .try_quotient(&ExactRational::from_f64(2.0))?;
            let difference = source_middle.try_subtract(&native_middle)?;
            let (_, lift) = split_rational_native_site_with_work(
                &difference,
                self.topology.sources.frame.longitude().period(),
                self.topology.sources.frame.longitude().half_period(),
                &mut Unmetered,
            )?;
            // Constant exact period translation preserves the original curve;
            // it does not assign parameters or original credit to native sites.
            let shift = period.try_product(&ExactRational::from_dyadic(lift))?;
            for parameter in [interval.start, interval.end] {
                let x = start[0]
                    .try_add(&delta[0].try_product(&parameter)?)?
                    .try_subtract(&shift)?;
                let y = start[1].try_add(&delta[1].try_product(&parameter)?)?;
                let Some([lo_x, hi_x]) = bracket(&x)? else {
                    return Ok(None);
                };
                let Some([lo_y, hi_y]) = bracket(&y)? else {
                    return Ok(None);
                };
                let corners = [
                    XY::new(lo_x, lo_y),
                    XY::new(lo_x, hi_y),
                    XY::new(hi_x, lo_y),
                    XY::new(hi_x, hi_y),
                ];
                for (index, point) in corners.into_iter().enumerate() {
                    if !corners
                        .split_at(index)
                        .0
                        .iter()
                        .any(|&prior| same_point(prior, point))
                    {
                        output.push(point);
                    }
                }
            }
        }
        Ok((!output.is_empty()).then_some(output))
    }

    /// Filter original row walks and resolve only retained recipient-owned sites.
    pub(crate) fn publish(
        self,
        kept: &[bool],
        axes: &[CoordinateAxes],
        context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
    ) -> Result<Vec<Shape>> {
        debug_assert_eq!(axes.len(), self.topology.sources.row_count);
        debug_assert_eq!(self.support.faces.len(), self.drawing.face_count());
        let recipients = self
            .layouts
            .into_iter()
            .zip(axes)
            .enumerate()
            .map(|(row, (layout, &axes))| QRecipient {
                layout,
                axes,
                strict: false,
                source_row: Some(row),
            })
            .collect();
        self.drawing.emit_recipients_kept(
            self.topology,
            recipients,
            context.metric_access(),
            kept,
            &mut Unmetered,
        )
    }
}

/// Adjacent binary64 bounds enclose a rational without inventing a source site.
fn bracket(value: &ExactRational) -> Result<Option<[f64; 2]>> {
    let rounded = match value.round() {
        Ok(value) => value,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::Geometry(GeometryErrorKind::ExactCoordinateOutOfRange)
            ) =>
        {
            return Ok(None);
        },
        Err(error) => return Err(error),
    };
    let order = value.try_cmp(&ExactRational::from_f64(rounded))?;
    let lo = if order.is_lt() {
        rounded.next_down()
    } else {
        rounded
    };
    let hi = if order.is_gt() {
        rounded.next_up()
    } else {
        rounded
    };
    Ok((lo.is_finite() && hi.is_finite()).then_some([lo, hi]))
}
