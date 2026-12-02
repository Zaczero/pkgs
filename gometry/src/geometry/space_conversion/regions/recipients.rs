//! Assign selected native layouts and field records to their original output rows.
//!
//! Points keep independent root order and their own surviving coordinate bank.
//! Line and region rows instead publish selected support and original fields.

use super::field_interest::{FieldDemand, PolygonFieldInterest};
use super::{RegionReference, RegionSource};
use crate::error::Result;
use crate::geometry::graph::{ArealLayout, SelectedLayout, selected_layout};
use crate::geometry::ordinates::RequestRowInput;
use crate::geometry::same_topological_coordinate;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};

/// Original primitive semantics, independent of occupied dimensional absorption.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RecipientKind {
    Points,
    Curve,
    Region,
}

impl RecipientKind {
    /// Curves serialize their independent ordered paths, not selected native lines.
    pub(super) const fn publishes_layout_lines(self) -> bool {
        matches!(self, Self::Points | Self::Region)
    }

    /// Point and curve roots serialize independently of selected native sites.
    pub(super) const fn publishes_layout_points(self) -> bool {
        matches!(self, Self::Region)
    }
}

/// Layout and serialization policy for a feature row in the original catalogue.
pub(super) struct RecipientLayout {
    pub(super) kind: RecipientKind,
    pub(super) layout: SelectedLayout,
}

/// Point rows stage their selected native sites before layout construction.
struct RowSeed {
    kind: RecipientKind,
    points: Vec<u32>,
}

impl RowSeed {
    #[expect(
        clippy::indexing_slicing,
        reason = "original polygon, path and point records name rows of this catalogue"
    )]
    const fn at_mut(rows: &mut [Self], row: usize) -> &mut Self {
        &mut rows[row]
    }
}

/// Row labels and explicit original point images in the shared native drawing.
pub(in crate::geometry::space_conversion) struct Recipients {
    pub(super) rows: Vec<RecipientLayout>,
    /// Original polygon layouts in catalog order, independent of feature rows.
    pub(super) polygons: Vec<SelectedLayout>,
    /// Actual original field linework, independent of selected filled support.
    pub(super) fields: PolygonFieldInterest,
    /// Original point-root suffix; absent entries were restricted out.
    pub(super) points: Vec<Option<u32>>,
}

impl Recipients {
    pub(super) fn build(
        complex: &impl RegionSource,
        nodes: &[u32],
        originals: &[RequestRowInput],
        reference: Option<&RegionReference>,
        sheet: crate::crs::SourceCoordinateSheet,
        field_demand: FieldDemand,
    ) -> Result<Self> {
        let catalog = complex.source_catalog();
        let mut seeds = std::iter::repeat_with(|| RowSeed {
            kind: RecipientKind::Points,
            points: Vec::new(),
        })
        .take(catalog.row_count)
        .collect::<Vec<_>>();
        for polygon in &catalog.polygons {
            RowSeed::at_mut(&mut seeds, polygon.row).kind = RecipientKind::Region;
        }
        for path in &catalog.paths {
            if let SourcePathKind::Line { row, .. } = path.kind {
                RowSeed::at_mut(&mut seeds, row).kind = RecipientKind::Curve;
            }
        }
        let mut points = vec![None; catalog.points.len()];
        for (&node, original) in nodes.iter().zip(originals) {
            for request in &original.requests {
                let Some(point) = request.root().index().checked_sub(catalog.edge_count()) else {
                    continue;
                };
                let record = catalog.admitted_point_record(point);
                if RowSeed::at_mut(&mut seeds, record.row).kind != RecipientKind::Points {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the point root is in the admitted suffix of this catalogue"
                )]
                let image = &mut points[point];
                if image.is_none() {
                    *image = Some(node);
                } else if *image != Some(node) {
                    // A prescribed cut can retain both banks of one point.
                    // Prefer its executor spelling when that bank survives.
                    let preferred = sheet.longitude(record.point.x)?;
                    if same_topological_coordinate(complex.source_site(node)?.x, preferred) {
                        *image = Some(node);
                    }
                }
            }
        }
        for (&point, record) in points.iter().zip(&catalog.points) {
            if let Some(node) = point {
                RowSeed::at_mut(&mut seeds, record.row).points.push(node);
            }
        }
        let mut rows = Vec::with_capacity(catalog.row_count);
        let mut native_rows = complex.recipient_layouts().map(Vec::into_iter);
        for (row, RowSeed { kind, mut points }) in seeds.into_iter().enumerate() {
            let native = native_rows.as_mut().map(|rows| {
                rows.next()
                    .expect("native layouts preserve the original row namespace")
            });
            let mut layout = if kind == RecipientKind::Points {
                points.sort_unstable();
                points.dedup();
                SelectedLayout {
                    areal: ArealLayout::Empty,
                    lines: Vec::new(),
                    points,
                }
            } else {
                match native {
                    Some(layout) => layout,
                    None => selected_layout(complex, &complex.row_selection(row)?),
                }
            };
            if matches!(layout.areal, ArealLayout::Boundaries(_)) {
                if let Some(reference) = reference
                    && let Some(exterior) = reference.exterior()
                {
                    RegionReference::open(complex, &layout, exterior, reference.reverse_native())?
                        .order_rings(complex, &mut layout)?;
                } else if let ArealLayout::Boundaries(walks) = &mut layout.areal {
                    walks.sort_unstable_by_key(|(region, _)| *region);
                }
            }
            rows.push(RecipientLayout { kind, layout });
        }
        let polygons = complex
            .polygon_layouts()
            .expect("original-source construction retains member support");
        let fields =
            PolygonFieldInterest::build(complex, &polygons, nodes, originals, field_demand)?;
        Ok(Self {
            rows,
            polygons,
            fields,
            points,
        })
    }

    /// Selected output row in the catalogue's unchanged feature order.
    #[expect(
        clippy::indexing_slicing,
        reason = "recipients publishes exactly one layout per original feature row"
    )]
    pub(super) fn row(&self, row: usize) -> &RecipientLayout {
        &self.rows[row]
    }

    /// Native site of an independently published original point, if retained.
    #[expect(
        clippy::indexing_slicing,
        reason = "the point column is aligned with the original catalogue suffix"
    )]
    pub(super) fn point_image(&self, point: usize) -> Option<u32> {
        self.points[point]
    }

    /// Original point roots in logical feature order, including roots that
    /// have no surviving image. Curves and regions publish their own layout.
    pub(super) fn point_roots_by_row(&self, catalog: &SourceCatalog) -> Vec<Vec<usize>> {
        let mut groups = vec![Vec::new(); self.rows.len()];
        for (point, record) in catalog.points.iter().enumerate() {
            if self.row(record.row).kind == RecipientKind::Points {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the row was enrolled in this same recipient roster"
                )]
                let roots = &mut groups[record.row];
                roots.push(point);
            }
        }
        groups
    }
}
