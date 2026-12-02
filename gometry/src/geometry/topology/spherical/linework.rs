//! Noding and unoriented face assembly on canonical spherical incidence.
//!
//! Source-free chart cuts merge before polygonization. A geometric exterior is
//! chosen by physical area (or an explicit strictly off-line reference). Area
//! assembly alternates disconnected source components, rather than every edge:
//! a divider between adjacent cells does not become a hole.

use std::borrow::Borrow;
use std::collections::VecDeque;

use super::atoms::AtomGeometry;
use super::cells::{OriginalCells, SphericalCells};
use super::decomposition::original::{OriginalCell, SpanNominations};
use super::graph::SourceFragment;
use super::scores::RegionScores;
use super::support::{Occurrences, SupportCells};
use crate::collections::directed_components::DirectedComponents;
use crate::error::Result;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, LineworkPartition, SelectedLayout,
    linework_partition, selected_layout, selected_lines,
};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::{
    ChartMetric, CoordinateAxes, GeometryErrorKind, GeometryKind, Point, PolygonizeFull, Shape,
    SourceArcContext,
};

impl SphericalCells {
    /// Which world spans trace original curves, independent of areal fill.
    pub(super) fn source_spans(&self) -> Vec<bool> {
        source_spans(&self.support_cells())
    }
}

impl OriginalCells {
    fn diagnostic_rows<M: ChartMetric>(
        &self,
        spans: &[bool],
        axes: &[CoordinateAxes],
        context: &SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Vec<Shape>>> {
        let cells = self.support_cells();
        let mut selected = vec![Vec::new(); self.sources.row_count];
        for (span, &retained) in spans.iter().enumerate() {
            if !retained {
                continue;
            }
            let atom = cells.world.span_atom(cells.atoms, span);
            for fragment in cells.atom_fragments(atom) {
                if let SourceFragment::Edge { source, .. } = fragment {
                    let (_, path) = self
                        .sources
                        .original_edge_path(source)
                        .expect("original edge");
                    let row = match path.kind {
                        SourcePathKind::Line { row, .. } => row,
                        SourcePathKind::Ring { polygon, .. } => self.sources.polygon_row(polygon),
                    };
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the original path's row was issued by this selection's native recipient census"
                    )]
                    let spans = &mut selected[row];
                    spans.push(span);
                }
            }
        }
        debug_assert_eq!(selected.len(), axes.len());
        selected
            .into_iter()
            .zip(axes)
            .enumerate()
            .map(|(row, (mut spans, &axes))| {
                if spans.is_empty() {
                    return Ok(Vec::new());
                }
                spans.dedup();
                Ok(vec![self.emit_layout_filtered(
                    SelectedLayout {
                        areal: ArealLayout::Empty,
                        lines: selected_lines(&cells, &spans),
                        points: Vec::new(),
                    },
                    axes,
                    true,
                    |source| source == row,
                    context,
                )?])
            })
            .collect()
    }
}

/// Identify spans supplied by original curve occurrences in this topology.
fn source_spans(cells: &SupportCells<'_, impl Occurrences>) -> Vec<bool> {
    cells
        .world
        .span_atoms()
        .iter()
        .map(|&atom| {
            cells
                .atom_fragments(cells.atoms.atom(atom as usize))
                .next()
                .is_some()
        })
        .collect()
}

/// Noded source curves. Point-only and boundary-free input have no linework.
pub(crate) fn spherical_node<M: ChartMetric>(
    shape: &Shape,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let original = OriginalCells::build(SourceCatalog::collect(
        context.domain(),
        std::iter::once(shape),
        shape.axes(),
    )?)?;
    let cells = original.support_cells();
    let spans = source_spans(&cells);
    if !spans.iter().any(|&span| span) {
        return Ok(Shape::typed_empty(
            GeometryKind::MultiLineString,
            shape.axes(),
        ));
    }
    let selection = CellSelection {
        faces: vec![false; cells.face_count()],
        spans,
        nodes: vec![false; cells.node_count()],
    };
    let output = original.emit_layout(
        selected_layout(&cells, &selection),
        shape.axes(),
        true,
        context,
    )?;
    Ok(match output {
        Shape::LineString(line) => Shape::multi_line_string(line.axes(), vec![line]),
        other @ (Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)) => other,
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    })
}

/// Physical areal boundary, including odd vertices of collapsed ring support.
pub(crate) fn spherical_boundary<M: ChartMetric>(
    shape: &Shape,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let original = OriginalCells::build(SourceCatalog::collect(
        context.domain(),
        std::iter::once(shape),
        shape.axes(),
    )?)?;
    let cells = original.support_cells();
    let support = cells.original_composition(false)?;
    let selection = CellSelection::boundary(&support.rows, 0);
    if !selection.spans.iter().any(|&selected| selected)
        && !selection.nodes.iter().any(|&selected| selected)
    {
        return Ok(Shape::typed_empty(
            GeometryKind::MultiLineString,
            shape.axes(),
        ));
    }
    original.emit_layout(
        selected_layout(&cells, &selection),
        shape.axes(),
        false,
        context,
    )
}

/// Polygonize raw canonical linework, choosing one physical exterior.
///
/// `build_area` dissolves adjacent cells and alternates disconnected enclosing
/// components. `outside` selects its strictly containing face; absent references
/// use maximum physical area. `include_exterior` applies to polygonization only.
pub(crate) fn spherical_polygonize<S: Borrow<Shape>, M: ChartMetric>(
    inputs: &[S],
    build_area: bool,
    include_exterior: bool,
    outside: Option<Point>,
    context: &SourceArcContext<'_, '_, M>,
) -> Result<PolygonizeFull> {
    let axes = inputs.iter().fold(CoordinateAxes::XY, |axes, input| {
        axes.union(input.borrow().axes())
    });
    let row_axes = inputs
        .iter()
        .map(|input| input.borrow().axes())
        .collect::<Vec<_>>();
    let sources =
        SourceCatalog::collect(context.domain(), inputs.iter().map(Borrow::borrow), axes)?;
    let original = OriginalCells::build(sources)?;
    let cells = original.support_cells();
    let source = source_spans(&cells);
    let LineworkPartition {
        faces: groups,
        dangles,
        cuts,
    } = linework_partition(&cells, &source);
    let retained = source
        .iter()
        .zip(&dangles)
        .zip(&cuts)
        .map(|((&source, &dangle), &cut)| source && !dangle && !cut)
        .collect::<Vec<_>>();
    #[expect(
        clippy::indexing_slicing,
        reason = "world face IDs name their group in this same admitted partition"
    )]
    let group_of = |face: u32| groups[face as usize];
    let mut ids = groups.clone();
    ids.sort_unstable();
    ids.dedup();
    let mut output = PolygonizeFull {
        polygons: Vec::new(),
        cuts: original.diagnostic_rows(&cuts, &row_axes, context)?,
        dangles: original.diagnostic_rows(&dangles, &row_axes, context)?,
        invalid_rings: vec![Vec::new(); inputs.len()],
    };
    let explicit_exterior = if let Some(point) = outside.filter(|_| !inputs.is_empty()) {
        let off_line = || {
            GeometryErrorKind::message(
                "build_area outside reference must be strictly off the source linework",
            )
        };
        let face = match original.atlas.locate_point(
            original.sources.spherical_frame(),
            point,
            &mut SpanNominations::default(),
        )? {
            OriginalCell::Face(face) => face,
            OriginalCell::Span(_) => return Err(off_line()),
            OriginalCell::Node(node) => {
                let darts = cells.world.incident_darts(node);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "source-span membership is aligned with the admitted world dart census"
                )]
                let is_source = |dart: u32| source[(dart / 2) as usize];
                if darts.iter().copied().any(is_source) {
                    return Err(off_line());
                }
                darts
                    .first()
                    .map(|&dart| cells.world.dart_at(dart as usize).face)
                    .or_else(|| {
                        cells
                            .world
                            .point_hosts
                            .iter()
                            .find(|host| host.node == node)
                            .map(|host| host.face)
                    })
                    .expect("an original point has a containing semantic face")
            },
        };
        Some(group_of(face))
    } else {
        None
    };
    if ids.len() <= 1 {
        return Ok(output);
    }
    let exterior = if let Some(exterior) = explicit_exterior {
        exterior
    } else {
        let metric = context.metric_access().ok_or_else(|| {
            GeometryErrorKind::message(
                "geographic exterior selection requires the source CRS metric",
            )
        })?()?;
        let scores = RegionScores::original(&original)?;
        let mut boundaries = vec![Vec::new(); groups.len()];
        for (span, darts) in cells.world.span_darts().iter().enumerate() {
            let [left, right] = darts.each_ref().map(|dart| group_of(dart.face));
            if left != right {
                for group in [left, right] {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "both sides supply an admitted face-group ordinal"
                    )]
                    let boundary = &mut boundaries[group];
                    boundary.push(span);
                }
            }
        }
        let mut best: Option<(usize, f64, _)> = None;
        for &id in &ids {
            let selected = |face: u32| group_of(face) == id;
            #[expect(
                clippy::indexing_slicing,
                reason = "unique group IDs were enumerated from the admitted face partition"
            )]
            let boundary = &boundaries[id];
            let area = scores.area(boundary, selected, metric)?;
            let key = scores.key(boundary, selected)?;
            let better = match &best {
                None => true,
                Some((_, score, tie)) => match area.partial_cmp(score) {
                    Some(std::cmp::Ordering::Greater) => true,
                    Some(std::cmp::Ordering::Equal) => scores.compare_keys(&key, tie)?.is_lt(),
                    Some(std::cmp::Ordering::Less) | None => false,
                },
            };
            if better {
                best = Some((id, area, key));
            }
        }
        best.expect("polygonizable faces").0
    };
    if build_area {
        let mut nodes = DirectedComponents::new(cells.world.node_count());
        for (span, &retained) in retained.iter().enumerate() {
            if !retained {
                continue;
            }
            let AtomGeometry::Span([a, b]) = cells.world.span_atom(cells.atoms, span).geometry
            else {
                unreachable!("world span")
            };
            nodes.join_into(a as usize, b as usize);
        }
        let mut component_groups = vec![Vec::new(); nodes.len()];
        let mut group_components = vec![Vec::new(); groups.len()];
        for (span, &retained) in retained.iter().enumerate() {
            if !retained {
                continue;
            }
            let AtomGeometry::Span([a, _]) = cells.world.span_atom(cells.atoms, span).geometry
            else {
                unreachable!("world span")
            };
            let component = nodes.representative(a as usize);
            let darts = cells.world.span_departures(span);
            for dart in darts {
                let group = group_of(dart.face);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "these incidences pair the admitted source component and face-group censuses"
                )]
                let (faces, components) = (
                    &mut component_groups[component],
                    &mut group_components[group],
                );
                faces.push(group);
                components.push(component);
            }
        }
        for values in component_groups.iter_mut().chain(&mut group_components) {
            values.sort_unstable();
            values.dedup();
        }
        // Disjoint connected source components meet through containing faces.
        // The first incident group reached from the reference is a component's
        // exterior; all its other incident groups are inside, including faces
        // separated by dividers belonging to that same source component.
        let mut group_selection = vec![None; groups.len()];
        let mut visited_components = vec![false; nodes.len()];
        let mut pending = VecDeque::from([exterior]);
        #[expect(
            clippy::indexing_slicing,
            reason = "the explicit or scored exterior is an admitted face group"
        )]
        let root = &mut group_selection[exterior];
        *root = Some(false);
        while let Some(group) = pending.pop_front() {
            #[expect(
                clippy::indexing_slicing,
                reason = "pending face groups are issued by the same component incidence"
            )]
            let (inside, components) = (group_selection[group], &group_components[group]);
            let inside = inside.expect("visited face group");
            for &component in components {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "component IDs come from this source component incidence roster"
                )]
                let (visited, groups) = (
                    &mut visited_components[component],
                    &component_groups[component],
                );
                if std::mem::replace(visited, true) {
                    continue;
                }
                for &other in groups {
                    if other == group {
                        continue;
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "other groups are admitted through the current source component"
                    )]
                    let selected = &mut group_selection[other];
                    if let Some(known) = *selected {
                        debug_assert_eq!(
                            known, !inside,
                            "component nesting has one containing group"
                        );
                    } else {
                        *selected = Some(!inside);
                        pending.push_back(other);
                    }
                }
            }
        }
        let mut selection = CellSelection {
            faces: vec![false; cells.face_count()],
            spans: vec![false; cells.span_count()],
            nodes: vec![false; cells.node_count()],
        };
        for (selected, &group) in selection.faces.iter_mut().zip(&groups) {
            #[expect(
                clippy::indexing_slicing,
                reason = "the selection is populated in the current admitted face-group domain"
            )]
            let inside = group_selection[group];
            *selected = inside.expect("the face-group incidence graph is connected");
        }
        let shape =
            original.emit_layout(selected_layout(&cells, &selection), axes, false, context)?;
        output.polygons = polygon_parts(shape)?;
    } else {
        let layout = selected_layout(&cells, &CellSelection {
            faces: groups
                .iter()
                .map(|&group| (include_exterior || group != exterior).then_some(group))
                .collect(),
            spans: vec![false; cells.world.span_atoms().len()],
            nodes: vec![false; cells.world.node_count()],
        });
        output.polygons = polygon_parts(original.emit_layout(layout, axes, false, context)?)?;
    }
    Ok(output)
}

fn polygon_parts(shape: Shape) -> Result<Vec<Shape>> {
    match shape {
        Shape::Polygon(_) => Ok(vec![shape]),
        Shape::MultiPolygon(polygons) => Ok(polygons.iter().cloned().map(Shape::Polygon).collect()),
        Shape::Empty(..) => Ok(Vec::new()),
        Shape::GeometryCollection(parts) => Ok(parts.iter().cloned().collect()),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_) => Err(GeometryErrorKind::message(
            "spherical polygonization emitted nonareal support",
        )),
        crate::geometry::Shape::Extended(extended) => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("this operation", extended.kind()),
        ),
    }
}
