//! Native port serialization of selected quotient cells.
//!
//! Directed darts retain curve branches and pole approaches. Physical-node
//! attribute rows are resolved once; zero-extent port connectors carry those
//! same values without becoming source curves or new original records.

use super::{ExactGeographicTopology, QNodeId, QPortId, Result, RetainedQDrawing};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellWalk, SelectedLayout, selected_layout,
};
use crate::geometry::ordinates::{NodeOrdinates, SourceArcMetricAccess, resolve_request_rows};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, CoordSeq, CoordinateAxes, GeometryErrorKind, GeometryKind, LineSeq, MOrdinate,
    Point, Polygon, Ring, Shape, ZOrdinate, same_point,
};
use crate::work::Work;

/// Written ports and their physical attribute sites, including pole connectors.
pub(super) struct PortWalk {
    pub(super) ports: Vec<QPortId>,
}

/// One output's geometry and original-record eligibility in a shared drawing.
pub(in crate::geometry::topology) struct QRecipient {
    pub(in crate::geometry::topology) layout: SelectedLayout,
    pub(in crate::geometry::topology) axes: CoordinateAxes,
    pub(in crate::geometry::topology) strict: bool,
    /// `None` aggregates rows; otherwise the admitted original source row.
    pub(in crate::geometry::topology) source_row: Option<usize>,
}

/// Source field requirements attached to the selected quotient components.
pub(in crate::geometry::topology) struct QOverlayRequests {
    /// Indexed by selected-face root in this drawing.
    pub(super) polygons: Vec<CoordinateAxes>,
    /// Requirements in selected residual-walk order.
    pub(super) lines: Vec<CoordinateAxes>,
    /// Requirements in selected point order.
    pub(super) points: Vec<CoordinateAxes>,
}

/// Retention mask in the canonical drawing's own node order; no mask keeps all nodes.
#[expect(
    clippy::indexing_slicing,
    reason = "recipient layouts and written ports name nodes in this drawing's admitted retention mask"
)]
fn keeps_node(kept: Option<&[bool]>, node: u32) -> bool {
    kept.is_none_or(|kept| kept[node as usize])
}

impl RetainedQDrawing {
    /// Source-bearing native curves, without absorbing them into areal support.
    pub(in crate::geometry::topology) fn noded_layout(&self) -> SelectedLayout {
        use crate::geometry::graph::CellTopology as _;
        selected_layout(self, &CellSelection {
            faces: vec![false; self.face_count()],
            spans: self.source_spans(),
            nodes: vec![false; self.node_count()],
        })
    }

    /// Select physical boundary cells of one admitted source scope.
    pub(in crate::geometry::topology) fn boundary_layout(
        &self,
        topology: &ExactGeographicTopology,
        work: &mut impl Work,
    ) -> Result<SelectedLayout> {
        let support = self.row_support(topology, work)?;
        Ok(selected_layout(self, &CellSelection::boundary(&support, 0)))
    }

    /// Publish a selected native layout without another curve construction.
    pub(in crate::geometry::topology) fn emit_layout<M: ChartMetric>(
        &self,
        topology: &ExactGeographicTopology,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        strict: bool,
        scope: Option<usize>,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut impl Work,
    ) -> Result<Shape> {
        let mut shapes = self.emit_recipients(
            topology,
            vec![QRecipient {
                layout,
                axes,
                strict,
                source_row: scope,
            }],
            metric,
            work,
        )?;
        Ok(shapes.pop().expect("one native Q recipient"))
    }

    /// Resolve all recipients from one original-contributor incidence pass.
    ///
    /// Shared sites evaluate once per source scope and declared axes, including
    /// high-valence diagnostic networks. XY-only recipients require no requests.
    pub(in crate::geometry::topology) fn emit_recipients<M: ChartMetric>(
        &self,
        topology: &ExactGeographicTopology,
        recipients: Vec<QRecipient>,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        work: &mut impl Work,
    ) -> Result<Vec<Shape>> {
        self.emit_recipients_inner(topology, recipients, metric, None, work)
    }

    /// Reconnect admitted retained sites in original recipient walks.
    ///
    /// The caller has admitted every shortcut on this same native drawing.
    /// Filtering precedes field requests and axes reduction; no output curve is
    /// noded or promoted into another original source catalog.
    pub(in crate::geometry::topology) fn emit_recipients_kept<M: ChartMetric>(
        &self,
        topology: &ExactGeographicTopology,
        recipients: Vec<QRecipient>,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        kept: &[bool],
        work: &mut impl Work,
    ) -> Result<Vec<Shape>> {
        debug_assert_eq!(kept.len(), self.cells.nodes.len());
        self.emit_recipients_inner(topology, recipients, metric, Some(kept), work)
    }

    fn emit_recipients_inner<M: ChartMetric>(
        &self,
        topology: &ExactGeographicTopology,
        recipients: Vec<QRecipient>,
        metric: Option<&SourceArcMetricAccess<'_, '_, M>>,
        kept: Option<&[bool]>,
        work: &mut impl Work,
    ) -> Result<Vec<Shape>> {
        let key = |&(node, axes, scope): &(u32, CoordinateAxes, Option<usize>)| {
            (scope, node, axes.has_z(), axes.has_m())
        };
        let mut sites = Vec::new();
        for recipient in &recipients {
            if recipient.axes.has_z() || recipient.axes.has_m() {
                sites.extend(
                    layout_nodes(self, &recipient.layout)
                        .filter(|&node| keeps_node(kept, node))
                        .map(|node| (node, recipient.axes, recipient.source_row)),
                );
            }
        }
        sites.sort_unstable_by_key(key);
        sites.dedup_by_key(|site| key(site));
        let ordinates = if sites.is_empty() {
            Vec::new()
        } else {
            let requests = self.source_requests(topology, &sites, work)?;
            resolve_request_rows(&requests, topology, metric, work)?
        };
        if ordinates.len() != sites.len() {
            return Err(GeometryErrorKind::message(
                "native Q attribute rows lost their physical-site alignment",
            ));
        }
        // Q walks keep selected support on native chart-left. SurfaceRing sides
        // are physical, so a reversed angular-axis basis flips the stored side.
        let orientation = topology.sources.frame.orientation();
        let interior = if orientation.longitude_east() == orientation.latitude_north() {
            SurfaceSide::Left
        } else {
            SurfaceSide::Right
        };
        recipients
            .into_iter()
            .map(|recipient| {
                #[expect(clippy::indexing_slicing, reason = "resolved ordinates were checked to align with the queried scoped sites")]
                let ordinate = |node| {
                    if !recipient.axes.has_z() && !recipient.axes.has_m() {
                        NodeOrdinates::default()
                    } else {
                        let query = key(&(node, recipient.axes, recipient.source_row));
                        let index = sites.binary_search_by_key(&query, key).expect("live scoped Q site");
                        ordinates[index]
                    }
                };
                let axes = if kept.is_some() {
                    let axes = layout_nodes(self, &recipient.layout)
                        .filter(|&node| keeps_node(kept, node))
                        .fold(recipient.axes, |axes, node| {
                            let values = ordinate(node);
                            axes.with_axes(
                                axes.has_z() && values.z.value().is_some(),
                                axes.has_m() && values.m.value().is_some(),
                            )
                        });
                    if recipient.strict && axes != recipient.axes {
                        return Err(GeometryErrorKind::ordinate_dropped(
                            "geographic publication",
                        ));
                    }
                    axes
                } else {
                    recipient.axes
                };
                self.write_layout(
                    recipient.layout,
                    axes,
                    recipient.strict,
                    interior,
                    ordinate,
                    kept,
                    None,
                )
            })
            .collect()
    }

    pub(super) fn write_layout(
        &self,
        layout: SelectedLayout,
        axes: CoordinateAxes,
        strict: bool,
        interior: SurfaceSide,
        ordinate: impl Fn(u32) -> NodeOrdinates,
        kept: Option<&[bool]>,
        requests: Option<&QOverlayRequests>,
    ) -> Result<Shape> {
        let SelectedLayout {
            areal,
            lines,
            points,
        } = layout;
        let common_axes =
            |walks: &[PortWalk], required: CoordinateAxes| -> Result<CoordinateAxes> {
                let mut has_z = axes.has_z();
                let mut has_m = axes.has_m();
                for &port in walks.iter().flat_map(|walk| &walk.ports) {
                    let node = self.cells.port(port).node.0;
                    let values = ordinate(node);
                    has_z &= values.z.value().is_some();
                    has_m &= values.m.value().is_some();
                }
                let retained =
                    CoordinateAxes::new(crate::geometry::HasZ(has_z), crate::geometry::HasM(has_m));
                if strict && retained.intersection(required) != required {
                    return Err(GeometryErrorKind::ordinate_dropped(
                        "geographic publication",
                    ));
                }
                Ok(retained)
            };
        let point_at = |port: QPortId, axes: CoordinateAxes| {
            let native = self.encoded_site(port);
            let values = ordinate(self.cells.port(port).node.0);
            Point::new_raw_axes(
                native.x,
                native.y,
                ZOrdinate(
                    axes.has_z()
                        .then(|| values.z.value().expect("admitted Q Z axis")),
                ),
                MOrdinate(
                    axes.has_m()
                        .then(|| values.m.value().expect("admitted Q M axis")),
                ),
            )
        };
        let sequence = |walk: &PortWalk, axes| {
            CoordSeq::try_from_points(
                &walk
                    .ports
                    .iter()
                    .map(|&port| point_at(port, axes))
                    .collect::<Vec<_>>(),
            )
        };
        let mut parts = Vec::new();
        match areal {
            ArealLayout::Full => parts.push(Shape::Polygon(Polygon::full())),
            ArealLayout::Empty => {},
            ArealLayout::Boundaries(walks) => {
                let mut walks = walks
                    .into_iter()
                    .enumerate()
                    .map(|(order, (component, walk))| (component, order, walk))
                    .collect::<Vec<_>>();
                walks.sort_unstable_by_key(|(component, order, _)| (*component, *order));
                for group in walks.chunk_by(|a, b| a.0 == b.0) {
                    let written = group
                        .iter()
                        .map(|(_, _, walk)| self.kept_port_walk(walk, kept))
                        .collect::<Result<Vec<_>>>()?;
                    let (component, ..) =
                        group.first().expect("runs of selected faces are nonempty");
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "polygon requirements use the same component roots as the selected face walks"
                    )]
                    let component_axes = |requests: &QOverlayRequests| {
                        requests.polygons[*component].intersection(axes)
                    };
                    let required = requests.map_or(axes, component_axes);
                    let axes = common_axes(&written, required)?;
                    let mut rings = written
                        .iter()
                        .map(|walk| {
                            Ok(SurfaceRing::new(
                                Ring::try_from_closed(sequence(walk, axes)?)?,
                                interior,
                            ))
                        })
                        .collect::<Result<Vec<_>>>()?
                        .into_iter();
                    let shell = rings.next().expect("selected Q region has a boundary");
                    parts.push(Shape::Polygon(Polygon::surface(shell, rings.collect())));
                }
            },
        }
        let written = lines
            .iter()
            .map(|walk| self.kept_port_walk(walk, kept))
            .collect::<Result<Vec<_>>>()?;
        if let Some(requests) = requests {
            debug_assert_eq!(written.len(), requests.lines.len());
            for (walk, &required) in written.iter().zip(&requests.lines) {
                let component_axes = common_axes(std::slice::from_ref(walk), required)?;
                parts.push(Shape::LineString(LineSeq::try_new(sequence(
                    walk,
                    component_axes,
                )?)?));
            }
        } else if !written.is_empty() {
            let common = common_axes(&written, axes)?;
            for walk in &written {
                parts.push(Shape::LineString(LineSeq::try_new(sequence(
                    walk, common,
                )?)?));
            }
        }
        for (index, node) in points.into_iter().enumerate() {
            if !keeps_node(kept, node) {
                continue;
            }
            let port = self.cells.first_node_port(QNodeId(node));
            let walk = PortWalk { ports: vec![port] };
            #[expect(
                clippy::indexing_slicing,
                reason = "point requirements follow the same admitted selected-point order before retention"
            )]
            let point_axes = |requests: &QOverlayRequests| requests.points[index];
            let required = requests.map_or(axes, point_axes);
            let component_axes = common_axes(std::slice::from_ref(&walk), required)?;
            parts.push(Shape::Point(point_at(port, component_axes)));
        }
        assemble(parts, axes)
    }

    fn kept_port_walk(&self, walk: &CellWalk, kept: Option<&[bool]>) -> Result<PortWalk> {
        let mut written = self.port_walk(walk)?;
        let Some(kept) = kept else {
            return Ok(written);
        };
        let closed =
            written
                .ports
                .first()
                .zip(written.ports.last())
                .is_some_and(|(&first, &last)| {
                    self.cells.port(first).node == self.cells.port(last).node
                });
        written
            .ports
            .retain(|&port| keeps_node(Some(kept), self.cells.port(port).node.0));
        if closed && let Some((&first, &last)) = written.ports.first().zip(written.ports.last()) {
            let a = self.encoded_site(first);
            let b = self.encoded_site(last);
            if !same_point(a, b) {
                written.ports.push(first);
            }
        }
        Ok(written)
    }

    /// Retain each departure's actual native port through physical aliases.
    pub(super) fn port_walk(&self, walk: &CellWalk) -> Result<PortWalk> {
        let ports = self.cells.walk_ports(
            walk,
            |a, b| {
                let a = self.encoded_site(a);
                let b = self.encoded_site(b);
                same_point(a, b)
            },
            &mut crate::work::Unmetered,
        )?;
        Ok(PortWalk { ports })
    }
}

fn layout_nodes<'a>(
    topology: &'a RetainedQDrawing,
    layout: &'a SelectedLayout,
) -> impl Iterator<Item = u32> + 'a {
    let walks = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    walks
        .iter()
        .flat_map(move |(_, walk)| walk.nodes(topology))
        .chain(
            layout
                .lines
                .iter()
                .flat_map(move |walk| walk.nodes(topology)),
        )
        .chain(layout.points.iter().copied())
}

/// Recover the atomic parts of an already selected, disjoint result for
/// the ordinary native assembler. No overlay or field resolution recurs.
pub(in crate::geometry::topology::q) fn append_selected_parts(
    shape: Shape,
    parts: &mut Vec<Shape>,
    work: &mut impl Work,
) -> Result<()> {
    work.charge_into_error(1)?;
    match shape {
        Shape::Empty(..) => {},
        Shape::MultiPoint(points) => {
            for point in points.points() {
                work.charge_into_error(1)?;
                parts.push(Shape::Point(point));
            }
        },
        Shape::MultiLineString(lines) => {
            for line in lines.iter() {
                work.charge_into_error(1)?;
                parts.push(Shape::LineString(line.clone()));
            }
        },
        Shape::MultiPolygon(polygons) => {
            for polygon in polygons.iter() {
                work.charge_into_error(1)?;
                parts.push(Shape::Polygon(polygon.clone()));
            }
        },
        Shape::GeometryCollection(collection) => {
            for part in &collection {
                append_selected_parts(part.clone(), parts, work)?;
            }
        },
        shape @ (Shape::Point(_) | Shape::LineString(_) | Shape::Polygon(_)) => parts.push(shape),
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    }
    Ok(())
}

/// Publish the chart selection, retaining the collection type for empty output.
pub(in crate::geometry::topology::q) fn assemble(
    parts: Vec<Shape>,
    axes: CoordinateAxes,
) -> Result<Shape> {
    Shape::assemble_atomic_parts(parts, GeometryKind::GeometryCollection, axes)
}
