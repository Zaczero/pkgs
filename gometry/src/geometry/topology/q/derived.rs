//! Source-bound derived relationships in an original chart's native quotient.
//!
//! Prescribed continuous proxies use the existing chart contact noder, cut
//! sewing, pole fans and global component hosts. Their ordinals resolve separate
//! original interval bindings. This is comparison topology, not a serialized
//! Shape or another original source inventory. The existing native encoder
//! contracts common sites and zero atoms before rebuilding fans and global faces;
//! exact input ports remain available separately from those represented cells.

use super::cut_chart::make_cut_chart_with_transitions;
use super::retained::RetainedQDrawing;
use super::{ExactChartPoint, QNodeId, QuotientFaces, SourceEdgeId, select_cut};
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::Point;
use crate::geometry::graph::CellTopology;
use crate::geometry::topology::exact::node_derived_pieces;
use crate::geometry::topology::q::QPortId;
use crate::work::Unmetered;

/// A proxy input's actual endpoint images in this physical node namespace.
pub(in crate::geometry) struct DerivedChartSiteUse {
    /// Ordinal in the separate original interval-binding column.
    pub(in crate::geometry) input: u32,
    /// Input-proxy endpoint identity, not original-record eligibility.
    pub(in crate::geometry) endpoints: [bool; 2],
}

/// Source-labelled native quotient topology with retained exact input geometry.
///
/// Native longitude encoding, exact period lifts and side-constrained routing
/// share the original publication owner. Contributor labels survive contracted
/// atoms; no generated original attribute parameter is claimed to be certified.
pub(in crate::geometry) struct DerivedChartTopology<B> {
    /// Exact geometric input, independent of its coalesced native representation.
    cells: QuotientFaces,
    encoded: RetainedQDrawing,
    bindings: Vec<B>,
    site_uses: CsrRows<DerivedChartSiteUse>,
}

impl<B> DerivedChartTopology<B> {
    /// Node already-prescribed continuous canonical-strip proxies together.
    ///
    /// The caller partitions actual map/domain cuts before this entry and
    /// retains original interval/branch meaning in `B`. Native seam aliases and
    /// pole ports are composed here without creating fake source rings.
    /// Native publication failures retain the invoking `operation`.
    pub(in crate::geometry) fn build(
        frame: GeographicFrame,
        inputs: Vec<([ExactChartPoint; 2], B)>,
        operation: &'static str,
    ) -> Result<Self> {
        let (chart, bindings) = node_derived_pieces(frame, inputs)?;
        let cut = select_cut(frame, &chart)?;
        let (cut_chart, _) = make_cut_chart_with_transitions(frame, &chart, &cut, |_, _| Ok(None))?;
        let cells = QuotientFaces::build(frame, cut_chart)?;
        let encoded = RetainedQDrawing::build_derived(frame, &cells, operation, &mut Unmetered)?;
        let mut inputs_at_site = vec![Vec::<u32>::new(); encoded.node_count()];
        // Include zero atoms: a contracted interval still owns original bindings
        // at its common site, even though it no longer separates open faces.
        for (atom, record) in encoded.graph.atoms.iter().enumerate() {
            for source in encoded.original_uses(atom) {
                let span = cells.span_at(encoded.original_span(source.input));
                for port in record.ends {
                    let node = encoded.port(QPortId(port)).node.0 as usize;
                    inputs_at_site
                        .get_mut(node)
                        .expect("encoded port belongs to this physical site census")
                        .extend(span.owners.iter().map(|owner| owner.source_edge.0));
                }
            }
        }
        for input in 0..bindings.len() {
            for node in encoded.source_edge_nodes(SourceEdgeId(input as u32)) {
                inputs_at_site
                    .get_mut(node.0 as usize)
                    .expect("encoded endpoint belongs to this physical site census")
                    .push(input as u32);
            }
        }
        let count = inputs_at_site.iter_mut().fold(0_usize, |count, inputs| {
            inputs.sort_unstable();
            inputs.dedup();
            count.wrapping_add(inputs.len())
        });
        let mut site_uses = CsrBuilder::<_, usize>::with_capacity(count, encoded.node_count());
        for (node, inputs) in inputs_at_site.into_iter().enumerate() {
            site_uses.push_row(inputs.into_iter().map(|input| {
                let endpoints = encoded
                    .source_edge_nodes(SourceEdgeId(input))
                    .map(|endpoint| endpoint.0 as usize == node);
                DerivedChartSiteUse { input, endpoints }
            }))?;
        }
        Ok(Self {
            cells,
            encoded,
            bindings,
            site_uses: site_uses.finish_rows()?,
        })
    }

    /// Caller-owned original interval binding for this native proxy ordinal.
    pub(in crate::geometry) fn binding(&self, input: u32) -> &B {
        self.bindings
            .get(input as usize)
            .expect("derived proxy ordinal belongs to the admitted inputs")
    }

    /// Actual encoded endpoints in directed traversal order.
    ///
    /// The dart's own ports retain its chart bank and pole gauge. These are
    /// represented coordinates after native routing, not rounded original ports
    /// or a physical node's arbitrary representative.
    /// Structural seam darts have endpoints too; `span_uses` distinguishes
    /// actual proxy contributors from those unlabelled constraints.
    pub(in crate::geometry) fn dart_points(&self, dart: u32) -> [Point; 2] {
        let dart = self.encoded.dart(dart);
        [dart.from_port, dart.to_port].map(|port| {
            let point = self.encoded.encoded_site(port);
            Point::new_raw_xy(point.x, point.y)
        })
    }

    /// Actual encoded representative of a node returned by `isolated_hosts`.
    ///
    /// An isolated physical site needs one coordinate spelling. Incident curves
    /// must instead use `dart_points` to retain their own banks and pole gauges.
    pub(in crate::geometry) fn isolated_point(&self, node: u32) -> Point {
        self.encoded.node_point(node)
    }

    /// Exact chart ports of one physical node, including distinct pole gauges.
    pub(in crate::geometry) fn ports(
        &self,
        node: u32,
    ) -> impl Iterator<Item = &ExactChartPoint> + '_ {
        self.encoded
            .cells
            .node_port_ids(QNodeId(node))
            .expect("admitted Q node membership")
            .iter()
            .flat_map(move |&port| {
                let originals = self.encoded.graph.original_nodes(port.0);
                let has_original = originals
                    .iter()
                    .any(|&original| (original as usize) < self.cells.ports.len());
                originals
                    .iter()
                    .filter_map(|&original| {
                        self.cells
                            .ports
                            .get(original as usize)
                            .map(|port| &port.point)
                    })
                    .chain((!has_original).then_some(&self.encoded.cells.port(port).point))
            })
    }

    /// Original interval uses and reversal in native forward span order.
    ///
    /// Encoded routing can insert or coalesce sites. Its traversal direction is
    /// composed with the exact producer's direction; no encoded chord fraction
    /// is promoted to an original source parameter.
    pub(in crate::geometry) fn span_uses(
        &self,
        span: usize,
    ) -> impl Iterator<Item = (u32, bool)> + '_ {
        self.encoded
            .directed_original_spans(span)
            .flat_map(|(native, reversed)| {
                self.cells
                    .span_at(native)
                    .owners
                    .iter()
                    .map(move |owner| (owner.source_edge.0, owner.reversed ^ reversed))
            })
    }

    /// Each contributing proxy once at a final physical contact.
    pub(in crate::geometry) fn site_uses(&self, node: u32) -> &[DerivedChartSiteUse] {
        self.site_uses.row(node as usize)
    }
}

impl<B> CellTopology for DerivedChartTopology<B> {
    fn node_count(&self) -> usize {
        self.encoded.node_count()
    }

    fn span_count(&self) -> usize {
        self.encoded.span_count()
    }

    fn face_count(&self) -> usize {
        self.encoded.face_count()
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.encoded.span_nodes(span)
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.encoded.left_face(dart)
    }

    fn successor(&self, dart: u32) -> u32 {
        self.encoded.successor(dart)
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.encoded.incident_darts(node)
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.encoded.isolated_hosts()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ExactRational;
    use crate::geometry::graph::support::{
        BoundarySeed, BoundarySupportAttempt, BoundaryTransition, RowSupport,
    };

    fn point([x, y]: [f64; 2]) -> ExactChartPoint {
        ExactChartPoint::from_rationals(ExactRational::from_f64(x), ExactRational::from_f64(y))
    }

    #[test]
    fn derived_chart_faces_compose_adjacent_rows_without_original_catalog_replay() {
        let rings = [
            [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]],
            [[1.0, 0.0], [2.0, 0.0], [2.0, 1.0], [1.0, 1.0], [1.0, 0.0]],
        ];
        let inputs = rings
            .iter()
            .enumerate()
            .flat_map(|(row, ring)| {
                ring.array_windows::<2>()
                    .map(move |&[a, b]| ([point(a), point(b)], row))
            })
            .collect();
        let drawing =
            DerivedChartTopology::build(GeographicFrame::crs84(), inputs, "coverage").unwrap();
        let shared = (0..drawing.span_count()).filter(|&span| drawing.span_uses(span).count() == 2);
        assert_eq!(shared.count(), 1);
        // Input zero is the first rectangle's east-going bottom edge. Its
        // source right side is outside both rectangles, regardless of native
        // face numbering or encoded span direction.
        let outside = (0..drawing.span_count())
            .find_map(|span| {
                drawing.span_uses(span).find_map(|(input, reversed)| {
                    (input == 0).then(|| {
                        drawing.left_face((span as u32).wrapping_mul(2) ^ u32::from(!reversed))
                    })
                })
            })
            .unwrap();
        let attempt = RowSupport::from_boundaries(
            &drawing,
            2,
            |span, scratch| {
                scratch.extend(drawing.span_uses(span).map(|(input, reversed)| {
                    BoundaryTransition {
                        row: *drawing.binding(input),
                        inside: if reversed {
                            [false, true]
                        } else {
                            [true, false]
                        },
                    }
                }));
            },
            &[BoundarySeed {
                face: outside,
                rows: Vec::new(),
            }],
        )
        .unwrap();
        let BoundarySupportAttempt::Admitted(support) = attempt else {
            panic!("ordinary adjacent chart rows must compose on one native quotient")
        };
        assert!(
            support
                .faces
                .iter()
                .all(|&face| support.sets.count(face) <= 1)
        );
        for row in 0..2 {
            assert!(
                support
                    .faces
                    .iter()
                    .any(|&face| support.sets.contains(face, row))
            );
        }
    }

    #[rstest::rstest]
    #[case::common_native_cell(2.0_f64.powi(-54), true)]
    #[case::distinct_native_cells(2.0_f64.powi(-52), false)]
    fn native_chart_construction_rebuilds_only_faces_lost_to_a_common_site(
        #[case] width: f64,
        #[case] collapsed: bool,
    ) {
        let frame = GeographicFrame::crs84();
        let one = ExactRational::one();
        let delta = ExactRational::from_f64(width);
        let next = one.try_add(&delta).unwrap();
        assert!(next.try_cmp(&one).unwrap().is_gt());
        assert_eq!(
            crate::geometry::same_topological_coordinate(
                one.round().unwrap(),
                next.round().unwrap()
            ),
            collapsed
        );
        let ports = [
            ExactChartPoint::from_rationals(one.clone(), ExactRational::zero()),
            ExactChartPoint::from_rationals(next.clone(), ExactRational::zero()),
            ExactChartPoint::from_rationals(next, ExactRational::one()),
            ExactChartPoint::from_rationals(one, ExactRational::one()),
        ];
        let inputs = ports
            .iter()
            .zip(ports.iter().cycle().skip(1))
            .enumerate()
            .map(|(edge, (a, b))| ([a.clone(), b.clone()], edge))
            .collect();
        let drawing = DerivedChartTopology::build(frame, inputs, "coverage").unwrap();
        let exact = super::super::global_face_structure(frame, &drawing.cells).unwrap();
        assert_eq!(exact.count > drawing.face_count(), collapsed);
        let vertical = (0..drawing.span_count())
            .find(|&span| drawing.span_uses(span).any(|(input, _)| input == 1))
            .unwrap();
        let uses = drawing.span_uses(vertical).collect::<Vec<_>>();
        if collapsed {
            assert_eq!(uses.len(), 2);
            assert!(uses.iter().any(|&(input, _)| input == 3));
            assert_ne!(uses[0].1, uses[1].1);
        } else {
            assert_eq!(uses.len(), 1);
        }
        let reversed = uses.iter().find(|&&(input, _)| input == 1).unwrap().1;
        let outside = drawing.left_face((vertical as u32).wrapping_mul(2) ^ u32::from(!reversed));
        let attempt = RowSupport::from_boundaries(
            &drawing,
            1,
            |span, out| {
                out.extend(
                    drawing
                        .span_uses(span)
                        .map(|(_, reversed)| BoundaryTransition {
                            row: 0,
                            inside: if reversed {
                                [false, true]
                            } else {
                                [true, false]
                            },
                        }),
                );
            },
            &[BoundarySeed {
                face: outside,
                rows: Vec::new(),
            }],
        )
        .unwrap();
        let BoundarySupportAttempt::Admitted(support) = attempt else {
            panic!("original side labels must compose on the reconstructed native faces");
        };
        let occupied = support
            .faces
            .iter()
            .any(|&face| support.sets.count(face) != 0);
        assert_eq!(occupied, !collapsed);
        for input in 0..4 {
            assert!((0..drawing.node_count()).any(|node| {
                drawing
                    .site_uses(node as u32)
                    .iter()
                    .any(|use_| use_.input == input && use_.endpoints.iter().any(|&end| end))
            }));
        }
    }

    #[test]
    fn derived_chart_pole_contact_keeps_input_endpoint_identity_per_gauge() {
        let drawing = DerivedChartTopology::build(
            GeographicFrame::crs84(),
            vec![
                ([point([0.0, 80.0]), point([0.0, 90.0])], "first"),
                ([point([30.0, 80.0]), point([30.0, 90.0])], "second"),
            ],
            "coverage",
        )
        .unwrap();
        let pole = (0..drawing.node_count())
            .find(|&node| {
                drawing.ports(node as u32).all(|port| {
                    port.y
                        .try_cmp(&ExactRational::from_f64(90.0))
                        .unwrap()
                        .is_eq()
                })
            })
            .unwrap() as u32;
        let uses = drawing.site_uses(pole);
        assert_eq!(uses.len(), 2);
        assert_eq!(uses[0].input, 0);
        assert_eq!(uses[1].input, 1);
        assert!(uses.iter().all(|use_| use_.endpoints == [false, true]));
        assert!(drawing.ports(pole).count() >= 2);
        let mut gauges = drawing
            .incident_darts(pole)
            .filter_map(|dart| {
                let uses = drawing.span_uses(dart as usize / 2).collect::<Vec<_>>();
                if uses.is_empty() {
                    return None;
                }
                assert_eq!(uses.len(), 1);
                let [a, b] = drawing.dart_points(dart);
                assert_eq!(a.y, 90.0);
                assert_eq!(b.y, 80.0);
                assert_eq!(a.x, b.x, "each meridian retains its own pole gauge");
                let encoded = drawing.encoded.dart(dart);
                assert_eq!(
                    drawing.encoded.graph.longitude_turn(encoded.from_port.0),
                    drawing.encoded.graph.longitude_turn(encoded.to_port.0),
                    "the original meridian does not acquire a longitude lap"
                );
                let reverse = drawing.dart_points(dart ^ 1);
                assert_eq!(reverse.map(|point| point.xy()), [b.xy(), a.xy()]);
                let (input, reversed) = uses[0];
                assert!(reversed ^ (dart & 1 != 0));
                assert_eq!(input, u32::from(a.x != 0.0));
                assert_eq!(
                    *drawing.binding(input),
                    if input == 0 { "first" } else { "second" }
                );
                Some(a.x)
            })
            .collect::<Vec<_>>();
        gauges.sort_unstable_by(f64::total_cmp);
        assert_eq!(gauges, [0.0, 30.0]);
    }
}
