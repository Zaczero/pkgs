//! Fixed proper arrangements whose nearest images introduce new contacts.

use super::*;
use crate::geometry::ExactRational;
use crate::geometry::embedding_completion::points::ExactPoints;
use crate::geometry::graph::{ArealLayout, CellTopology as _};
use crate::geometry::topology::ExactChartPoint;
use crate::work::Unmetered;

fn integer(value: u128) -> ExactDyadic {
    ExactDyadic::try_from_u128(false, value, 0).unwrap()
}

fn point(x: u128, y: u128, denominator: u128) -> ExactChartPoint {
    ExactChartPoint::from_rationals(
        ExactRational::new(integer(x), integer(denominator)).unwrap(),
        ExactRational::new(integer(y), integer(denominator)).unwrap(),
    )
}

#[test]
fn chart_lifts_do_not_merge_distinct_encoded_native_longitudes() {
    let native = [XY::new(1.0, 0.0), XY::new(1.0_f64.next_up(), 0.0)];
    let period = ExactRational::from_f64(360.0);
    let exact = native.map(|point| {
        ExactChartPoint::from_rationals(
            ExactRational::from_f64(point.x).try_add(&period).unwrap(),
            ExactRational::zero(),
        )
    });
    let [a, b] = &exact;
    assert_eq!(
        a.x.round_with_work(&mut Unmetered).unwrap(),
        b.x.round_with_work(&mut Unmetered).unwrap(),
        "the chart sum alone loses the native separation"
    );
    let sites = LiftedChartSites::try_encode(Vec::from(exact), 360.0, |index, _| {
        Ok((native[index], LongitudeLift::East))
    })
    .unwrap();
    let graph = RoundedGraph::build_lifted(
        sites,
        [[0, 1]].into_iter(),
        "chart rounding",
        &mut Unmetered,
    )
    .unwrap();
    assert_ne!(graph.node_images[0], graph.node_images[1]);
    assert_eq!(graph.sites, native);
    assert_eq!(graph.atoms.len(), 1);
    assert_ne!(graph.atoms[0].ends[0], graph.atoms[0].ends[1]);
    assert!(graph.compare_axis(0, 1, RayAxis::X).unwrap().is_lt());
    let cells = RoundedCells::build(graph, &mut Unmetered).unwrap();
    assert_eq!(cells.span_count(), 1);
}

#[test]
fn sparse_chord_box_keeps_near_sites_and_dense_box_keeps_the_same_nominees() {
    const EXPECTED: [u32; 4] = [0, 1, 2, 4];
    let mut points = vec![
        [0.0, 0.0],
        [2.0, 2.0],
        [1.0, 1.0],
        [0.5, 1.0],
        [1.5, 1.5_f64.next_up()],
        [2.25, 2.25],
    ];
    for extra in [
        &[][..],
        &[[0.25, 0.75], [0.3, 1.0], [0.4, 1.5], [0.5, 2.0], [0.6, 1.0]][..],
    ] {
        points.extend_from_slice(extra);
        let index = BulkRTree::bulk_load_with_params(
            points
                .iter()
                .copied()
                .enumerate()
                .map(|(id, xy)| GeomWithData::new(xy, u32::try_from(id).unwrap()))
                .collect(),
        );
        for use_box in [false, true] {
            let mut selected = Vec::new();
            NearChord::new(XY::new(0.0, 0.0), XY::new(2.0, 2.0))
                .try_for_each_nomination(&index, use_box, |leaf| {
                    selected.push(leaf.data);
                    Ok(())
                })
                .unwrap();
            selected.sort_unstable();
            assert_eq!(selected, EXPECTED);
        }
    }
}

#[test]
fn rounded_crossing_routes_through_existing_sites_and_keeps_both_contributors() {
    let denominator = 1_000_000_u128 << 52;
    let base = denominator / 2 * 3;
    let points = ExactPoints::from_exact(
        vec![
            point(base + 490_000, base - 490_000, denominator),
            point(base + 510_000, base + 510_000, denominator),
            point(base + 490_001, base + 509_999, denominator),
            point(base + 500_010, base + 490_000, denominator),
        ],
        &mut Unmetered,
    )
    .unwrap();
    let output = RoundedGraph::build(
        &points,
        4,
        [[0, 1], [2, 3]].into_iter(),
        "rounding",
        &mut Unmetered,
    )
    .unwrap();
    let upper = 1.5_f64.next_up();
    assert_eq!(output.sites, [
        XY::new(1.5, 1.5),
        XY::new(1.5, upper),
        XY::new(upper, 1.5),
        XY::new(upper, upper),
    ]);
    let atoms = output
        .atoms
        .iter()
        .map(|atom| {
            (
                atom.ends,
                output
                    .atom_uses(atom)
                    .iter()
                    .map(|source| source.input)
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(atoms, vec![
        ([0, 2], vec![0]),
        ([1, 2], vec![1]),
        ([2, 3], vec![0]),
    ]);
    assert_eq!(output.input_nodes(0).collect::<Vec<_>>(), [0, 2, 3]);
    assert_eq!(output.input_nodes(1).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(output.input_atoms(0).collect::<Vec<_>>(), [
        (0, false),
        (2, false)
    ]);

    let reversed = RoundedGraph::build(
        &points,
        4,
        [[1, 0], [3, 2]].into_iter(),
        "rounding",
        &mut Unmetered,
    )
    .unwrap();
    assert_eq!(reversed.sites, output.sites);
    for (input, expected) in [(0, &[3, 2, 0][..]), (1, &[2, 1][..])] {
        assert_eq!(reversed.input_nodes(input).collect::<Vec<_>>(), expected);
    }
    assert_eq!(reversed.input_atoms(0).collect::<Vec<_>>(), [
        (2, true),
        (0, true)
    ]);
    assert_eq!(reversed.input_nodes(0).rev().collect::<Vec<_>>(), [0, 2, 3]);
    let reversed_atoms = reversed
        .atoms
        .iter()
        .map(|atom| {
            (
                atom.ends,
                reversed
                    .atom_uses(atom)
                    .iter()
                    .map(|source| (source.input, source.reversed))
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(reversed_atoms, vec![
        ([0, 2], vec![(0, true)]),
        ([1, 2], vec![(1, true)]),
        ([2, 3], vec![(0, true)]),
    ]);
}

#[test]
fn new_collinear_contacts_split_at_the_encoded_vertex() {
    let exact = |x, y| ExactChartPoint::from_rationals(x, y);
    let scalar = ExactRational::from_f64;
    let points = ExactPoints::from_exact(
        vec![
            exact(scalar(0.0), scalar(0.0)),
            exact(
                scalar(1.0),
                ExactRational::new(integer(1), integer(3)).unwrap(),
            ),
            exact(scalar(3.0), scalar(1.0)),
            exact(scalar(0.5), scalar(1.0 / 6.0)),
            exact(scalar(0.5), scalar(-1.0)),
        ],
        &mut Unmetered,
    )
    .unwrap();
    let output = RoundedGraph::build(
        &points,
        5,
        [[0, 1], [1, 2], [3, 4]].into_iter(),
        "rounding",
        &mut Unmetered,
    )
    .unwrap();
    let site = output.node_images[3];
    let first = output.node_images[0];
    let middle = output.node_images[1];
    assert!(
        output
            .atoms
            .iter()
            .any(|atom| atom.ends == [first.min(site), first.max(site)])
    );
    assert!(
        output
            .atoms
            .iter()
            .any(|atom| atom.ends == [middle.min(site), middle.max(site)])
    );
    assert!(
        !output
            .atoms
            .iter()
            .any(|atom| atom.ends == [first.min(middle), first.max(middle)])
    );
}

#[test]
fn collapsed_atom_retains_every_input_record_image() {
    let denominator = 10_u128 << 52;
    let base = denominator / 2 * 3;
    let points = ExactPoints::from_exact(
        vec![
            point(base + 1, base, denominator),
            point(base + 3, base, denominator),
        ],
        &mut Unmetered,
    )
    .unwrap();
    let output =
        RoundedGraph::build(&points, 2, [[0, 1]].into_iter(), "rounding", &mut Unmetered).unwrap();
    assert_eq!(output.node_images, [0, 0]);
    assert_eq!(output.sites, [XY::new(1.5, 1.5)]);
    assert_eq!(output.atoms.len(), 1);
    assert_eq!(output.atoms[0].ends, [0, 0]);
    assert_eq!(output.first_atom_use(&output.atoms[0]).input, 0);
    assert_eq!(output.input_nodes(0).collect::<Vec<_>>(), [0, 0]);
    let site = output.node_images[0];
    let cells = RoundedCells::build(output, &mut Unmetered).unwrap();
    assert!(cells.span_input_rows().next().is_none());
    let Some([point]) = cells.graph.point_atom_inputs(site) else {
        panic!("the collapsed atom retains one source input");
    };
    assert_eq!(point.input, 0);
}

fn literal_points(points: &[XY]) -> ExactPoints {
    ExactPoints::from_exact(
        points
            .iter()
            .map(|point| {
                ExactChartPoint::from_rationals(
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                )
            })
            .collect(),
        &mut Unmetered,
    )
    .unwrap()
}

#[test]
fn transported_faces_absorb_boundary_lines_and_only_their_own_points() {
    let points = literal_points(&[
        XY::new(0.0, 0.0),
        XY::new(1.0, 0.0),
        XY::new(1.0, 1.0),
        XY::new(0.0, 1.0),
        XY::new(0.5, 0.5),
        XY::new(2.0, 2.0),
    ]);
    let graph = RoundedGraph::build(
        &points,
        6,
        [[0, 1], [1, 2], [2, 3], [3, 0]].into_iter(),
        "rounding",
        &mut Unmetered,
    )
    .unwrap();
    let cells = RoundedCells::build(graph, &mut Unmetered).unwrap();
    let regions = cells.regions(|_| Some([1, 0]), 0, &mut Unmetered).unwrap();
    let layout = regions.layout(|face| face == 1, |_| true, |node| node >= 4);
    let ArealLayout::Boundaries(walks) = layout.areal else {
        panic!("the selected square survives");
    };
    assert_eq!(walks.len(), 1);
    let ring = crate::geometry::CoordSeq::try_from_points(
        &walks[0]
            .1
            .nodes(&cells)
            .map(|node| cells.graph.sites[node as usize].point())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(ring.len(), 5);
    assert!(crate::geometry::ring_winding(&ring).is_ccw());
    assert!(layout.lines.is_empty());
    assert_eq!(layout.points, [cells.graph.node_images[5]]);
}

#[test]
fn point_touching_selected_faces_keep_separate_boundary_cycles() {
    let points = literal_points(&[
        XY::new(0.0, 0.0),
        XY::new(1.0, 0.0),
        XY::new(0.0, 1.0),
        XY::new(-1.0, 0.0),
        XY::new(0.0, -1.0),
    ]);
    let graph = RoundedGraph::build(
        &points,
        5,
        [[0, 1], [1, 2], [2, 0], [0, 3], [3, 4], [4, 0]].into_iter(),
        "rounding",
        &mut Unmetered,
    )
    .unwrap();
    let cells = RoundedCells::build(graph, &mut Unmetered).unwrap();
    let regions = cells
        .regions(
            |edge| Some([if edge < 3 { 1 } else { 2 }, 0]),
            0,
            &mut Unmetered,
        )
        .unwrap();
    let layout = regions.layout(|face| face != 0, |_| false, |node| node == 0);
    let ArealLayout::Boundaries(walks) = layout.areal else {
        panic!("the two selected triangles survive");
    };
    assert_eq!(walks.len(), 2);
    assert_ne!(walks[0].0, walks[1].0);
    assert!(
        walks
            .iter()
            .all(|(_, ring)| ring.nodes(&cells).count() == 4)
    );
    assert!(layout.points.is_empty());
}
