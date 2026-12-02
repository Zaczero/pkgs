//! Independent recipient layouts over one shared source membership arena.
//!
//! Common selected-face adjacencies are attached to canonical row ranges. A
//! rollback union-find visits those ranges once, sharing connectivity work
//! between recipients without retaining a dense graph-sized mask for each row.

use super::{
    ArealLayout, BoundaryStack, CellSelection, CellTopology, SelectedLayout, selected_layout,
    selected_lines,
};
use crate::geometry::graph::row_sets::{RowSet, RowSets};
use crate::geometry::graph::support::{CellRows, RowSupport};
use crate::work::Unmetered;

/// Original relatively open cell supplying a restricted native site's support.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum SourceCell {
    /// An unchanged native site, retaining all of its original row locations.
    Node(u32),
    /// A new restriction event in the relatively open original span.
    Span(usize),
}

/// Closed selection columns borrowing their one immutable row-membership arena.
///
/// Restriction preserves source membership but can turn an old areal boundary
/// into residual linework. Both cell roots therefore supply closed membership;
/// the new face columns decide dimensional absorption and boundary traversal.
struct LayoutRows<'a> {
    sets: &'a RowSets,
    faces: &'a [RowSet],
    spans: &'a [CellRows],
    nodes: &'a [CellRows],
    boundaries: &'a [Vec<usize>],
}

impl LayoutRows<'_> {
    /// Open face membership in either the native or restricted topology.
    fn face(&self, row: usize, face: u32) -> bool {
        self.sets.contains(Self::face_root(self.faces, face), row)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the face column and ID share the native or restricted topology"
    )]
    const fn face_root(faces: &[RowSet], face: u32) -> RowSet {
        faces[face as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the incident dart names a span of this layout's topology"
    )]
    const fn dart_support(&self, dart: u32) -> CellRows {
        self.spans[(dart / 2) as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "an isolated host names a node of this layout's topology"
    )]
    const fn node_support(&self, node: u32) -> CellRows {
        self.nodes[node as usize]
    }

    fn selection(&self, row: usize) -> CellSelection {
        let closed = |&cell: &CellRows| cell.closed(self.sets, Some(row));
        CellSelection {
            faces: self
                .faces
                .iter()
                .map(|&root| self.sets.contains(root, row))
                .collect(),
            spans: self.spans.iter().map(closed).collect(),
            nodes: self.nodes.iter().map(closed).collect(),
        }
    }
}

/// A selected face adjacency applying throughout one canonical row subtree.
struct Join {
    rows: std::ops::Range<usize>,
    faces: [usize; 2],
}

/// Operation-local face connectivity, with no path compression across snapshots.
struct FaceComponents {
    parents: Vec<usize>,
    sizes: Vec<usize>,
    /// Joined child and its parent's previous size, in transition order.
    changes: Vec<(usize, usize)>,
}

impl FaceComponents {
    fn new(count: usize) -> Self {
        Self {
            parents: (0..count).collect(),
            sizes: vec![1; count],
            changes: Vec::new(),
        }
    }

    /// Follow parent links without compressing across a rollback checkpoint.
    #[expect(
        clippy::indexing_slicing,
        reason = "all input faces and stored parents belong to the fixed component domain"
    )]
    fn root(&self, mut face: usize) -> usize {
        loop {
            let parent = self.parents[face];
            if parent == face {
                return face;
            }
            face = parent;
        }
    }

    /// Join by component size, keeping the first root on equal sizes.
    #[expect(
        clippy::indexing_slicing,
        reason = "the two distinct roots address the same aligned parent and size domains"
    )]
    fn join(&mut self, faces: [usize; 2]) {
        let [left, right] = faces.map(|face| self.root(face));
        if left == right {
            return;
        }
        let [left_size, right_size] = [left, right].map(|face| self.sizes[face]);
        let (parent, child, prior_size) = if left_size < right_size {
            (right, left, right_size)
        } else {
            (left, right, left_size)
        };
        self.changes.push((child, prior_size));
        self.parents[child] = parent;
        self.sizes[parent] = left_size.wrapping_add(right_size);
    }

    /// Undo only joins performed after this traversal branch's checkpoint.
    #[expect(
        clippy::indexing_slicing,
        reason = "undo replays stored child links in reverse; each parent remains in the same component domain"
    )]
    fn restore(&mut self, checkpoint: usize) {
        while self.changes.len() != checkpoint {
            let (child, size) = self.changes.pop().expect("a recorded face join");
            let parent = self.parents[child];
            self.sizes[parent] = size;
            self.parents[child] = child;
        }
    }
}

/// Sparse boundary traversal scratch reused across all original recipients.
struct Boundaries {
    /// Each tag contains the last active row and whether it was visited there.
    marks: Vec<usize>,
    /// This row's directed boundary in source span order. Retain its capacity.
    directed: Vec<u32>,
    stack: BoundaryStack,
}

impl Boundaries {
    const VISITED: usize = 1;
    const INACTIVE: usize = usize::MAX;

    fn new(topology: &impl CellTopology) -> Self {
        let darts = topology.span_count().wrapping_mul(2);
        Self {
            marks: vec![Self::INACTIVE; darts],
            directed: Vec::new(),
            stack: BoundaryStack::new(topology.node_count()),
        }
    }

    fn layout(
        &mut self,
        topology: &impl CellTopology,
        support: &LayoutRows<'_>,
        components: &FaceComponents,
        row: usize,
    ) -> ArealLayout {
        let endpoint = |dart| topology.dart_endpoint(dart, false);
        // A row indexes the existing Vec-of-Vecs of boundary spans, so its
        // tag fits with a spare bit and cannot equal the inactive sentinel.
        let active = row.wrapping_mul(2);
        let visited = active | Self::VISITED;
        #[expect(
            clippy::indexing_slicing,
            reason = "the row traversal is over this same arena's boundary rows"
        )]
        let spans = &support.boundaries[row];
        self.directed.clear();
        self.directed.reserve(spans.len());
        for &span in spans {
            let [forward, reverse] = super::span_darts(span);
            let dart = if support.face(row, topology.left_face(forward)) {
                forward
            } else {
                reverse
            };
            *Self::mark(&mut self.marks, dart) = active;
            self.directed.push(dart);
        }
        let mut walks = Vec::new();
        for &start in &self.directed {
            if *Self::mark(&mut self.marks, start) == visited {
                continue;
            }
            let component = components.root(topology.left_face(start) as usize);
            let mut dart = start;
            loop {
                let mark = Self::mark(&mut self.marks, dart);
                assert_eq!(*mark, active, "a boundary closes at its seed");
                *mark = visited;
                let Ok(cycle) = self.stack.visit(dart, &endpoint, &mut Unmetered);
                if let Some(cycle) = cycle {
                    walks.push((component, cycle));
                }
                let mut next = topology.successor(dart);
                let mut crossed = 0_usize;
                while *Self::mark(&mut self.marks, next) & !Self::VISITED != active {
                    debug_assert!(
                        support.face(row, topology.left_face(next))
                            && support.face(row, topology.left_face(next ^ 1)),
                        "boundary continuation crosses a selected internal interface",
                    );
                    next = topology.successor(next ^ 1);
                    crossed = crossed.wrapping_add(1);
                    assert!(crossed <= self.marks.len(), "selected boundary fan closes");
                }
                dart = next;
                if dart == start {
                    let Ok(cycle) = self.stack.close(start, &endpoint, &mut Unmetered);
                    walks.push((component, cycle));
                    break;
                }
            }
        }
        if walks.is_empty() {
            if support.face(row, 0) {
                ArealLayout::Full
            } else {
                ArealLayout::Empty
            }
        } else {
            ArealLayout::Boundaries(walks)
        }
    }

    /// Locate a dart's visit tag in the fixed paired topology.
    #[expect(
        clippy::indexing_slicing,
        reason = "all departures come from the paired topology that sized the column"
    )]
    const fn mark(marks: &mut [usize], dart: u32) -> &mut usize {
        &mut marks[dart as usize]
    }
}

/// Derive every independent row without cloning whole-graph selections per row.
///
/// Unlike `partition_layouts`, recipients may overlap or nest. Native face,
/// dart, site and row identities survive; only omitted selected-face interfaces
/// are coarsened. Lower dimensions are absorbed by that same row's support.
pub(in crate::geometry) fn selected_row_layouts(
    topology: &impl CellTopology,
    support: &RowSupport,
) -> Vec<SelectedLayout> {
    row_layouts::<true>(topology, &LayoutRows {
        sets: &support.sets,
        faces: &support.faces,
        spans: &support.spans,
        nodes: &support.nodes,
        boundaries: &support.boundaries,
    })
}

/// Append a part to the cell's recipient, issued by the same row arena that sized the buckets.
fn add_row_part<T>(buckets: &mut [Vec<T>], row: usize, part: T) {
    buckets
        .get_mut(row)
        .expect("recipient belongs to the row arena")
        .push(part);
}

/// Transport original closed row sets through a known-incidence restriction.
///
/// Parent IDs belong to `support`. An absent face is outside the restriction;
/// an absent span or site has only computational ancestry. The new topology
/// supplies closure of selected faces. No row arena or dense per-row masks are
/// copied, and an old boundary survives when restriction removes its area.
pub(in crate::geometry) fn restricted_row_layouts(
    topology: &impl CellTopology,
    support: &RowSupport,
    face_parents: &[Option<u32>],
    span_parents: &[Option<usize>],
    node_parent: impl Fn(usize) -> Option<SourceCell>,
) -> Vec<SelectedLayout> {
    debug_assert_eq!(face_parents.len(), topology.face_count());
    debug_assert_eq!(span_parents.len(), topology.span_count());
    let empty = CellRows {
        interior: RowSet::EMPTY,
        boundary: RowSet::EMPTY,
    };
    let faces = face_parents
        .iter()
        .map(|parent| parent.map_or(RowSet::EMPTY, |face| support.face_root(face as usize)))
        .collect::<Vec<_>>();
    let spans = span_parents
        .iter()
        .map(|parent| parent.map_or(empty, |span| support.span_rows(span)))
        .collect::<Vec<_>>();
    let nodes = (0..topology.node_count())
        .map(|node| match node_parent(node) {
            Some(SourceCell::Node(node)) => support.node_rows(node as usize),
            Some(SourceCell::Span(span)) => support.span_rows(span),
            None => empty,
        })
        .collect::<Vec<_>>();
    let mut boundaries = vec![Vec::new(); support.sets.row_count()];
    for span in 0..topology.span_count() {
        let [left, right] = topology
            .span_faces(span)
            .map(|face| LayoutRows::face_root(&faces, face));
        support
            .sets
            .changed_rows(left, right, |row| add_row_part(&mut boundaries, row, span));
    }
    row_layouts::<false>(topology, &LayoutRows {
        sets: &support.sets,
        faces: &faces,
        spans: &spans,
        nodes: &nodes,
        boundaries: &boundaries,
    })
}

/// Native closed spans already contain adjacent area; inherited spans may not
/// carry newly introduced guard-face closure. Keep that distinction at the
/// producer call so native batches do not repeat their established closure.
fn row_layouts<const CLOSED_SPANS: bool>(
    topology: &impl CellTopology,
    support: &LayoutRows<'_>,
) -> Vec<SelectedLayout> {
    let count = support.sets.row_count();
    if count == 0 {
        return Vec::new();
    }
    if count == 1 {
        return vec![selected_layout(topology, &support.selection(0))];
    }
    let mut lines = vec![Vec::new(); count];
    let mut joins = Vec::new();
    debug_assert_eq!(topology.span_count(), support.spans.len());
    for (span, cell) in support.spans.iter().enumerate() {
        let faces @ [left, right] = topology.span_faces(span);
        let roots @ [left_rows, right_rows] =
            faces.map(|face| LayoutRows::face_root(support.faces, face));
        if left != right {
            support.sets.common_ranges(left_rows, right_rows, |rows| {
                joins.push(Join {
                    rows,
                    faces: faces.map(|face| face as usize),
                });
            });
        }
        let mut publish_line = |row| add_row_part(&mut lines, row, span);
        support
            .sets
            .rows_excluding(cell.interior, &roots, &mut publish_line);
        if !CLOSED_SPANS {
            support
                .sets
                .rows_excluding(cell.boundary, &roots, publish_line);
        }
    }
    // Canonical row intervals are disjoint or nested. This is their preorder,
    // including parent joins before either child's connectivity snapshot.
    joins.sort_unstable_by(|left, right| {
        left.rows
            .start
            .cmp(&right.rows.start)
            .then_with(|| right.rows.end.cmp(&left.rows.end))
    });
    let mut points = vec![Vec::new(); count];
    let mut exclusions = Vec::new();
    debug_assert_eq!(topology.node_count(), support.nodes.len());
    for (node, cell) in support.nodes.iter().enumerate() {
        exclusions.clear();
        let node_id = u32::try_from(node).expect("admitted native site");
        for dart in topology.incident_darts(node_id) {
            let span = support.dart_support(dart);
            exclusions.extend([span.interior, span.boundary]);
            if !CLOSED_SPANS {
                exclusions.push(LayoutRows::face_root(
                    support.faces,
                    topology.left_face(dart),
                ));
            }
        }
        // Span-free points instead inherit their one native containing face.
        // Host entries are collected below so this pass remains linear in native
        // incidence rather than looking up a host independently for each site.
        if exclusions.is_empty() {
            continue;
        }
        for root in [cell.interior, cell.boundary] {
            support.sets.rows_excluding(root, &exclusions, |row| {
                add_row_part(&mut points, row, node_id);
            });
        }
    }
    for (node, face) in topology.isolated_hosts() {
        let cell = support.node_support(node);
        let host = LayoutRows::face_root(support.faces, face);
        for root in [cell.interior, cell.boundary] {
            support.sets.rows_excluding(root, &[host], |row| {
                add_row_part(&mut points, row, node);
            });
        }
    }
    for row in &mut points {
        row.sort_unstable();
    }
    drop(exclusions);
    let mut output = lines
        .into_iter()
        .zip(points)
        .map(|(spans, points)| SelectedLayout {
            areal: ArealLayout::Empty,
            lines: selected_lines(topology, &spans),
            points,
        })
        .collect::<Vec<_>>();
    let mut traversal = RowTraversal {
        topology,
        support,
        joins: &joins,
        cursor: 0,
        components: FaceComponents::new(topology.face_count()),
        boundaries: Boundaries::new(topology),
    };
    traversal.select(0, &mut output);
    debug_assert_eq!(traversal.cursor, joins.len());
    output
}

/// Walk row ranges in preorder, rolling face connectivity back between siblings.
struct RowTraversal<'a, T> {
    topology: &'a T,
    support: &'a LayoutRows<'a>,
    joins: &'a [Join],
    cursor: usize,
    components: FaceComponents,
    boundaries: Boundaries,
}

impl<T: CellTopology> RowTraversal<'_, T> {
    fn select(&mut self, start: usize, output: &mut [SelectedLayout]) {
        let end = start.wrapping_add(output.len());
        let checkpoint = self.components.changes.len();
        while let Some(join) = self.joins.get(self.cursor)
            && join.rows.start == start
            && join.rows.end == end
        {
            self.components.join(join.faces);
            self.cursor = self.cursor.wrapping_add(1);
        }
        match output {
            [] => unreachable!("connectivity traversal only visits nonempty row ranges"),
            [row] => {
                row.areal =
                    self.boundaries
                        .layout(self.topology, self.support, &self.components, start);
            },
            rows => {
                let half = rows.len() / 2;
                let (left, right) = rows.split_at_mut(half);
                self.select(start, left);
                self.select(start.wrapping_add(half), right);
            },
        }
        self.components.restore(checkpoint);
    }
}
