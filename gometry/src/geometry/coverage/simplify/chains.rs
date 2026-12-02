//! Linear chain indexing over canonical coverage interfaces.
//!
//! CSR adjacency contains interface ordinals only. Native node/span identities
//! and face ownership remain in the borrowed coverage; no incidence is changed.

/// Native identities and original recipients needed for chain tracing alone.
pub(super) trait Interface {
    fn nodes(&self) -> [u32; 2];
    fn rows(&self) -> [Option<usize>; 2];

    fn class(&self) -> [Option<usize>; 2] {
        let mut rows = self.rows();
        rows.sort_unstable();
        rows
    }
}

/// One maximal same-owner-pair chain, with a duplicate closing node for cycles.
pub(super) struct Chain {
    pub(super) nodes: Vec<u32>,
    pub(super) spans: Vec<usize>,
}

/// Interface-only adjacency in the external canonical node namespace.
struct Adjacency {
    starts: Vec<usize>,
    edges: Vec<usize>,
}

impl Adjacency {
    fn incident(&self, node: u32) -> &[usize] {
        let node = node as usize;
        let start = *self.starts.get(node).expect("canonical interface node");
        let end = *self
            .starts
            .get(node.wrapping_add(1))
            .expect("canonical interface node end");
        self.edges.get(start..end).expect("interface CSR row")
    }

    fn junction(&self, node: u32, interfaces: &[impl Interface]) -> bool {
        match self.incident(node) {
            &[first, second] => {
                interfaces.get(first).expect("interface ordinal").class()
                    != interfaces.get(second).expect("interface ordinal").class()
            },
            _ => true,
        }
    }
}

/// Derive maximal chains in one interface pass; class changes pin their junction.
pub(super) fn chains(interfaces: &[impl Interface]) -> (usize, Vec<Chain>) {
    let nodes = interfaces
        .iter()
        .flat_map(Interface::nodes)
        .max()
        .map_or(0, |node| (node as usize).wrapping_add(1));
    let mut counts = vec![0_usize; nodes];
    for interface in interfaces {
        for node in interface.nodes() {
            let count = counts.get_mut(node as usize).expect("interface node");
            *count = count.wrapping_add(1);
        }
    }
    let mut starts = Vec::with_capacity(nodes.wrapping_add(1));
    starts.push(0_usize);
    for count in &mut counts {
        let start = *starts.last().expect("CSR starts at zero");
        starts.push(start.wrapping_add(*count));
        *count = start;
    }
    let mut edges = vec![0; interfaces.len().wrapping_mul(2)];
    for (edge, interface) in interfaces.iter().enumerate() {
        for node in interface.nodes() {
            let cursor = counts
                .get_mut(node as usize)
                .expect("interface node cursor");
            *edges
                .get_mut(*cursor)
                .expect("reserved interface incidence") = edge;
            *cursor = cursor.wrapping_add(1);
        }
    }
    drop(counts);
    let adjacency = Adjacency { starts, edges };
    let mut visited = vec![false; interfaces.len()];
    let mut output = Vec::new();
    for (edge, interface) in interfaces.iter().enumerate() {
        if *visited.get(edge).expect("interface visited slot") {
            continue;
        }
        let [a, b] = interface.nodes();
        let start = if adjacency.junction(a, interfaces) {
            Some(a)
        } else if adjacency.junction(b, interfaces) {
            Some(b)
        } else {
            None
        };
        if let Some(start) = start {
            output.push(follow(edge, start, interfaces, &adjacency, &mut visited));
        }
    }
    for (edge, interface) in interfaces.iter().enumerate() {
        if !visited.get(edge).expect("interface visited slot") {
            output.push(follow(
                edge,
                interface.nodes()[0],
                interfaces,
                &adjacency,
                &mut visited,
            ));
        }
    }
    (nodes, output)
}

fn follow(
    mut edge: usize,
    start: u32,
    interfaces: &[impl Interface],
    adjacency: &Adjacency,
    visited: &mut [bool],
) -> Chain {
    let mut output = Chain {
        nodes: vec![start],
        spans: Vec::new(),
    };
    let mut node = start;
    loop {
        *visited.get_mut(edge).expect("live interface visited slot") = true;
        output.spans.push(edge);
        let [a, b] = interfaces.get(edge).expect("live interface").nodes();
        let next = if node == a { b } else { a };
        output.nodes.push(next);
        if next == start || adjacency.junction(next, interfaces) {
            break;
        }
        let &[first, second] = adjacency.incident(next) else {
            unreachable!("a nonjunction has exactly two interface incidences")
        };
        let following = if first == edge { second } else { first };
        if *visited
            .get(following)
            .expect("following interface visited slot")
        {
            break;
        }
        node = next;
        edge = following;
    }
    output
}
