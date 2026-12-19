//! Stalled dependency analysis and dependency-first component traversal.

/// A reader waiting for any of several producers can escape a cycle via an
/// external input. Remove just these open choice edges before finding SCCs;
/// keep every producer's own obligations intact. Required edges need *all*
/// their prerequisites to be externally resumable. Return the parked readers
/// so they aren't mistaken for missing producers.
pub(crate) fn park_open_choices(
    graph: &mut [Vec<usize>],
    choices: Vec<usize>,
    external: impl Iterator<Item = usize>,
) -> Vec<bool> {
    let mut callers = vec![Vec::new(); graph.len()];
    let mut needed = Vec::with_capacity(graph.len());
    for (i, dependencies) in graph.iter().enumerate() {
        needed.push(dependencies.len());
        for &dep in dependencies {
            callers[dep].push(i);
        }
    }
    for &i in &choices {
        needed[i] = 1;
    }
    let mut queue: Vec<_> = external.collect();
    while let Some(i) = queue.pop() {
        for &caller in &callers[i] {
            if needed[caller] == 0 {
                continue;
            }
            needed[caller] -= 1;
            if needed[caller] == 0 {
                queue.push(caller);
            }
        }
    }
    let mut open = vec![false; graph.len()];
    for i in choices {
        if needed[i] == 0 {
            graph[i].clear();
            open[i] = true;
        }
    }
    open
}

struct Visit {
    index: usize,
    low: usize,
    active: bool,
}

/// Dependency-first Tarjan walk. A caller may consume a prefix of components,
/// then delete vertices before resuming. No remaining prerequisite can be
/// inside an already consumed component. Adding an edge requires a fresh walk.
pub(crate) struct Components {
    visits: Vec<Option<Visit>>,
    root: usize,
    dfs: Vec<(usize, usize)>,
    active: Vec<usize>,
}

impl Components {
    pub(crate) fn new(count: usize) -> Self {
        Self {
            visits: (0..count).map(|_| None).collect(),
            root: 0,
            dfs: Vec::new(),
            active: Vec::new(),
        }
    }

    fn enter(&mut self, node: usize, index: usize) {
        self.visits[node] = Some(Visit {
            index,
            low: index,
            active: true,
        });
        self.dfs.push((node, 0));
        self.active.push(node);
    }

    /// Visit each live component until `consume` declines one. Restart only
    /// the unfinished path on the next call: an intervening deletion can split
    /// that component and even disconnect it from the current DFS root.
    pub(crate) fn prefix(
        &mut self,
        graph: &[Vec<usize>],
        live: impl Fn(usize) -> bool,
        mut consume: impl FnMut(&[usize]) -> bool,
    ) {
        let mut next_index = 0;
        while self.root < graph.len() {
            let root = self.root;
            if self.visits[root].is_some() || !live(root) {
                self.root += 1;
                continue;
            }
            self.enter(root, next_index);
            next_index += 1;
            while let Some(&mut (node, ref mut edge)) = self.dfs.last_mut() {
                if let Some(&target) = graph[node].get(*edge) {
                    *edge += 1;
                    if !live(target) {
                        continue;
                    }
                    match &self.visits[target] {
                        None => {
                            self.enter(target, next_index);
                            next_index += 1;
                        },
                        Some(v) if v.active => {
                            let index = v.index;
                            let visit = self.visits[node].as_mut().expect("active vertex");
                            visit.low = visit.low.min(index);
                        },
                        Some(_) => {},
                    }
                    continue;
                }
                self.dfs.pop();
                let visit = self.visits[node].as_ref().expect("finished vertex");
                let low = visit.low;
                if visit.index == low {
                    let start = self
                        .active
                        .iter()
                        .rposition(|&id| id == node)
                        .expect("SCC has a root");
                    if !consume(&self.active[start..]) {
                        for id in self.active.drain(..) {
                            self.visits[id] = None;
                        }
                        self.dfs.clear();
                        return;
                    }
                    for member in self.active.drain(start..) {
                        self.visits[member]
                            .as_mut()
                            .expect("discovered vertex")
                            .active = false;
                    }
                }
                if let Some(&(parent, _)) = self.dfs.last() {
                    let parent = self.visits[parent].as_mut().expect("active parent");
                    parent.low = parent.low.min(low);
                }
            }
            self.root += 1;
        }
    }
}

fn components(graph: &[Vec<usize>], mut emit: impl FnMut(&[usize])) {
    Components::new(graph.len()).prefix(
        graph,
        |_| true,
        |members| {
            emit(members);
            true
        },
    );
}

/// Returns the cyclic strongly connected components of a dense graph, ordered
/// by their smallest node. Callers supply canonical vertex and edge order.
pub(crate) fn cycles(graph: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let mut component_count = 0;
    let mut membership = vec![None; graph.len()];
    components(graph, |component| {
        if component.len() > 1 || graph[component[0]].contains(&component[0]) {
            for &member in component {
                membership[member] = Some(component_count);
            }
            component_count += 1;
        }
    });
    // Emit in source order without sorting the SCCs or their vertices. The
    // first member encountered assigns that SCC's output position.
    let mut output_index = vec![None; component_count];
    let mut components: Vec<Vec<usize>> = Vec::with_capacity(component_count);
    for (node, membership) in membership.into_iter().enumerate() {
        let Some(component) = membership else {
            continue;
        };
        let position = *output_index[component].get_or_insert_with(|| {
            let index = components.len();
            components.push(Vec::new());
            index
        });
        components[position].push(node);
    }
    components
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn separates_actual_cycles_from_incoming_consumers() {
        // 0 is an upstream consumer, not a member of its dependency's cycle.
        // A visited off-stack successor must not make two SCCs merge.
        let graph = [
            vec![2],
            vec![1],
            vec![3, 1],
            vec![4],
            vec![2],
            vec![],
            vec![0, 5],
        ];
        assert_eq!(cycles(&graph), [vec![1], vec![2, 3, 4]]);
        let mut order = Vec::new();
        components(&graph, |members| order.push(*members.iter().min().unwrap()));
        assert_eq!(order, [1, 2, 0, 5, 6]);
    }
}
