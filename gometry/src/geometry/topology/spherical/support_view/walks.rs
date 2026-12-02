//! Original occurrence order over an already-constructed spherical source.
//!
//! Fragment labels and their actual input images sew directed native spans.
//! This derives traversal metadata only; it constructs no geometry or graph.

use std::ops::Range;

use super::super::graph::SourceFragment;
use super::location::SourceScope;
use super::{
    GeometryErrorKind, Result, RootId, SelectedSphericalSupport, SourceCatalog,
    SphericalSourceLocation, SphericalSourceSpan,
};
use crate::collections::HashMap;
use crate::geometry::ExactRational;

/// A selected native span traversed by one original construction fragment.
#[derive(Clone, Copy)]
struct SphericalWalkSpan<'a> {
    span: SphericalSourceSpan<'a>,
    fragment: u32,
    forward: bool,
}

impl SphericalWalkSpan<'_> {
    /// Native endpoints in the original fragment's traversal direction.
    fn nodes(&self) -> [u32; 2] {
        let mut nodes = self.span.nodes();
        if !self.forward {
            nodes.reverse();
        }
        nodes
    }

    /// Re-express an exact canonical interior parameter in this occurrence's directed walk.
    fn directed_parameter(self, coordinate: &ExactRational) -> Result<ExactRational> {
        if (self.span.world_dart() & 1 == 0) == self.forward {
            Ok(coordinate.clone())
        } else {
            ExactRational::one().try_subtract(coordinate)
        }
    }

    /// Original eligibility of this occurrence's own conditioning fragment.
    fn interval(&self) -> [f64; 2] {
        match self.span.cells.graph.input_fragment(self.fragment) {
            SourceFragment::Edge { section, .. } => section.interval(),
            SourceFragment::Point { .. } => {
                unreachable!("a native span occurrence is an original edge fragment")
            },
        }
    }
}

/// A boundary occurrence and any actual retained input parameter at its entry.
#[derive(Clone, Copy)]
pub(crate) struct SphericalWalkNode {
    node: u32,
    /// Whole/half source intervals own these exact control values. A later
    /// endpoint at the same stationary position does not replace its entry.
    known_parameter: Option<f64>,
    /// Original eligibility for an unqualified inverse at a constructed node.
    interval: [f64; 2],
}

/// Original-root position, ordered by native traversal rather than a numerical
/// global angular inverse. Interior coordinates cannot become boundaries.
#[derive(Clone)]
pub(crate) enum SphericalWalkPosition {
    Boundary(usize),
    Interior {
        span: usize,
        coordinate: ExactRational,
    },
}

impl SphericalWalkPosition {
    pub(crate) fn compare(&self, other: &Self) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        let index = |position: &Self| match position {
            Self::Boundary(index) | Self::Interior { span: index, .. } => *index,
        };
        let order = index(self).cmp(&index(other));
        if !order.is_eq() {
            return Ok(order);
        }
        Ok(match (self, other) {
            (Self::Boundary(_), Self::Boundary(_)) => Ordering::Equal,
            (Self::Boundary(_), Self::Interior { .. }) => Ordering::Less,
            (Self::Interior { .. }, Self::Boundary(_)) => Ordering::Greater,
            (Self::Interior { coordinate: a, .. }, Self::Interior { coordinate: b, .. }) => {
                a.try_cmp(b)?
            },
        })
    }
}

/// One original root occurrence at a canonical source location.
pub(crate) struct SphericalWalkVisit {
    pub(crate) root: RootId,
    pub(crate) position: SphericalWalkPosition,
    pub(crate) field: SphericalWalkField,
}

/// Field authority comes from an actual input control, or remains an inverse.
#[derive(Clone, Copy)]
pub(crate) enum SphericalWalkField {
    Known(f64),
    Projected([f64; 2]),
}

/// Same-catalog original traversals with sparse node/span occurrence lookup.
pub(crate) struct SphericalSourceWalks<'a> {
    scope: SourceScope<'a>,
    roots: Vec<Range<usize>>,
    spans: Vec<SphericalWalkSpan<'a>>,
    nodes: Vec<SphericalWalkNode>,
    at_node: HashMap<u32, Vec<(RootId, usize)>>,
    at_span: HashMap<u32, Vec<(RootId, usize)>>,
}

fn traversal_error() -> crate::error::Error {
    GeometryErrorKind::message(
        "canonical source fragment does not retain its directed original traversal",
    )
}

impl<'a> SelectedSphericalSupport<'a> {
    /// Sew original line traversals from this construction's catalog/fragment
    /// labels. Conditioning sections remain ordered controls, not new records.
    pub(in crate::geometry) fn source_walks(&self) -> Result<SphericalSourceWalks<'a>> {
        let mut outgoing = crate::collections::try_hash_map()?;
        let mut counts = crate::collections::try_hash_map()?;
        for span in self.spans() {
            for (binding, forward) in span.source_bindings() {
                let item = SphericalWalkSpan {
                    span,
                    fragment: binding.fragment(),
                    forward,
                };
                let [from, to] = item.nodes();
                match outgoing.entry((binding.fragment(), from)) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(item);
                        let count = counts.entry(binding.fragment()).or_insert(0_usize);
                        *count = count.wrapping_add(1);
                    },
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        // Multiple chart ports can lend the same canonical
                        // fragment occurrence. They are not additional visits.
                        if entry.get().nodes()[1] != to
                            || entry.get().span.world_dart() / 2 != span.world_dart() / 2
                        {
                            return Err(traversal_error());
                        }
                    },
                }
            }
        }
        let sources = self.sources();
        let mut roots = Vec::with_capacity(sources.edge_count());
        let mut spans = Vec::with_capacity(outgoing.len());
        let mut nodes: Vec<SphericalWalkNode> =
            Vec::with_capacity(outgoing.len().saturating_add(sources.edge_count()));
        let mut bindings = self
            .original_bindings()
            .filter(|binding| binding.interval().is_some())
            .collect::<Vec<_>>();
        bindings.sort_unstable_by(|a, b| {
            a.root()
                .index()
                .cmp(&b.root().index())
                .then_with(|| {
                    a.interval().expect("edge fragment")[0]
                        .total_cmp(&b.interval().expect("edge fragment")[0])
                })
                .then_with(|| a.fragment().cmp(&b.fragment()))
        });
        let mut input = bindings.iter().peekable();
        for original in 0..sources.edge_count() {
            let start = spans.len();
            let mut first = true;
            while input
                .peek()
                .is_some_and(|binding| binding.root().index() == original)
            {
                let binding = input.next().expect("peeked original fragment");
                let interval = binding
                    .interval()
                    .expect("only edge fragments are collected");
                let [from, end] = binding.input_images();
                if first {
                    nodes.push(SphericalWalkNode {
                        node: from,
                        known_parameter: Some(interval[0]),
                        interval,
                    });
                    first = false;
                } else if nodes.last().expect("root entry").node != from {
                    return Err(traversal_error());
                }
                let mut current = from;
                for _ in 0..counts.get(&binding.fragment()).copied().unwrap_or(0) {
                    let item = outgoing
                        .remove(&(binding.fragment(), current))
                        .ok_or_else(traversal_error)?;
                    current = item.nodes()[1];
                    spans.push(item);
                    nodes.push(SphericalWalkNode {
                        node: current,
                        known_parameter: None,
                        interval,
                    });
                }
                if current != end {
                    return Err(traversal_error());
                }
                let last = nodes
                    .last_mut()
                    .expect("an original fragment has its entry");
                last.known_parameter.get_or_insert(interval[1]);
            }
            if first {
                return Err(traversal_error());
            }
            roots.push(start..spans.len());
        }
        if !outgoing.is_empty() || input.next().is_some() {
            return Err(traversal_error());
        }
        let mut at_node = crate::collections::try_hash_map()?;
        let mut at_span = crate::collections::try_hash_map()?;
        for (original, range) in roots.iter().enumerate() {
            let root =
                RootId::from_index(u32::try_from(original).expect("native original-root width"));
            let start = range.start.wrapping_add(original);
            let end = range.end.wrapping_add(original);
            #[expect(
                clippy::indexing_slicing,
                reason = "a walk's boundaries occupy the span range plus one previously written entry per preceding root"
            )]
            let boundaries = &nodes[start..=end];
            for (boundary, event) in (range.start..=range.end).zip(boundaries) {
                at_node
                    .entry(event.node)
                    .or_insert_with(Vec::new)
                    .push((root, boundary));
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "root ranges are recorded as the walk spans are appended"
            )]
            let items = &spans[range.clone()];
            for (index, item) in range.clone().zip(items) {
                let span = item.span.world_dart() / 2;
                at_span
                    .entry(span)
                    .or_insert_with(Vec::new)
                    .push((root, index));
            }
        }
        Ok(SphericalSourceWalks {
            scope: SourceScope::from_support(self),
            roots,
            spans,
            nodes,
            at_node,
            at_span,
        })
    }
}

impl<'a> SphericalSourceWalks<'a> {
    /// Original input catalog; native traversal indexes never replace its roots.
    pub(in crate::geometry) const fn sources(&self) -> &'a SourceCatalog {
        self.scope.sources()
    }

    /// Span positions of the catalog root's forward walk. The final boundary is `end`.
    pub(crate) fn root_range(&self, root: RootId) -> Range<usize> {
        self.root_span_range(root).clone()
    }

    /// Borrow the retained walk interval for a root in this original catalog.
    #[expect(
        clippy::indexing_slicing,
        reason = "root positions use the catalog that issued this walk's root rows"
    )]
    fn root_span_range(&self, root: RootId) -> &Range<usize> {
        &self.roots[root.index()]
    }

    /// Borrow the traversal occurrence named by a same-owner sparse index.
    #[expect(
        clippy::indexing_slicing,
        reason = "sparse span occurrences index the walk's admitted traversal column"
    )]
    fn span_at(&self, index: usize) -> SphericalWalkSpan<'a> {
        self.spans[index]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the packed boundary table holds one entry per span and each preceding root adds one terminal entry"
    )]
    fn node_at(&self, root: RootId, boundary: usize) -> SphericalWalkNode {
        self.nodes[boundary.wrapping_add(root.index())]
    }

    /// Whether this original root has no nonconstant native span.
    pub(crate) fn stationary(&self, root: RootId) -> bool {
        self.root_span_range(root).is_empty()
    }

    /// A stationary suffix starts before the original endpoint. Its first
    /// actual input control remains the node entry, rather than parameter one.
    pub(crate) fn stationary_suffix(&self, root: RootId) -> bool {
        let range = self.root_span_range(root);
        self.node_at(root, range.end)
            .known_parameter
            .is_some_and(|parameter| parameter < 1.0)
    }

    /// Actual original endpoint ownership, never a numerical inverse test.
    pub(crate) fn original_end(&self, visit: &SphericalWalkVisit) -> bool {
        let SphericalWalkPosition::Boundary(boundary) = visit.position else {
            return false;
        };
        boundary == self.root_span_range(visit.root).end
            && self
                .node_at(visit.root, boundary)
                .known_parameter
                .is_some_and(|parameter| parameter.to_bits() == 1.0_f64.to_bits())
    }

    /// An actual native traversal boundary, with its original field authority.
    pub(crate) fn boundary_visit(&self, root: RootId, boundary: usize) -> SphericalWalkVisit {
        let node = self.node_at(root, boundary);
        let field = node.known_parameter.map_or(
            SphericalWalkField::Projected(node.interval),
            SphericalWalkField::Known,
        );
        SphericalWalkVisit {
            root,
            position: SphericalWalkPosition::Boundary(boundary),
            field,
        }
    }

    /// Lend the owned node at a real original traversal boundary.
    pub(crate) fn boundary_location(
        &self,
        root: RootId,
        boundary: usize,
    ) -> SphericalSourceLocation<'a> {
        self.scope.node(self.node_at(root, boundary).node)
    }

    /// Earliest original occurrence, using catalog order and native traversal.
    /// The sparse indexes are populated in that order during preparation.
    pub(crate) fn earliest(
        &self,
        location: &SphericalSourceLocation<'a>,
    ) -> Result<(RootId, SphericalWalkPosition)> {
        debug_assert!(std::ptr::eq(self.sources(), location.sources()));
        match location {
            SphericalSourceLocation::Node(node) => {
                let &(root, boundary) = self
                    .at_node
                    .get(&node.id())
                    .and_then(|positions| positions.first())
                    .expect("selected linework node has an original traversal");
                Ok((root, SphericalWalkPosition::Boundary(boundary)))
            },
            SphericalSourceLocation::SpanInterior(interior) => {
                let &(root, index) = self
                    .at_span
                    .get(&(interior.span().world_dart() / 2))
                    .and_then(|positions| positions.first())
                    .expect("selected linework span has an original traversal");
                let item = self.span_at(index);
                let coordinate = item.directed_parameter(interior.coordinate())?;
                Ok((root, SphericalWalkPosition::Interior {
                    span: index,
                    coordinate,
                }))
            },
        }
    }

    /// Source-order tie comparison without scanning every coincident contributor.
    pub(crate) fn compare_locations(
        &self,
        first: &SphericalSourceLocation<'a>,
        second: &SphericalSourceLocation<'a>,
    ) -> Result<std::cmp::Ordering> {
        let (a, first) = self.earliest(first)?;
        let (b, second) = self.earliest(second)?;
        let root_order = a.index().cmp(&b.index());
        if root_order.is_eq() {
            first.compare(&second)
        } else {
            Ok(root_order)
        }
    }

    /// Discover every original occurrence through same-source sparse bindings.
    /// No root admits another root's sampled point, and no inverse orders cuts.
    pub(crate) fn visits(
        &self,
        location: &SphericalSourceLocation<'a>,
        output: &mut Vec<SphericalWalkVisit>,
    ) -> Result<()> {
        debug_assert!(std::ptr::eq(self.sources(), location.sources()));
        output.clear();
        match location {
            SphericalSourceLocation::Node(node) => {
                for &(root, boundary) in self.at_node.get(&node.id()).into_iter().flatten() {
                    output.push(self.boundary_visit(root, boundary));
                }
            },
            SphericalSourceLocation::SpanInterior(interior) => {
                for &(root, index) in self
                    .at_span
                    .get(&(interior.span().world_dart() / 2))
                    .into_iter()
                    .flatten()
                {
                    let item = self.span_at(index);
                    let coordinate = item.directed_parameter(interior.coordinate())?;
                    let interval = item.interval();
                    output.push(SphericalWalkVisit {
                        root,
                        position: SphericalWalkPosition::Interior {
                            span: index,
                            coordinate,
                        },
                        field: SphericalWalkField::Projected(interval),
                    });
                }
            },
        }
        Ok(())
    }
}
