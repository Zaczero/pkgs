//! Demand traversal over parser rows. Each `(occurrence, role)` is emitted
//! once, after its selected dependencies; no Rust frame follows AST depth.

use jai_core::index::optional;
use rustc_hash::FxHashMap;

use super::*;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Need {
    Expr,
    Stmt,
    Type,
    Decl,
    Proc,
    Aggregate,
    Directive,
    Using,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Job(pub NodeId, pub Need);

pub(super) type Deps = SmallVec<[Job; 8]>;

/// Replay trees are local to the demanded fragment. The first role at an
/// occurrence needs no hashing; secondary roles (e.g. a declaration used as
/// a statement) and small subtrees of large file outlines use sparse rows.
#[derive(Default)]
struct Rows {
    primary: Vec<Option<(Need, u32)>>,
    other: FxHashMap<Job, u32>,
}

impl Rows {
    fn get(&self, job: Job) -> Option<u32> {
        if let Some(slot) = self.primary.get(job.0.index()) {
            let (role, row) = (*slot)?;
            if role == job.1 {
                return Some(row);
            }
        }
        self.other.get(&job).copied()
    }

    fn insert(&mut self, job: Job, row: u32) {
        if let Some(slot @ None) = self.primary.get_mut(job.0.index()) {
            *slot = Some((job.1, row));
        } else {
            self.other.insert(job, row);
        }
    }
}

pub(super) struct Lowerer<'a> {
    pub source: &'a Source,
    pub tree: &'a SyntaxTree,
    pub data: FragmentData,
    rows: Rows,
}

impl<'a> Lowerer<'a> {
    pub fn new(source: &'a Source, tree: &'a SyntaxTree) -> Self {
        Self {
            source,
            tree,
            data: FragmentData::default(),
            rows: Rows {
                primary: if std::ptr::eq(tree, &source.input.tree) {
                    Vec::new()
                } else {
                    vec![None; tree.node_count()]
                },
                other: FxHashMap::default(),
            },
        }
    }

    pub fn walk(&mut self, root: Job) {
        enum Work {
            Enter(Job),
            Finish(Job),
            Block(NodeId),
        }
        let mut todo = SmallVec::<[Work; 32]>::new();
        let mut deps = Deps::new();
        let mut blocks = SmallVec::<[(_, Option<NodeId>, usize); 4]>::new();
        // Suffixes hold finished children of nested blocks until their list is emitted.
        let mut statements = SmallVec::<[LocalStmtId; 16]>::new();
        let tree = self.tree;
        todo.push(Work::Enter(root));
        while let Some(work) = todo.pop() {
            let (job, entering) = match work {
                Work::Enter(job) => (job, true),
                Work::Finish(job) => (job, false),
                Work::Block(id) => {
                    let (cursor, previous, mark) = blocks.last_mut().expect("active block");
                    if let Some(child) = *previous {
                        statements.push(self.stmt(child));
                    }
                    if let Some(child) = Iterator::next(cursor) {
                        *previous = Some(child);
                        todo.push(Work::Block(id));
                        todo.push(Work::Enter(Job(child, Need::Stmt)));
                    } else {
                        let list = self.list(&statements[*mark..]);
                        statements.truncate(*mark);
                        blocks.pop();
                        let row =
                            self.push_stmt(StmtView::Block { statements: list }, tree.span(id));
                        self.rows.insert(Job(id, Need::Stmt), row.to_u32());
                    }
                    continue;
                },
            };
            let Job(id, need) = job;
            if entering {
                if self.rows.get(job).is_some() {
                    continue;
                }
                match need {
                    Need::Expr | Need::Type => self.expression_deps(id, need, &mut deps),
                    Need::Stmt => {
                        let view = tree.node(id);
                        if let V::File { items } | V::Block { items } = view {
                            blocks.push((tree.list(items), None, statements.len()));
                            todo.push(Work::Block(id));
                            continue;
                        }
                        self.statement_deps(id, view, &mut deps);
                    },
                    Need::Decl | Need::Proc | Need::Aggregate => {
                        self.declaration_deps(id, need, &mut deps)
                    },
                    Need::Directive | Need::Using => self.directive_deps(id, need, &mut deps),
                }
                if !deps.is_empty() {
                    todo.push(Work::Finish(job));
                    while let Some(dep) = deps.pop() {
                        todo.push(Work::Enter(dep));
                    }
                    continue;
                }
            }
            let span = self.tree.span(id);
            let raw = match need {
                Need::Expr => {
                    let view = self.expression_view(id);
                    self.push_expr(view, span).to_u32()
                },
                Need::Stmt => self.statement(id, span).to_u32(),
                Need::Type => {
                    let view = self.type_view(id);
                    self.push_type(view, span).to_u32()
                },
                Need::Decl => {
                    optional::pack(self.declaration(id).map(|decl| self.data.decls.push(decl)))
                },
                Need::Proc => {
                    let proc = self.procedure(id);
                    self.data.procs.push(proc).to_u32()
                },
                Need::Aggregate => {
                    let aggregate = self.aggregate_view(id);
                    self.data.aggregates.push(aggregate).to_u32()
                },
                Need::Directive => {
                    let directive = self.directive_view(id);
                    self.data.directives.push(directive).to_u32()
                },
                Need::Using => {
                    let using = self.using_view(id);
                    self.data.using.push(using).to_u32()
                },
            };
            self.rows.insert(job, raw);
        }
    }

    fn get(&self, id: NodeId, need: Need) -> u32 {
        self.rows.get(Job(id, need)).expect("completed dependency")
    }

    pub fn push_type(&mut self, view: TypeExprView, span: TextRange) -> LocalTypeId {
        let id = self
            .data
            .types
            .push(TypeExprNode::encode(view, &mut self.data.extra));
        self.data.type_spans.push(span);
        id
    }
    pub fn expr(&self, id: NodeId) -> LocalExprId {
        LocalExprId::from_u32(self.get(id, Need::Expr))
    }
    pub fn stmt(&self, id: NodeId) -> LocalStmtId {
        LocalStmtId::from_u32(self.get(id, Need::Stmt))
    }
    pub fn ty(&self, id: NodeId) -> LocalTypeId {
        LocalTypeId::from_u32(self.get(id, Need::Type))
    }
    pub fn decl(&self, id: NodeId) -> Option<LocalDeclId> {
        let row = self.rows.get(Job(id, Need::Decl))?;
        optional::unpack(row)
    }
    pub fn proc(&self, id: NodeId) -> LocalProcId {
        LocalProcId::from_u32(self.get(id, Need::Proc))
    }
    pub fn aggregate(&self, id: NodeId) -> LocalAggregateId {
        LocalAggregateId::from_u32(self.get(id, Need::Aggregate))
    }
    pub fn directive(&self, id: NodeId) -> LocalDirectiveId {
        LocalDirectiveId::from_u32(self.get(id, Need::Directive))
    }
    pub fn using(&self, id: NodeId) -> LocalUsingId {
        LocalUsingId::from_u32(self.get(id, Need::Using))
    }

    pub fn list<T: ExtraRecord>(&mut self, values: &[T]) -> List<T> {
        List(self.data.extra.push_list(values))
    }
    pub fn expressions(&mut self, values: Nodes) -> List<LocalExprId> {
        let values: SmallVec<[_; 4]> = self.tree.list(values).map(|id| self.expr(id)).collect();
        self.list(&values)
    }
    pub fn push_expr(&mut self, view: ExprView, span: TextRange) -> LocalExprId {
        let row = ExprNode::lower(
            view,
            &self.data.exprs,
            &self.data.stmts,
            &mut self.data.extra,
        );
        let id = self.data.exprs.push(row);
        self.data.expr_spans.push(span);
        id
    }
    pub fn push_stmt(&mut self, view: StmtView, span: TextRange) -> LocalStmtId {
        let id = self
            .data
            .stmts
            .push(StmtNode::encode(view, &mut self.data.extra));
        self.data.stmt_spans.push(span);
        id
    }
    pub fn name(&self, id: NodeId) -> Option<Name> {
        self.source.node_name(self.tree, id)
    }
    pub fn head(&self, id: NodeId) -> K {
        self.source
            .token(self.tree, id)
            .map_or(K::Invalid, |id| self.source.input.tokens.kind(id))
    }
    pub fn anchor(&self, id: NodeId) -> SyntaxAnchor {
        self.source.anchor(self.tree, id)
    }
    pub fn directive_at(&mut self, id: NodeId, position: DirectivePosition) -> LocalDirectiveId {
        let directive = self.directive(id);
        let row = &mut self.data.directives[directive];
        row.position = Some(match row.position {
            Some(previous) if previous != position => DirectivePosition::Both,
            _ => position,
        });
        directive
    }
    pub fn continuation(&self, id: NodeId) -> SyntaxAnchor {
        range_anchor(self.tree.span(id))
    }
    pub fn add_list(&self, out: &mut Deps, nodes: Nodes, need: Need) {
        out.extend(self.tree.list(nodes).map(|id| Job(id, need)));
    }
}
