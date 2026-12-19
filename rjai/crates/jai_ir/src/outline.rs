//! The file's source-order lexical declarations and mandatory demands. This
//! walk visits file-scope conditional branches, never a procedure body.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use jai_base::TextRange;
use jai_core::{IndexVec, SymId, SymMultiMap, define_index};

use crate::{ConditionalBranch, LocalDeclId, SyntaxAnchor};

define_index!(pub struct BranchId, unordered);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScopeVisibility {
    #[default]
    Export,
    Module,
    File,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeclKind {
    Proc,
    Struct,
    Union,
    Enum,
    Const,
    Global,
    Alias,
}

/// The least work needed to execute an expression splice. Checking the
/// initializer already requires the annotation, not vice versa.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpliceDemand {
    Header,
    Value,
}

#[derive(Debug)]
pub struct DeclOutline {
    /// Owned by the unguarded module parameter block, not by each instance.
    pub common: bool,
    pub name: SymId,
    pub(super) discard: bool,
    pub visibility: ScopeVisibility,
    pub kind: DeclKind,
    pub runtime_support: bool,
    pub no_reset: bool,
    pub splice: Option<SpliceDemand>,
    /// A library explicitly requested even without a reachable foreign symbol.
    pub link_always: bool,
    pub(super) notes: Option<Arc<[TextRange]>>,
    pub syntax: SyntaxAnchor,
    /// Target in the parser-owned declaration group (zero for a single binding).
    pub target: u32,
    pub span: TextRange,
    pub branch: Option<BranchId>,
}

impl DeclOutline {
    /// A promoted `using _ :: #import` has a definition for its using edge,
    /// but no source name that a lookup could resolve.
    pub fn published_name(&self) -> Option<SymId> {
        (!self.discard).then_some(self.name)
    }

    /// A declaration group's authored note spans, in source order.
    pub fn notes(&self) -> &[TextRange] {
        self.notes.as_deref().unwrap_or(&[])
    }
}

/// A statement without a file-level effect. Its guard decides whether it
/// is an error; its operands are never checked or executed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileStatement {
    RuntimeIf,
    Assignment,
    Call,
    Block,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MandatoryKind {
    InvalidFileStatement(FileStatement),
    Run(ResultUse),
    HostRun(ResultUse),
    /// A rejected run has only the offending modifier's span and no effects.
    InvalidRunModifier,
    /// A direct bare import in a file-level `#run,host` block.
    HostImport,
    Assert,
    ContextContribution,
    ProgramExport,
    Poke,
    Placeholder,
    Load,
    Import,
    /// A nested operand cannot supply a module alias or a bare import view.
    InvalidImport,
    InvalidImportBinding,
    InvalidImportArity,
    ExcessType,
    /// A discarded target still consuming a result or an expression splice.
    Discard(u32),
    ModuleParameters,
    CompileConditional,
    Insert,
    Using,
}

impl MandatoryKind {
    pub fn run_use(self) -> Option<ResultUse> {
        match self {
            Self::Run(usage) | Self::HostRun(usage) => Some(usage),
            _ => None,
        }
    }
}

/// How a file effect relates to the bindings sharing its syntax anchor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootBinding {
    Standalone,
    /// A discarded import still loads the module but opens no view.
    Discard,
    /// One initializer shared by every target, e.g. two aliases of one import.
    Shared,
    /// A declaration modifier applying to every binding.
    Group,
    /// A modifier requiring exactly one declaration (e.g. a literal export name).
    Single,
    /// One target ordinal, not an index into a filtered list of declared names.
    Target(u32),
}

/// Authored consumption, independent of how many results CTFE publishes.
/// A bare statement binds zero slots. `_` contributes a slot like any name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ResultUse {
    Prefix(u32),
    Discard,
    /// A query's immediate operand has no authored result binding.
    Inspect,
}

impl ResultUse {
    pub fn group(count: usize) -> Self {
        // The binding list itself is stored in the u32 syntax arena.
        Self::Prefix(u32::try_from(count).expect("binding list length"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MandatoryRoot {
    /// Owned by the unguarded module parameter block, not by each instance.
    pub common: bool,
    pub kind: MandatoryKind,
    pub binding: RootBinding,
    pub syntax: SyntaxAnchor,
    /// Exact directive/`using` token, not just the owning declaration.
    pub token: usize,
    pub span: TextRange,
    pub visibility: ScopeVisibility,
    pub branch: Option<BranchId>,
}

#[derive(Clone, Copy, Debug)]
pub struct OutlineBranch {
    /// Owned by the unguarded module parameter block, not by each instance.
    pub common: bool,
    pub conditional: SyntaxAnchor,
    pub when: ConditionalBranch,
    pub parent: Option<BranchId>,
}

#[derive(Default)]
pub struct TopLevelOutline {
    pub(super) decls: IndexVec<LocalDeclId, DeclOutline>,
    pub(super) roots: Vec<MandatoryRoot>,
    pub(super) branches: IndexVec<BranchId, OutlineBranch>,
    pub(super) branch_ranges: IndexVec<BranchId, Range<usize>>,
    names: OnceLock<SymMultiMap<LocalDeclId>>,
}

impl TopLevelOutline {
    pub fn declarations(
        &self,
    ) -> impl ExactSizeIterator<Item = (LocalDeclId, &DeclOutline)> + DoubleEndedIterator {
        self.decls.iter_enumerated()
    }

    pub fn declaration(&self, id: LocalDeclId) -> Option<&DeclOutline> {
        self.decls.get(id)
    }

    /// Structural candidates in source order. Caller must first establish that
    /// each candidate's branch is active and then apply namespace visibility.
    pub fn lookup(&self, name: SymId) -> &[LocalDeclId] {
        self.names
            .get_or_init(|| {
                let mut names = SymMultiMap::default();
                for (id, row) in self.declarations() {
                    if let Some(name) = row.published_name() {
                        names.push(name, id);
                    }
                }
                names
            })
            .get(name)
    }

    /// Source-ordered, including guarded roots. Do not admit effects for a
    /// guarded root until its entire branch ancestry has been selected.
    pub fn roots(&self) -> &[MandatoryRoot] {
        &self.roots
    }

    pub fn branch(&self, id: BranchId) -> Option<OutlineBranch> {
        self.branches.get(id).copied()
    }

    /// In source order, so an explicit `#through` chain can be admitted in order.
    pub fn branches(&self) -> impl Iterator<Item = (BranchId, &OutlineBranch)> {
        self.branches.iter_enumerated()
    }

    /// Authored declarations within this branch (including nested branches),
    /// in source order. Visibility and active guards still belong to admission.
    pub fn branch_declarations(&self, id: BranchId) -> Option<&[DeclOutline]> {
        self.decls
            .as_slice()
            .get(self.branch_ranges.get(id)?.clone())
    }

    pub(super) fn insert(&mut self, row: DeclOutline) {
        self.decls.push(row);
    }
}
