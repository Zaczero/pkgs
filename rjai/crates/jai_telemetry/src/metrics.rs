//! Compiler phases and the counters recorded against them, with their stable wire names.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    SourceClosure,
    Parse,
    Hir,
    Semantic,
    Imports,
    Template,
    Ctfe,
    Jir,
    NativeCodegen,
    Complete,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SourceClosure => "source_closure",
            Self::Parse => "parse",
            Self::Hir => "hir",
            Self::Semantic => "semantic",
            Self::Imports => "imports",
            Self::Template => "template",
            Self::Ctfe => "ctfe",
            Self::Jir => "jir",
            Self::NativeCodegen => "native_codegen",
            Self::Complete => "complete",
        }
    }
}

impl serde::Serialize for Phase {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str((*self).as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Metric {
    SourceFiles,
    SourceBytes,
    SourceVisits,
    Tokens,
    SyntaxNodes,
    HirDeclarations,
    HirExpressions,
    HirStatements,
    HirScopes,
    SemanticWorklistItems,
    SemanticWorklistRetries,
    SemanticPasses,
    SemanticRechecks,
    SemanticQuiescence,
    NamespaceImports,
    AggregateNamespaceImports,
    NamespaceMutations,
    TemplateDiscarded,
    CloneElements,
    CloneBytes,
    CtfeJobs,
    CtfeVmInstructions,
    CtfeEffects,
    CtfeMessages,
    CtfeBytes,
    CtfeSegments,
    CtfePublications,
    JirFunctions,
    JirInstructions,
    JirBytes,
    LlvmFunctions,
    LlvmBytes,
    Subprocesses,
    SubprocessInputBytes,
    SubprocessOutputBytes,
    PhaseAllocatedBytes,
    PhaseLiveBytes,
    PhasePeakBytes,
}

impl Metric {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SourceFiles => "source_files",
            Self::SourceBytes => "source_bytes",
            Self::SourceVisits => "source_visits",
            Self::Tokens => "tokens",
            Self::SyntaxNodes => "syntax_nodes",
            Self::HirDeclarations => "hir_declarations",
            Self::HirExpressions => "hir_expressions",
            Self::HirStatements => "hir_statements",
            Self::HirScopes => "hir_scopes",
            Self::SemanticWorklistItems => "semantic_worklist_items",
            Self::SemanticWorklistRetries => "semantic_worklist_retries",
            Self::SemanticPasses => "semantic_passes",
            Self::SemanticRechecks => "semantic_rechecks",
            Self::SemanticQuiescence => "semantic_quiescence",
            Self::NamespaceImports => "namespace_imports",
            Self::AggregateNamespaceImports => "aggregate_namespace_imports",
            Self::NamespaceMutations => "namespace_mutations",
            Self::TemplateDiscarded => "template_discarded",
            Self::CloneElements => "clone_elements",
            Self::CloneBytes => "clone_bytes",
            Self::CtfeJobs => "ctfe_jobs",
            Self::CtfeVmInstructions => "ctfe_vm_instructions",
            Self::CtfeEffects => "ctfe_effects",
            Self::CtfeMessages => "ctfe_messages",
            Self::CtfeBytes => "ctfe_bytes",
            Self::CtfeSegments => "ctfe_segments",
            Self::CtfePublications => "ctfe_publications",
            Self::JirFunctions => "jir_functions",
            Self::JirInstructions => "jir_instructions",
            Self::JirBytes => "jir_bytes",
            Self::LlvmFunctions => "llvm_functions",
            Self::LlvmBytes => "llvm_bytes",
            Self::Subprocesses => "subprocesses",
            Self::SubprocessInputBytes => "subprocess_input_bytes",
            Self::SubprocessOutputBytes => "subprocess_output_bytes",
            Self::PhaseAllocatedBytes => "phase_allocated_bytes",
            Self::PhaseLiveBytes => "phase_live_bytes",
            Self::PhasePeakBytes => "phase_peak_bytes",
        }
    }
}

impl serde::Serialize for Metric {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str((*self).as_str())
    }
}
