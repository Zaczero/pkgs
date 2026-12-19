//! Compiler-API calls on the job's workspaces.

use jai_jir::{CompileTimeOp, ValueId};

use super::ops::Op;
use super::{Decoder, instruction_name};
use crate::machine::Fault;
use crate::machine::workspace::{Operand, WorkspaceOp};

impl Decoder<'_, '_, '_> {
    /// A compiler-API call, or the fault of one this machine does not make.
    pub(super) fn workspace(
        &mut self,
        instruction: &jai_jir::Instruction,
        operation: &CompileTimeOp,
    ) -> Result<Op, Fault> {
        let (op, values, place) = match operation {
            CompileTimeOp::CompilerCreateWorkspace { name } => {
                (WorkspaceOp::Create, vec![*name], None)
            },
            CompileTimeOp::CompilerDestroyWorkspace { workspace } => {
                (WorkspaceOp::Destroy, vec![*workspace], None)
            },
            CompileTimeOp::CompilerCurrentWorkspace => (WorkspaceOp::Current, Vec::new(), None),
            CompileTimeOp::CompilerWaitForMessage => {
                (WorkspaceOp::WaitForMessage, Vec::new(), None)
            },
            CompileTimeOp::CompilerArgCount => (WorkspaceOp::ArgCount, Vec::new(), None),
            CompileTimeOp::CompilerArg { index } => (WorkspaceOp::Arg, vec![*index], None),
            CompileTimeOp::CompilerGetCommandLineArguments => {
                (WorkspaceOp::CommandLine, Vec::new(), None)
            },
            CompileTimeOp::CompilerGetTopLevelCommandLine => {
                (WorkspaceOp::TopLevelCommandLine, Vec::new(), None)
            },
            CompileTimeOp::CompilerGetSourceFiles => (WorkspaceOp::SourceFiles, Vec::new(), None),
            CompileTimeOp::CompilerGetBasePath => (WorkspaceOp::BasePath, Vec::new(), None),
            CompileTimeOp::CompilerGetVersionInfo { out_info } => {
                (WorkspaceOp::VersionInfo, Vec::new(), Some(*out_info))
            },
            CompileTimeOp::CompilerGetBuildOptions { workspace } => {
                (WorkspaceOp::BuildOptions, vec![*workspace], None)
            },
            CompileTimeOp::CompilerGetTypeTable { workspace, current } => {
                (WorkspaceOp::TypeTable(*current), vec![*workspace], None)
            },
            CompileTimeOp::CompilerGetHostBuildOptions => {
                (WorkspaceOp::HostBuildOptions, Vec::new(), None)
            },
            CompileTimeOp::CompilerSetBuildOptions {
                options,
                workspace,
                during_compile,
            } => (
                WorkspaceOp::SetBuildOptions {
                    during_compile: *during_compile,
                },
                vec![*options, *workspace],
                None,
            ),
            CompileTimeOp::CompilerModifyProcedure { workspace, body } => {
                (WorkspaceOp::ModifyProcedure, vec![*workspace, *body], None)
            },
            CompileTimeOp::CompilerRejectInput { reason, value } => {
                (WorkspaceOp::RejectInput, vec![*reason, *value], None)
            },
            CompileTimeOp::AssertionFailed { message } => {
                (WorkspaceOp::AssertionFailed, vec![*message], None)
            },
            CompileTimeOp::CompilerReport {
                message,
                location,
                mode,
            } => (WorkspaceOp::Report, vec![*message, *location, *mode], None),
            CompileTimeOp::CompilerAddBuildString {
                source,
                workspace,
                target,
                origin,
            } => {
                let op = match origin {
                    Some(origin) => WorkspaceOp::AddBuildString(origin.as_ref().clone()),
                    None => WorkspaceOp::AddBuildStringFromCall,
                };
                (op, vec![*source, *workspace, *target], None)
            },
            CompileTimeOp::CompilerRemapImport {
                workspace,
                importer,
                name,
                replacement,
            } => (
                WorkspaceOp::RemapImport,
                vec![*workspace, *importer, *name, *replacement],
                None,
            ),
            CompileTimeOp::CompilerProvideImport {
                workspace,
                message,
                kind,
                payload,
            } => (
                WorkspaceOp::ProvideImport(
                    self.function
                        .instruction_metadata(instruction.id)
                        .diagnostic_source(),
                ),
                vec![*workspace, *message, *kind, *payload],
                None,
            ),
            CompileTimeOp::CompilerAddBuildFile { path, workspace } => {
                (WorkspaceOp::AddBuildFile, vec![*path, *workspace], None)
            },
            CompileTimeOp::CompilerAddLibrarySearchDirectory { path, workspace } => (
                WorkspaceOp::AddLibrarySearchDirectory,
                vec![*path, *workspace],
                None,
            ),
            CompileTimeOp::CompilerSetCheckMode {
                workspace,
                name,
                mode,
                imported,
            } => (
                WorkspaceOp::SetCheckMode,
                vec![*workspace, *name, *mode, *imported],
                None,
            ),
            CompileTimeOp::CompilerGetCheckMode {
                workspace,
                name,
                imported,
            } => (
                WorkspaceOp::GetCheckMode,
                vec![*workspace, *name, *imported],
                None,
            ),
            CompileTimeOp::CompilerSetWorkspaceStatus { status, workspace } => {
                (WorkspaceOp::SetStatus, vec![*status, *workspace], None)
            },
            CompileTimeOp::CompilerAddDataSegment { name, flags } => {
                (WorkspaceOp::AddDataSegment, vec![*name, *flags], None)
            },
            CompileTimeOp::CompilerAddGlobalData {
                bytes,
                flags,
                segment,
            } => (
                WorkspaceOp::AddGlobalData,
                vec![*bytes, *flags, *segment],
                None,
            ),
            CompileTimeOp::CompilerBeginIntercept { workspace, flags } => {
                (WorkspaceOp::BeginIntercept, vec![*workspace, *flags], None)
            },
            CompileTimeOp::CompilerEndIntercept { workspace } => {
                (WorkspaceOp::EndIntercept, vec![*workspace], None)
            },
            CompileTimeOp::CompilerCustomLinkComplete {
                workspace,
                exit_code,
            } => (
                WorkspaceOp::CustomLinkComplete,
                vec![*workspace, *exit_code],
                None,
            ),
            _ => {
                return Ok(Op::Unsupported {
                    what: instruction_name(&instruction.kind),
                });
            },
        };
        let operand = |this: &mut Self, value: ValueId| -> Result<Operand, Fault> {
            let (slot, kind) = this.slot(value)?;
            Ok((slot, this.function.values[value.0 as usize].ty, kind.size()))
        };
        let operands = values
            .into_iter()
            .map(|value| operand(self, value))
            .collect::<Result<Vec<_>, _>>()?;
        let results = instruction
            .results
            .iter()
            .map(|value| operand(self, *value))
            .collect::<Result<Vec<_>, _>>()?;
        let byte_view = |ty| match super::resolved(self.image, ty) {
            Some(jai_semantic_model::Type::ArrayView { element }) => matches!(
                super::resolved(self.image, *element),
                Some(jai_semantic_model::Type::Primitive(
                    jai_semantic_model::PrimitiveType::U8
                ))
            ),
            _ => false,
        };
        match op {
            WorkspaceOp::ModifyProcedure => {
                use jai_semantic_model::{PrimitiveType, Type};
                let body_type = match super::resolved(self.image, operands[1].1) {
                    Some(Type::Pointer {
                        pointee,
                        typed: true,
                    }) => super::resolved(self.image, *pointee),
                    _ => None,
                };
                let canonical_body = matches!(body_type, Some(Type::Aggregate { definition, .. })
                    if self.image.semantic.and_then(|image| image.get_aggregate(*definition)).or_else(|| self.image.aggregates.get(*definition).map(AsRef::as_ref)).is_some_and(|aggregate|
                        aggregate.code_node_kind == Some(jai_codetree::CodeNodeKind::ProcedureBody)));
                let workspace = super::resolved(self.image, operands[0].1);
                if !canonical_body
                    || !matches!(
                        workspace,
                        Some(Type::Primitive(PrimitiveType::S64 | PrimitiveType::S32))
                    )
                {
                    return Err(Fault::compiler_input(
                        "compiler_modify_procedure requires a Workspace and a *Code_Procedure_Body",
                    ));
                }
            },
            WorkspaceOp::AddGlobalData => {
                if operands.len() != 3
                    || results.len() != 1
                    || !byte_view(operands[0].1)
                    || !byte_view(results[0].1)
                    || !matches!(
                        super::resolved(self.image, operands[2].1),
                        Some(jai_semantic_model::Type::Pointer { .. })
                    )
                {
                    return Err(Fault::new(
                        "add_global_data requires a byte view, flags, nullable segment pointer, and byte-view result",
                    ));
                }
            },
            WorkspaceOp::AddDataSegment
                if (operands.len() != 2
                    || results.len() != 2
                    || !matches!(
                        super::resolved(self.image, operands[0].1),
                        Some(jai_semantic_model::Type::Primitive(
                            jai_semantic_model::PrimitiveType::String
                        ))
                    )
                    || !matches!(
                        super::resolved(self.image, results[0].1),
                        Some(jai_semantic_model::Type::Pointer { .. })
                    )
                    || !matches!(
                        super::resolved(self.image, results[1].1),
                        Some(jai_semantic_model::Type::Primitive(
                            jai_semantic_model::PrimitiveType::Bool
                        ))
                    )) =>
            {
                return Err(Fault::new(
                    "add_data_segment requires name/flags operands and pointer/bool results",
                ));
            },
            _ => {},
        }
        let place = match place {
            Some(place) => {
                let ty = self.place_type(place)?;
                let size = self.size_of(ty)? as u32;
                Some((self.place_recipe(place)?, ty, size))
            },
            None => None,
        };
        Ok(Op::Workspace {
            source: self.function.instruction_metadata(instruction.id).source,
            op,
            operands,
            place,
            results,
        })
    }
}
