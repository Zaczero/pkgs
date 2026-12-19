use super::*;

pub(super) fn verify_compile_time_op(
    function: &Function,
    instruction: &Instruction,
    op: &CompileTimeOp,
    errors: &mut Vec<VerifyError>,
) {
    match op {
        CompileTimeOp::RuntimeService { witness, arguments } => {
            for (values, types, label) in [
                (
                    arguments.as_slice(),
                    witness.signature().parameters.as_slice(),
                    "runtime-service argument",
                ),
                (
                    instruction.results.as_slice(),
                    witness.signature().returns.as_slice(),
                    "runtime-service result",
                ),
            ] {
                if values.len() != types.len() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::CountMismatch {
                            location: VerifyLocation::Instruction(instruction.id),
                            label,
                            expected: types.len(),
                            actual: values.len(),
                        },
                    ));
                }
                for (value, expected) in values.iter().zip(types) {
                    check_value(function, *value, errors, label);
                    let actual = function.values.get(value.0 as usize).map(|value| value.ty);
                    if actual != Some(*expected) {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::TypeMismatch {
                                location: VerifyLocation::Instruction(instruction.id),
                                label,
                                expected: Some(*expected),
                                actual,
                            },
                        ));
                    }
                }
            }
        },
        CompileTimeOp::CompilerCurrentWorkspace
        | CompileTimeOp::CompilerWaitForMessage
        | CompileTimeOp::CompilerArgCount
        | CompileTimeOp::CompilerGetTopLevelCommandLine
        | CompileTimeOp::CompilerGetCommandLineArguments
        | CompileTimeOp::CompilerGetSourceFiles
        | CompileTimeOp::CompilerGetBasePath
        | CompileTimeOp::CompilerGetHostBuildOptions => {},
        CompileTimeOp::CompilerCreateWorkspace { name } => {
            check_value(function, *name, errors, "compiler_create_workspace name");
        },
        CompileTimeOp::CompilerDestroyWorkspace { workspace } => {
            check_value(
                function,
                *workspace,
                errors,
                "compiler_destroy_workspace workspace",
            );
        },
        CompileTimeOp::CompilerArg { index } => {
            check_value(function, *index, errors, "compiler_arg index");
        },
        CompileTimeOp::CompilerGetVersionInfo { out_info } => {
            check_place(
                function,
                *out_info,
                errors,
                "compiler_get_version_info output",
            );
        },
        CompileTimeOp::CompilerGetBuildOptions { workspace } => {
            check_value(function, *workspace, errors, "get_build_options workspace");
        },
        CompileTimeOp::CompilerGetTypeTable { workspace, current } => {
            check_value(function, *workspace, errors, "get_type_table workspace");
            if !function.constants.contains(current) {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::UnregisteredConstant {
                        instruction: instruction.id,
                        constant: *current,
                    },
                ));
            }
        },
        CompileTimeOp::CompilerSetBuildOptions {
            options, workspace, ..
        } => {
            check_value(function, *options, errors, "set_build_options options");
            check_value(function, *workspace, errors, "set_build_options workspace");
        },
        CompileTimeOp::CompilerRejectInput { reason, value } => {
            check_value(function, *reason, errors, "compiler_reject_input reason");
            check_value(function, *value, errors, "compiler_reject_input value");
        },
        CompileTimeOp::AssertionFailed { message } => {
            check_value(function, *message, errors, "assertion message")
        },
        CompileTimeOp::CompilerReport {
            message,
            location,
            mode,
        } => {
            check_value(function, *message, errors, "compiler_report message");
            check_value(function, *location, errors, "compiler_report location");
            check_value(function, *mode, errors, "compiler_report mode");
        },
        CompileTimeOp::CompilerAddBuildString {
            source,
            workspace,
            target,
            ..
        } => {
            check_value(function, *source, errors, "add_build_string source");
            check_value(function, *workspace, errors, "add_build_string workspace");
            check_value(function, *target, errors, "add_build_string target");
        },
        CompileTimeOp::CompilerRemapImport {
            workspace,
            importer,
            name,
            replacement,
        } => {
            check_value(function, *workspace, errors, "remap_import workspace");
            check_value(function, *importer, errors, "remap_import importer");
            check_value(function, *name, errors, "remap_import name");
            check_value(function, *replacement, errors, "remap_import replacement");
        },
        CompileTimeOp::CompilerProvideImport {
            workspace,
            message,
            kind,
            payload,
        } => {
            check_value(function, *workspace, errors, "provide_import workspace");
            check_value(function, *message, errors, "provide_import message");
            check_value(function, *kind, errors, "provide_import kind");
            check_value(function, *payload, errors, "provide_import payload");
        },
        CompileTimeOp::CompilerAddBuildFile { path, workspace } => {
            check_value(function, *path, errors, "add_build_file path");
            check_value(function, *workspace, errors, "add_build_file workspace");
        },
        CompileTimeOp::CompilerAddLibrarySearchDirectory { path, workspace } => {
            check_value(
                function,
                *path,
                errors,
                "compiler_add_library_search_directory path",
            );
            check_value(
                function,
                *workspace,
                errors,
                "compiler_add_library_search_directory workspace",
            );
        },
        CompileTimeOp::CompilerAddDataSegment { name, flags } => {
            check_value(function, *name, errors, "add_data_segment name");
            check_value(function, *flags, errors, "add_data_segment flags");
        },
        CompileTimeOp::CompilerAddGlobalData {
            bytes,
            flags,
            segment,
        } => {
            check_value(function, *bytes, errors, "add_global_data bytes");
            check_value(function, *flags, errors, "add_global_data flags");
            check_value(function, *segment, errors, "add_global_data segment");
        },
        CompileTimeOp::CompilerSetCheckMode {
            workspace,
            name,
            mode,
            imported,
        } => {
            check_value(
                function,
                *workspace,
                errors,
                "compiler_set_check_mode workspace",
            );
            check_value(function, *name, errors, "compiler_set_check_mode name");
            check_value(function, *mode, errors, "compiler_set_check_mode mode");
            check_value(
                function,
                *imported,
                errors,
                "compiler_set_check_mode imported",
            );
        },
        CompileTimeOp::CompilerGetCheckMode {
            workspace,
            name,
            imported,
        } => {
            check_value(
                function,
                *workspace,
                errors,
                "compiler_get_check_mode workspace",
            );
            check_value(function, *name, errors, "compiler_get_check_mode name");
            check_value(
                function,
                *imported,
                errors,
                "compiler_get_check_mode imported",
            );
        },
        CompileTimeOp::CompilerSetWorkspaceStatus { status, workspace } => {
            check_value(
                function,
                *status,
                errors,
                "compiler_set_workspace_status status",
            );
            check_value(
                function,
                *workspace,
                errors,
                "compiler_set_workspace_status workspace",
            );
        },
        CompileTimeOp::CompilerBeginIntercept { workspace, flags } => {
            check_value(
                function,
                *workspace,
                errors,
                "compiler_begin_intercept workspace",
            );
            check_value(function, *flags, errors, "compiler_begin_intercept flags");
        },
        CompileTimeOp::CompilerEndIntercept { workspace } => {
            check_value(
                function,
                *workspace,
                errors,
                "compiler_end_intercept workspace",
            );
        },
        CompileTimeOp::CompilerCustomLinkComplete {
            workspace,
            exit_code,
        } => {
            check_value(function, *workspace, errors, "custom link workspace");
            check_value(function, *exit_code, errors, "custom link exit code");
        },
        CompileTimeOp::CompilerModifyProcedure { workspace, body } => {
            check_value(function, *workspace, errors, "compiler_modify_procedure w");
            check_value(function, *body, errors, "compiler_modify_procedure body");
        },
        CompileTimeOp::CompilerGetCode { root, scope } => {
            check_value(function, *root, errors, "compiler_get_code root");
            check_value(function, *scope, errors, "compiler_get_code scope");
        },
        CompileTimeOp::CompilerGetNodes { code } => {
            check_value(function, *code, errors, "compiler_get_nodes code");
        },
        CompileTimeOp::CompilerCodeToString { code } => {
            check_value(function, *code, errors, "code_to_string code");
        },
        CompileTimeOp::CompilerCodeNodeLocation { node } => {
            check_value(function, *node, errors, "code_node location node");
        },
        CompileTimeOp::CompilerCodeNodeCast { node, .. } => {
            check_value(function, *node, errors, "code_node cast node");
        },
        CompileTimeOp::CompilerCodeArgumentExpression { argument } => {
            check_value(
                function,
                *argument,
                errors,
                "code_argument.expression argument",
            );
        },
        CompileTimeOp::CompilerCodeArgumentName { argument } => {
            check_value(function, *argument, errors, "code_argument.name argument");
        },
        CompileTimeOp::CompilerCodeDeclarationNotes { node } => {
            check_value(function, *node, errors, "code_declaration.notes node");
        },
        CompileTimeOp::CompilerCodeNoteText { note } => {
            check_value(function, *note, errors, "code_note.text note");
        },
    }
    expect_results(function, instruction, op.result_count(), errors);
}
