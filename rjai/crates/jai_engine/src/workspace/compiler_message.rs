//! Projection of workspace messages onto the VM's `CompilerMessageData` wire form.

use jai_comptime_protocol::CompilerCompletionError;

use crate::{
    TypecheckedCodeEntry, WorkspaceMessage, WorkspaceMessageKind, WorkspaceMessagePayload,
    WorkspacePhase, public_compilation_phase,
};

fn path_key_bytes(path: &str) -> Vec<u8> {
    jai_base::path_to_bytes(&jai_base::path_from_string(path))
}

fn path_identity_bytes(identity: &str) -> Vec<u8> {
    let Some(separator) = identity.rfind('@') else {
        return identity.as_bytes().to_vec();
    };
    let mut bytes = path_key_bytes(&identity[..separator]);
    bytes.extend_from_slice(&identity.as_bytes()[separator..]);
    bytes
}

/// Map a workspace message onto the VM's Compiler workspace service form.
///
/// Shared by the engine's prepared-message and cursor observations so
/// selection and revalidation use the same phase, kind, and payload.
pub fn compiler_message_data(
    message: WorkspaceMessage,
    workspace_phase: WorkspacePhase,
    workspace: i64,
) -> Result<jai_comptime_protocol::CompilerMessageData, String> {
    let message_kind = message.kind();
    let message_text = message.text();
    let message_payload = message.payload();
    let kind = match message_kind {
        WorkspaceMessageKind::Import => jai_comptime_protocol::CompilerMessageKind::Import,
        WorkspaceMessageKind::File => jai_comptime_protocol::CompilerMessageKind::File,
        WorkspaceMessageKind::FailedImport => {
            jai_comptime_protocol::CompilerMessageKind::FailedImport
        },
        WorkspaceMessageKind::Typechecked => {
            jai_comptime_protocol::CompilerMessageKind::Typechecked
        },
        WorkspaceMessageKind::Phase => jai_comptime_protocol::CompilerMessageKind::Phase,
        WorkspaceMessageKind::DebugDump => jai_comptime_protocol::CompilerMessageKind::DebugDump,
        WorkspaceMessageKind::Error => jai_comptime_protocol::CompilerMessageKind::Error,
        WorkspaceMessageKind::Complete => jai_comptime_protocol::CompilerMessageKind::Complete,
        // Report modes remain in the private observation journal.
        WorkspaceMessageKind::Report(_) => {
            return Err("a compiler_report observation is not a public Compiler message".into());
        },
    };
    // Wire `phase` is the public Compilation_Phase discriminant metaprograms switch on.
    // PHASE messages stamp the *emit-time* phase from the payload (workspace may already
    // have advanced by delivery). Other kinds project the workspace phase at delivery.
    let phase = match &message_payload {
        WorkspaceMessagePayload::Phase { phase, .. } => public_compilation_phase(*phase).value(),
        _ => public_compilation_phase(workspace_phase).value(),
    };
    let location = match &message_payload {
        WorkspaceMessagePayload::FailedImport { location, .. }
        | WorkspaceMessagePayload::Error { location, .. }
        | WorkspaceMessagePayload::Report { location, .. } => {
            location.as_ref().map(
                |location| jai_comptime_protocol::CompilerMessageLocationData {
                    fully_pathed_filename: location.fully_pathed_filename.clone(),
                    line_number: location.line_number,
                    character_number: location.character_number,
                },
            )
        },
        _ => None,
    };
    let mut payload = jai_comptime_protocol::CompilerMessagePayload::default();
    match message_payload {
        WorkspaceMessagePayload::Import {
            module_name,
            module_type,
            fully_pathed_filename,
            resolved_identity,
        } => {
            payload.module_name = module_name.into_bytes();
            payload.module_type = Some(module_type);
            payload.fully_pathed_filename = path_key_bytes(&fully_pathed_filename);
            payload.resolved_identity = path_identity_bytes(&resolved_identity);
        },
        WorkspaceMessagePayload::File {
            fully_pathed_filename,
            source_identity,
            enclosing_import,
            from_a_string,
        } => {
            payload.fully_pathed_filename = path_key_bytes(&fully_pathed_filename);
            payload.source_identity = path_key_bytes(&source_identity);
            payload.enclosing_import = enclosing_import
                .map(|message| {
                    compiler_message_data(*message, workspace_phase, workspace).map(Box::new)
                })
                .transpose()?;
            payload.from_a_string = from_a_string;
        },
        WorkspaceMessagePayload::FailedImport {
            requested_name,
            diagnostic_code,
            ..
        } => {
            payload.requested_name = requested_name.into_bytes();
            payload.diagnostic_code = diagnostic_code.into_bytes();
        },
        WorkspaceMessagePayload::Typechecked {
            declarations,
            all,
            procedure_headers,
            code_tree,
            procedure_bodies,
            structs,
        } => {
            let map_entry =
                |entry: TypecheckedCodeEntry| jai_comptime_protocol::TypecheckedCodeEntryData {
                    name: entry.name.into_bytes(),
                    type_info_id: entry.type_info_id,
                    location: entry.location.map(|location| {
                        jai_comptime_protocol::TypecheckedProcedureHeaderLocation {
                            fully_pathed_filename: path_key_bytes(&location.fully_pathed_filename),
                            l0: location.l0,
                            c0: location.c0,
                            l1: location.l1,
                            c1: location.c1,
                        }
                    }),
                    notes: entry.notes.into_iter().map(String::into_bytes).collect(),
                    code_root: entry.code_root,
                };
            payload.declarations = declarations.into_iter().map(map_entry).collect();
            payload.all = all;
            payload.procedure_headers = procedure_headers
                .into_iter()
                .map(
                    |header| jai_comptime_protocol::TypecheckedProcedureHeaderData {
                        name: header.name.into_bytes(),
                        procedure_flags: header.procedure_flags.bits(),
                        type_info_id: header.type_info_id,
                        argument_count: header.argument_count,
                        notes: header.notes.into_iter().map(String::into_bytes).collect(),
                        code_root: header.code_root,
                        foreign_library: header.foreign_library.into_bytes(),
                        foreign_symbol: header.foreign_symbol.into_bytes(),
                        location: header.location.map(|location| {
                            jai_comptime_protocol::TypecheckedProcedureHeaderLocation {
                                fully_pathed_filename: path_key_bytes(
                                    &location.fully_pathed_filename,
                                ),
                                l0: location.l0,
                                c0: location.c0,
                                l1: location.l1,
                                c1: location.c1,
                            }
                        }),
                    },
                )
                .collect();
            payload.code_tree = code_tree
                .as_deref()
                .map(jai_comptime_protocol::TypecheckedCodeTreeData::from_graph)
                .transpose()?;
            payload.procedure_bodies = procedure_bodies.into_iter().map(map_entry).collect();
            payload.structs = structs.into_iter().map(map_entry).collect();
        },
        WorkspaceMessagePayload::Phase {
            executable_name,
            executable_write_failed,
            linker_exit_code,
            link,
            ..
        } => {
            payload.executable_name = executable_name;
            payload.executable_write_failed = executable_write_failed;
            payload.linker_exit_code = linker_exit_code;
            if let Some(link) = link {
                payload.compiler_generated_object_files = link.compiler_objects;
                payload.support_object_files = link.runtime_objects;
                payload.set_system_libraries(link.libraries);
                payload.user_libraries = link.archive_inputs;
            }
        },
        WorkspaceMessagePayload::DebugDump { dump_text, .. } => {
            // dump_text is also mirrored into message.text so Message_Debug_Dump materializes
            // under the existing VM field table without a jai_vm change.
            payload.source_identity = dump_text.into_bytes();
        },
        WorkspaceMessagePayload::Complete {
            error_code,
            executable_name,
            ..
        } => {
            payload.executable_name = executable_name;
            payload.error_code = Some(match error_code {
                CompilerCompletionError::None => CompilerCompletionError::None,
                CompilerCompletionError::CompilationFailed => {
                    CompilerCompletionError::CompilationFailed
                },
            });
        },
        WorkspaceMessagePayload::Error { .. } => {},
        WorkspaceMessagePayload::Report { .. } => {},
    }
    Ok(jai_comptime_protocol::CompilerMessageData {
        kind,
        phase,
        workspace,
        sequence: message.sequence,
        text: if message_kind == WorkspaceMessageKind::File {
            path_key_bytes(&message_text)
        } else {
            message_text.into_bytes()
        },
        location,
        payload,
    })
}
