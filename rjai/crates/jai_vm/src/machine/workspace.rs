//! Compiler-API operations on the job's workspace store.
//!
//! Each call acts on the store at once: the store records what the program
//! asked for (a build string, new options, an intercept) and the driver acts
//! on it after the job. A workspace is its public integer handle; 0 names the
//! current one.

use jai_engine::{BuildOptions, WorkspaceMessageLocation};
use jai_memory::Representation;
use jai_semantic_model::{PrimitiveType, Type, TypeId};

use super::decode::{Slot, resolved};
use super::marshal::{Answer, record};
use super::{
    ActivationIdentity, BuildOptionsUpdate, CompilerDataRequestHandle, DuringCompileBuildOptions,
    Fault, Image, Machine, Program, WorkspaceDataSegment, WorkspaceIdentity, WorkspaceOperation,
    WorkspaceReply, WorkspaceRequest, WorkspaceRequestIdentity,
};

#[derive(Clone, Debug)]
pub(super) enum WorkspaceOp {
    Create,
    Destroy,
    Current,
    ArgCount,
    Arg,
    CommandLine,
    TopLevelCommandLine,
    SourceFiles,
    BasePath,
    /// Writes the version numbers to its place and returns the text.
    VersionInfo,
    BuildOptions,
    TypeTable(jai_semantic_model::ConstId),
    HostBuildOptions,
    SetBuildOptions {
        during_compile: bool,
    },
    RejectInput,
    AssertionFailed,
    Report,
    AddBuildString(jai_base::SourceOrigin),
    AddBuildStringFromCall,
    RemapImport,
    ProvideImport(Option<jai_base::DiagnosticSourceSpan>),
    AddBuildFile,
    ModifyProcedure,
    AddLibrarySearchDirectory,
    AddDataSegment,
    AddGlobalData,
    SetCheckMode,
    GetCheckMode,
    SetStatus,
    WaitForMessage,
    BeginIntercept,
    EndIntercept,
    CustomLinkComplete,
}

impl WorkspaceOp {
    fn public_name(&self) -> &'static str {
        match self {
            Self::Create => "compiler_create_workspace",
            Self::Destroy => "compiler_destroy_workspace",
            Self::Current => "get_current_workspace",
            Self::ArgCount => "compiler_arg_count",
            Self::Arg => "compiler_arg",
            Self::CommandLine => "compiler_get_command_line_arguments",
            Self::TopLevelCommandLine => "compiler_get_top_level_command_line",
            Self::SourceFiles => "compiler_get_source_files",
            Self::BasePath => "compiler_get_base_path",
            Self::VersionInfo => "compiler_get_version_info",
            Self::BuildOptions => "get_build_options",
            Self::TypeTable(_) => "get_type_table",
            Self::HostBuildOptions => "get_host_build_options",
            Self::SetBuildOptions {
                during_compile: true,
            } => "set_build_options_dc",
            Self::SetBuildOptions {
                during_compile: false,
            } => "set_build_options",
            Self::RejectInput => "compiler_reject_input",
            Self::AssertionFailed => "assert",
            Self::Report => "compiler_report",
            Self::AddBuildString(_) | Self::AddBuildStringFromCall => "add_build_string",
            Self::RemapImport => "remap_import",
            Self::ProvideImport(_) => "provide_import",
            Self::AddBuildFile => "add_build_file",
            Self::ModifyProcedure => "compiler_modify_procedure",
            Self::AddLibrarySearchDirectory => "compiler_add_library_search_directory",
            Self::AddDataSegment => "compiler_add_data_segment",
            Self::AddGlobalData => "compiler_add_global_data",
            Self::SetCheckMode => "compiler_set_check_mode",
            Self::GetCheckMode => "compiler_get_check_mode",
            Self::SetStatus => "compiler_set_workspace_status",
            Self::WaitForMessage => "compiler_wait_for_message",
            Self::BeginIntercept => "compiler_begin_intercept",
            Self::EndIntercept => "compiler_end_intercept",
            Self::CustomLinkComplete => "compiler_custom_link_command_is_complete",
        }
    }
}

/// A value an operation reads or writes: its slot (or place address), type
/// and size.
pub(super) type Operand = (Slot, TypeId, u32);

pub(super) struct PreparedService {
    pub(super) operation: WorkspaceOperation,
    pub(super) publication: Option<WorkspaceOperation>,
    pub(super) reply: ServiceReply,
    pub(super) draft: Option<super::memory::CompilerDataDraft>,
}

pub(super) enum ServiceReply {
    Unit(&'static str),
    Workspace(&'static str),
    CheckMode,
    Count,
    Bytes,
    CommandLine,
    ByteLists,
    SourceFiles,
    BuildOptions,
    TypeTable(jai_semantic_model::ConstId),
    Report {
        message: String,
        mode: jai_engine::CompilerReportMode,
    },
    DataSegment,
    GlobalData,
    CompilerMessagePointer,
    InterceptBegun,
}

impl PreparedService {
    fn new(operation: WorkspaceOperation, reply: ServiceReply) -> Self {
        Self {
            operation,
            publication: None,
            reply,
            draft: None,
        }
    }
}

/// The fields a `Build_Options_During_Compile` carries.
#[derive(serde::Deserialize)]
struct DuringCompile {
    do_output: bool,
    write_added_strings: bool,
    output_executable_name: Vec<u8>,
    output_path: Vec<u8>,
    append_linker_arguments: Vec<String>,
}

fn data_segment_argument(
    machine: &Machine,
    token: &Representation<super::ReferenceInterpretation>,
    workspace: Option<WorkspaceIdentity>,
) -> Result<Option<WorkspaceDataSegment>, Fault> {
    let bytes = token
        .initialized_bytes(0..8)
        .map_err(crate::machine::memory::representation_fault)?;
    match machine.reference_at(token, 0)? {
        None if bytes == [0; 8] => Ok(None),
        Some(super::ReferenceInterpretation::Storage(reference)) => {
            let authority = reference
                .compiler_authority(machine.memory.domain())?
                .ok_or_else(|| {
                    Fault::compiler_input("user_segment is not a Compiler data-segment token")
                })?;
            let Some(jai_engine::CompilerDataIdentity::Segment(handle)) = authority.identity()
            else {
                return Err(Fault::compiler_input(
                    "user_segment is not a data-segment token",
                ));
            };
            let Some(workspace) = workspace else {
                return Err(Fault::new("this job has no compiler workspace"));
            };
            if !reference.is_allocation_start()
                || reference.address()
                    != u64::from_le_bytes(bytes.try_into().expect("segment pointer"))
                || !authority.belongs_to_store_identity(workspace.store)
                || handle.workspace != workspace.handle
            {
                return Err(Fault::compiler_input(
                    "user_segment belongs to another workspace or store",
                ));
            }
            Ok(Some(WorkspaceDataSegment {
                workspace_slot: handle.workspace.slot,
                workspace_generation: handle.workspace.generation,
                slot: handle.slot,
            }))
        },
        _ => Err(Fault::compiler_input(
            "user_segment has no Compiler data-segment authority",
        )),
    }
}

impl Machine {
    /// Run `op`; `place` is the address, type and size of the place it
    /// reads or writes, when it has one.
    pub(super) fn prepare_workspace_op(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        activation: ActivationIdentity,
        op: &WorkspaceOp,
        slots: &mut super::exec::SlotWindow<'_>,
        operands: &[Operand],
        place: Option<(super::exec::ResolvedPlace, TypeId, u32)>,
        source_span: Option<jai_jir::SourceSpan>,
        call_origin: Option<&jai_base::SourceOrigin>,
        results: &[Operand],
    ) -> Result<Option<PreparedService>, Fault> {
        if matches!(op, WorkspaceOp::WaitForMessage)
            && let Some(invocation) = self.callback_invocation
        {
            let message = if self
                .local
                .invocations
                .borrow()
                .is_compilation_service(invocation)
            {
                "Compiler message wait is unavailable from a foreign-thread callback because it requires coordinator-local compiler services"
            } else {
                "waiting for a compiler message cannot be used inside a C callback: the compiler performs it between steps of a run, and a run C called into cannot stop until it returns to C"
            };
            return Err(Fault::compiler_input(message).at_source(source_span));
        }
        let word = |index: usize| -> Result<u64, Fault> {
            let slot = operands[index].0;
            Ok(u64::from_le_bytes(
                slots.bytes(slot, 8)?.try_into().expect("an 8-byte slot"),
            ))
        };
        let bytes = |index: usize| {
            let (slot, _, size) = operands[index];
            slots.bytes(slot, size as usize)
        };
        let prepare_add_build_string = |machine: &mut Self, origin| {
            let source = machine.read_text_operand(image, slots, operands[0])?;
            let pointer = slots.representation(operands[2].0, 8)?;
            let target = machine.build_string_target(&pointer)?;
            Ok(Some(PreparedService::new(
                WorkspaceOperation::AddBuildString {
                    workspace: word(1)? as i64,
                    target,
                    bytes: source,
                    origin,
                },
                ServiceReply::Unit("add_build_string"),
            )))
        };
        let answers = match op {
            WorkspaceOp::Create => {
                let name = self.read_text_operand(image, slots, operands[0])?;
                let name = String::from_utf8(name)
                    .map_err(|_| Fault::compiler_input("a workspace name must be UTF-8"))?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::Create { name },
                    ServiceReply::Workspace("workspace creation"),
                )));
            },
            WorkspaceOp::Destroy => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::Destroy {
                        workspace: word(0)? as i64,
                    },
                    ServiceReply::Unit("workspace destruction"),
                )));
            },
            WorkspaceOp::Current => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::Current,
                    ServiceReply::Workspace("current workspace"),
                )));
            },
            WorkspaceOp::ArgCount => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::ArgCount,
                    ServiceReply::Count,
                )));
            },
            WorkspaceOp::Arg => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::Arg { index: word(0)? },
                    ServiceReply::Bytes,
                )));
            },
            WorkspaceOp::CommandLine => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::CommandLine,
                    ServiceReply::CommandLine,
                )));
            },
            WorkspaceOp::TopLevelCommandLine => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::TopLevelCommandLine,
                    ServiceReply::ByteLists,
                )));
            },
            WorkspaceOp::SourceFiles => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::SourceFiles,
                    ServiceReply::SourceFiles,
                )));
            },
            WorkspaceOp::BasePath => vec![Answer::Text(
                jai_engine::compiler_base_path().map_err(Fault::compiler_input)?,
            )],
            WorkspaceOp::VersionInfo => {
                let text = jai_base::compiler_build_description();
                let (address, ty, size) = place.expect("decoded with its place");
                if address.address() != 0 {
                    let mut info = address.read(&self.memory, size as usize)?;
                    self.encode_answer(
                        image,
                        program,
                        ty,
                        record([
                            ("major", Answer::Int(0)),
                            ("minor", Answer::Int(2)),
                            ("micro", Answer::Int(30)),
                        ]),
                        &mut info,
                    )?;
                    address.write(&self.memory, &info)?;
                }
                vec![Answer::Text(text.into_bytes())]
            },
            WorkspaceOp::BuildOptions | WorkspaceOp::HostBuildOptions => {
                let operation = if let WorkspaceOp::BuildOptions = op {
                    WorkspaceOperation::BuildOptions {
                        workspace: word(0)? as i64,
                    }
                } else {
                    WorkspaceOperation::HostBuildOptions
                };
                return Ok(Some(PreparedService::new(
                    operation,
                    ServiceReply::BuildOptions,
                )));
            },
            WorkspaceOp::TypeTable(current) => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::TypeTable {
                        workspace: word(0)? as i64,
                    },
                    ServiceReply::TypeTable(*current),
                )));
            },
            WorkspaceOp::SetBuildOptions { during_compile } => {
                let (slot, ty, size) = operands[0];
                let given = slots.representation(slot, size as usize)?;
                let invalid = |fault: Fault| {
                    Fault::compiler_input(format!(
                        "invalid options passed to {}: {}",
                        op.public_name(),
                        fault.message
                    ))
                };
                let update = if *during_compile {
                    let during: DuringCompile =
                        self.deserialize_value(image, ty, given).map_err(invalid)?;
                    BuildOptionsUpdate::DuringCompile(DuringCompileBuildOptions {
                        do_output: during.do_output,
                        write_added_strings: during.write_added_strings,
                        output_executable_name: during.output_executable_name,
                        output_path: during.output_path,
                        append_linker_arguments: during.append_linker_arguments,
                    })
                } else {
                    // The selected call supplies a completed
                    // Build_Options value; omitted fields do not inherit from
                    // the workspace being updated.
                    BuildOptionsUpdate::Replace(
                        self.deserialize_value(image, ty, given).map_err(invalid)?,
                    )
                };
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::SetBuildOptions {
                        workspace: word(1)? as i64,
                        options: update,
                    },
                    ServiceReply::Unit("set_build_options"),
                )));
            },
            WorkspaceOp::RejectInput => {
                let text = self.read_text_operand(image, slots, operands[0])?;
                let reason = String::from_utf8_lossy(&text);
                let value = word(1)? as i64;
                return Err(Fault::compiler_input(format!("{reason}; received {value}")));
            },
            WorkspaceOp::AssertionFailed => {
                let text = self.read_text_operand(image, slots, operands[0])?;
                let message = if text.is_empty() {
                    "assertion failed".to_owned()
                } else {
                    format!("assertion failed: {}", String::from_utf8_lossy(&text))
                };
                return Err(Fault::program_behavior(
                    super::ProgramBehaviorKind::Assertion,
                    message,
                ));
            },
            WorkspaceOp::Report => {
                let message = self.read_text_operand(image, slots, operands[0])?;
                let message = String::from_utf8(message)
                    .map_err(|_| Fault::compiler_input("compiler_report message must be UTF-8"))?;
                let location: Option<WorkspaceMessageLocation> = match operands.get(1) {
                    Some(&(slot, ty, size)) => Some(self.deserialize_value(
                        image,
                        ty,
                        slots.representation(slot, size as usize)?,
                    )?),
                    None => None,
                };
                let mode = i64::try_from(word(2)?)
                    .ok()
                    .and_then(jai_engine::CompilerReportMode::from_abi_value)
                    .ok_or_else(|| {
                        Fault::compiler_input("compiler_report mode is not a Report value")
                    })?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::Report {
                        message: message.clone(),
                        location,
                        mode,
                    },
                    ServiceReply::Report { message, mode },
                )));
            },
            WorkspaceOp::RemapImport => {
                let mut text = |index| {
                    String::from_utf8(self.read_text_operand(image, slots, operands[index])?)
                        .map_err(|_| Fault::compiler_input("module names must be UTF-8"))
                };
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::RemapImport {
                        workspace: word(0)? as i64,
                        importer: text(1)?,
                        name: text(2)?,
                        replacement: text(3)?,
                    },
                    ServiceReply::Unit("remap_import"),
                )));
            },
            WorkspaceOp::ProvideImport(response_site) => {
                let pointer = slots.representation(operands[1].0, 8)?;
                let message = self.build_string_target(&pointer)?.ok_or_else(|| {
                    Fault::compiler_input("provide_import requires an issued message")
                })?;
                let payload = self.read_text_operand(image, slots, operands[3])?;
                let [kind] = bytes(2)? else {
                    return Err(Fault::compiler_input("invalid import kind"));
                };
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::ProvideImport {
                        workspace: word(0)? as i64,
                        message,
                        kind: *kind,
                        payload,
                        response_site: response_site.clone(),
                    },
                    ServiceReply::Unit("provide_import"),
                )));
            },
            WorkspaceOp::AddBuildString(origin) => {
                return prepare_add_build_string(self, origin.clone());
            },
            WorkspaceOp::AddBuildStringFromCall => {
                let call_origin = call_origin.ok_or_else(|| {
                    Fault::new("add_build_string procedure value has no source-owned call origin")
                })?;
                return prepare_add_build_string(self, jai_base::SourceOrigin {
                    parent: call_origin.parent.clone(),
                    call_site: call_origin.call_site,
                    definition_site: None,
                    label: "add_build_string".into(),
                });
            },
            WorkspaceOp::ModifyProcedure => {
                let workspace = word(0)? as i64;
                let pointer = slots.representation(operands[1].0, 8)?;
                let body = self.capture_procedure_edit(image, &pointer)?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::ModifyProcedure { workspace, body },
                    ServiceReply::Unit("compiler_modify_procedure"),
                )));
            },
            WorkspaceOp::AddBuildFile => {
                let path = self.read_text_operand(image, slots, operands[0])?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::AddBuildFile {
                        workspace: word(1)? as i64,
                        path,
                    },
                    ServiceReply::Unit("add_build_file"),
                )));
            },
            WorkspaceOp::AddLibrarySearchDirectory => {
                let path = self.read_text_operand(image, slots, operands[0])?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::AddLibrarySearchDirectory {
                        workspace: word(1)? as i64,
                        path,
                    },
                    ServiceReply::Unit("library search path"),
                )));
            },
            WorkspaceOp::AddDataSegment => {
                let name = String::from_utf8(self.read_text_operand(image, slots, operands[0])?)
                    .map_err(|_| Fault::compiler_input("data segment name must be UTF-8"))?;
                let flags = jai_engine::CompilerDataSegmentCharacteristics::from_abi_value(
                    i64::from(u32::from_le_bytes(bytes(1)?.try_into().map_err(|_| {
                        Fault::new("invalid segment characteristics width")
                    })?)),
                )
                .ok_or_else(|| {
                    Fault::compiler_input("unknown Data_Segment_Characteristics bits")
                })?;
                if results.len() != 2 {
                    return Err(Fault::new(
                        "add_data_segment requires pointer and bool results",
                    ));
                }
                let token = Representation::initialized(&0u64.to_le_bytes())
                    .map_err(|error| Fault::new(error.to_string()))?;
                let draft =
                    super::memory::CompilerDataDraft::new(&self.memory, &token, source_span)?;
                let backing = CompilerDataRequestHandle::fresh(activation);
                return Ok(Some(PreparedService {
                    operation: WorkspaceOperation::RetainCompilerDataBacking {
                        handle: backing,
                        backing: draft.backing(self),
                    },
                    publication: Some(WorkspaceOperation::AddDataSegment {
                        name,
                        flags,
                        backing,
                    }),
                    reply: ServiceReply::DataSegment,
                    draft: Some(draft),
                }));
            },
            WorkspaceOp::AddGlobalData => {
                let (source_value, bytes_type, _) = operands[0];
                let flags = jai_engine::CompilerDataSegmentIndex::from_abi_value(i64::from(
                    u16::from_le_bytes(
                        bytes(1)?
                            .try_into()
                            .map_err(|_| Fault::new("invalid data segment index width"))?,
                    ),
                ))
                .ok_or_else(|| Fault::compiler_input("unknown Data_Segment_Index"))?;
                if results.len() != 1 {
                    return Err(Fault::new("add_global_data requires one byte-view result"));
                }
                let Some(Type::ArrayView { element }) = resolved(image, bytes_type) else {
                    return Err(Fault::new("add_global_data requires a byte view"));
                };
                if !matches!(
                    resolved(image, *element),
                    Some(Type::Primitive(PrimitiveType::U8))
                ) {
                    return Err(Fault::new("add_global_data requires u8 elements"));
                }
                let mut source = slots.representation(source_value, operands[0].2 as usize)?;
                // SAFETY: this operation consumes the active count and data
                // fields of the caller's live byte-view descriptor.
                unsafe {
                    super::foreign_values::mark_foreign_data_fields(image, bytes_type, &mut source)?
                };
                let (data_offset, count_offset) = self.descriptor_fields(image, bytes_type)?;
                let count = super::constants::descriptor_extent(&source, count_offset).map_err(
                    |error| match error {
                        super::constants::DescriptorExtentError::Representation(error) => {
                            super::memory::representation_fault(error)
                        },
                        super::constants::DescriptorExtentError::Negative => {
                            Fault::compiler_input(error.to_string())
                        },
                    },
                )?;
                let mut payload = if count == 0 {
                    Representation::initialized(&[])
                        .map_err(|error| Fault::new(error.to_string()))?
                } else {
                    self.pointer_payload(&source, data_offset, 0, count)?
                };
                // SAFETY: add_global_data consumes exactly the logical count
                // of initialized u8 elements, without aggregate padding.
                let assumed_initialized =
                    unsafe { payload.initialize_typed_bytes(0..payload.len()) }
                        .map_err(|error| Fault::compiler_input(error.to_string()))?;
                let segment_token = slots.representation(operands[2].0, operands[2].2 as usize)?;
                let segment =
                    data_segment_argument(self, &segment_token, program.workspace_identity())?;
                let mut draft =
                    super::memory::CompilerDataDraft::new(&self.memory, &payload, source_span)?;
                // A foreign byte-view contract suffices for an ordinary copy;
                // it is not independent proof of known zero initializer lanes.
                draft.assumed_initialized = assumed_initialized;
                let backing_handle = CompilerDataRequestHandle::fresh(activation);
                return Ok(Some(PreparedService {
                    operation: WorkspaceOperation::RetainCompilerDataBacking {
                        handle: backing_handle,
                        backing: draft.backing(self),
                    },
                    publication: Some(WorkspaceOperation::AddGlobalData {
                        flags,
                        backing: backing_handle,
                        segment,
                    }),
                    reply: ServiceReply::GlobalData,
                    draft: Some(draft),
                }));
            },
            WorkspaceOp::SetCheckMode | WorkspaceOp::GetCheckMode => {
                let workspace = word(0)? as i64;
                let name = String::from_utf8(self.read_text_operand(image, slots, operands[1])?)
                    .map_err(|_| Fault::compiler_input("check name must be UTF-8"))?;
                if matches!(op, WorkspaceOp::SetCheckMode) {
                    let raw = word(2)? as i64;
                    let mode =
                        jai_comptime_protocol::CheckMode::from_abi_value(raw).ok_or_else(|| {
                            Fault::compiler_input(format!("{raw} is not a Check_Mode"))
                        })?;
                    return Ok(Some(PreparedService::new(
                        WorkspaceOperation::SetCheckMode {
                            workspace,
                            name,
                            mode,
                            imported: bytes(3)? == [1],
                        },
                        ServiceReply::Unit("compiler_set_check_mode"),
                    )));
                }
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::GetCheckMode {
                        workspace,
                        name,
                        imported: bytes(2)? == [1],
                    },
                    ServiceReply::CheckMode,
                )));
            },
            WorkspaceOp::SetStatus => {
                let raw = word(0)? as i64;
                let status = jai_comptime_protocol::CompilerWorkspaceStatus::from_abi_value(raw)
                    .ok_or_else(|| {
                        Fault::compiler_input(format!("{raw} is not a Compiler_Workspace_Status"))
                    })?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::SetStatus {
                        workspace: word(1)? as i64,
                        status,
                    },
                    ServiceReply::Unit("compiler_set_workspace_status"),
                )));
            },
            WorkspaceOp::WaitForMessage => {
                if results.len() != 1 {
                    return Err(Fault::new(
                        "compiler_wait_for_message must return one Message pointer",
                    )
                    .at_source(source_span));
                };
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::WaitForMessage,
                    ServiceReply::CompilerMessagePointer,
                )));
            },
            WorkspaceOp::BeginIntercept => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::BeginIntercept {
                        workspace: word(0)? as i64,
                        flags: word(1)?,
                    },
                    ServiceReply::InterceptBegun,
                )));
            },
            WorkspaceOp::EndIntercept => {
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::EndIntercept {
                        workspace: word(0)? as i64,
                    },
                    ServiceReply::Unit("end_intercept"),
                )));
            },
            WorkspaceOp::CustomLinkComplete => {
                let exit_code = i32::try_from(word(1)? as i64)
                    .map_err(|_| Fault::compiler_input("a custom link exit code must fit s32"))?;
                return Ok(Some(PreparedService::new(
                    WorkspaceOperation::CustomLinkComplete {
                        workspace: word(0)? as i64,
                        exit_code,
                    },
                    ServiceReply::Unit("custom-link completion"),
                )));
            },
        };
        self.encode_workspace_answers(image, program, slots, results, answers)?;
        Ok(None)
    }

    fn encode_workspace_answers(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        slots: &mut super::exec::SlotWindow<'_>,
        results: &[Operand],
        answers: Vec<Answer>,
    ) -> Result<(), Fault> {
        if results.len() != answers.len() {
            return Err(Fault::new(
                "a Compiler operation returned the wrong result count",
            ));
        }
        let mut encoded = Vec::with_capacity(results.len());
        for ((slot, ty, size), answer) in results.iter().zip(answers) {
            let mut out = jai_memory::Representation::zeroed(*size as usize)
                .map_err(|error| Fault::new(error.to_string()))?;
            self.encode_answer(image, program, *ty, answer, &mut out)?;
            encoded.push((*slot, *ty, out));
        }
        for (slot, ty, out) in encoded {
            slots.put(slot, self.kind(image, ty)?, &out)?;
        }
        Ok(())
    }

    pub(super) fn complete_workspace_op(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        completion: ServiceReply,
        reply: WorkspaceReply,
        slots: &mut super::exec::SlotWindow<'_>,
        results: &[Operand],
        destroy: bool,
        compiler_message_wait: &mut Option<jai_engine::CompilerMessageCursor>,
    ) -> Result<(), Fault> {
        let unexpected = |name| Fault::new(format!("{name} returned an unexpected reply"));
        let cursor_update = match &reply {
            WorkspaceReply::InterceptBegun { cursor }
            | WorkspaceReply::CompilerMessagePointer { cursor, .. } => Some(Some(cursor.clone())),
            WorkspaceReply::InterceptEnded { cursor } => Some(cursor.clone()),
            _ => None,
        };
        let answers = match (completion, reply) {
            (ServiceReply::Unit(_), WorkspaceReply::Unit) => Vec::new(),
            (ServiceReply::Unit("end_intercept"), WorkspaceReply::InterceptEnded { .. }) => {
                Vec::new()
            },
            (ServiceReply::Workspace(_), WorkspaceReply::PublicWorkspace(handle)) => {
                vec![Answer::Int(handle.into())]
            },
            (ServiceReply::Unit(name), _) | (ServiceReply::Workspace(name), _) => {
                return Err(unexpected(name));
            },
            (ServiceReply::CheckMode, WorkspaceReply::CheckMode(mode)) => {
                vec![Answer::Int(mode.abi_value().into())]
            },
            (ServiceReply::CheckMode, _) => return Err(unexpected("compiler_get_check_mode")),
            (ServiceReply::Count, WorkspaceReply::Count(count)) => vec![Answer::Int(count.into())],
            (ServiceReply::Count, _) => return Err(unexpected("compiler_arg_count")),
            (ServiceReply::Bytes, WorkspaceReply::Bytes(bytes)) => vec![Answer::Text(bytes)],
            (ServiceReply::Bytes, _) => return Err(unexpected("compiler_arg")),
            (ServiceReply::CommandLine, WorkspaceReply::CommandLine { user, system }) => {
                vec![texts(user), texts(system)]
            },
            (ServiceReply::CommandLine, _) => return Err(unexpected("command-line query")),
            (ServiceReply::ByteLists, WorkspaceReply::ByteLists(arguments)) => {
                vec![texts(arguments)]
            },
            (ServiceReply::ByteLists, _) => return Err(unexpected("top-level command line")),
            (ServiceReply::SourceFiles, WorkspaceReply::SourceFiles { files, strings }) => {
                vec![texts(files), texts(strings)]
            },
            (ServiceReply::SourceFiles, _) => return Err(unexpected("source-file query")),
            (
                ServiceReply::BuildOptions,
                WorkspaceReply::BuildOptions {
                    options,
                    command_line,
                },
            ) => {
                let (slot, ty, size) = results[0];
                let mut out = Representation::zeroed(size as usize)
                    .map_err(|error| Fault::new(error.to_string()))?;
                self.encode_build_options(image, program, ty, &options, command_line, &mut out)?;
                slots.put(slot, self.kind(image, ty)?, &out)?;
                return Ok(());
            },
            (ServiceReply::BuildOptions, _) => return Err(unexpected("build-options query")),
            (ServiceReply::TypeTable(_), _) => return Err(unexpected("get_type_table")),
            (ServiceReply::Report { message, mode }, reply) => {
                if mode == jai_engine::CompilerReportMode::Error {
                    let WorkspaceReply::Report { handle, id, .. } = reply else {
                        return Err(unexpected("compiler_report publication"));
                    };
                    return Err(Fault::compiler_report(
                        message,
                        crate::machine::CompilerReportAbort { handle, id },
                    ));
                }
                if !matches!(reply, WorkspaceReply::Unit) {
                    return Err(unexpected("compiler_report"));
                }
                Vec::new()
            },
            (
                ServiceReply::DataSegment,
                WorkspaceReply::DataSegment {
                    will_be_created,
                    token,
                    ..
                },
            ) => vec![
                Answer::Pointer(token.storage()),
                Answer::Int(i128::from(will_be_created)),
            ],
            (ServiceReply::DataSegment, _) => return Err(unexpected("add_data_segment")),
            (
                ServiceReply::GlobalData,
                WorkspaceReply::GlobalData {
                    byte_count, token, ..
                },
            ) => {
                vec![Answer::DataView {
                    pointer: token.storage(),
                    count: byte_count,
                }]
            },
            (ServiceReply::GlobalData, _) => return Err(unexpected("add_global_data")),
            (
                ServiceReply::CompilerMessagePointer,
                WorkspaceReply::CompilerMessagePointer { address, .. },
            ) => vec![if address == 0 {
                Answer::Int(0)
            } else {
                Answer::Pointer(self.memory.storage_reference(address).ok_or_else(|| {
                    Fault::new("prepared compiler message pointer is not addressable")
                })?)
            }],
            (ServiceReply::CompilerMessagePointer, _) => {
                return Err(unexpected("compiler_wait_for_message"));
            },
            (ServiceReply::InterceptBegun, WorkspaceReply::InterceptBegun { .. }) => Vec::new(),
            (ServiceReply::InterceptBegun, _) => {
                return Err(unexpected("compiler_begin_intercept"));
            },
        };
        if destroy {
            self.memory.retire_expired_compiler_data()?;
        }
        self.encode_workspace_answers(image, program, slots, results, answers)?;
        if let Some(cursor) = cursor_update {
            *compiler_message_wait = cursor;
        }
        Ok(())
    }

    pub(super) fn complete_clean_workspace_op(
        &mut self,
        registers: &mut super::Registers,
        product: &super::ExecutableInputProduct,
        program: &dyn Program,
        completion: ServiceReply,
        reply: super::CleanWorkspaceReply,
        slots: &mut super::exec::SlotWindow<'_>,
        results: &[Operand],
        destroy: bool,
    ) -> Result<(), Fault> {
        use super::CleanWorkspaceReply as Clean;
        let image = &product.image();
        let reply = match (completion, reply) {
            (_, Clean::Fault(message)) => return Err(Fault::compiler_input(message)),
            (ServiceReply::TypeTable(current), Clean::CurrentTypeTable) => {
                let [(slot, ty, size)] = *results else {
                    return Err(Fault::new("get_type_table must return one array view"));
                };
                let table = self.materialize(
                    registers,
                    image,
                    super::constants::ConstantInputs::Captured(product),
                    current,
                    ty,
                )?;
                let value = self
                    .memory
                    .domain()
                    .read_reference(&table.reference, size.into())?;
                return slots.put(slot, self.kind(image, ty)?, &value);
            },
            (ServiceReply::TypeTable(_), Clean::TypeTable(table)) => {
                let [(slot, ty, size)] = *results else {
                    return Err(Fault::new("get_type_table must return one array view"));
                };
                let check = |image: &Image<'_>, ty| {
                    let Some(Type::ArrayView { element }) = resolved(image, ty) else {
                        return false;
                    };
                    matches!(resolved(image, *element), Some(Type::Pointer { pointee, typed: true })
                        if super::constants::is_type_info(image, *pointee))
                };
                if !check(image, ty) {
                    return Err(Fault::new(
                        "get_type_table result must be a view of *Type_Info",
                    ));
                }
                return if let Some(table) = table {
                    if !table.belongs_to(self)
                        || !check(&table.image(), table.ty())
                        || self.descriptor_fields(&table.image(), table.ty())?
                            != self.descriptor_fields(image, ty)?
                        || table.representation().len() != size as usize
                    {
                        return Err(Fault::new(
                            "workspace Type_Info view has a different ABI or memory owner",
                        ));
                    }
                    slots.put(slot, self.kind(image, ty)?, table.representation())
                } else {
                    self.with_reply_allocations(|machine| {
                        machine.encode_workspace_answers(image, program, slots, results, vec![
                            Answer::List(Vec::new()),
                        ])
                    })
                };
            },
            (ServiceReply::InterceptBegun, Clean::Unit) => return Ok(()),
            (ServiceReply::CompilerMessagePointer, Clean::Message(selected)) => {
                let [(slot, ty, _)] = *results else {
                    return Err(Fault::new(
                        "compiler_wait_for_message must return one Message pointer",
                    ));
                };
                return self.write_cursor_free_message(
                    image,
                    program,
                    selected.as_ref(),
                    slots,
                    slot,
                    ty,
                );
            },
            (
                ServiceReply::Report {
                    mode: jai_engine::CompilerReportMode::Error,
                    message,
                },
                Clean::Unit,
            ) => {
                // The coordinator already owns and published the diagnostic.
                return Err(Fault::compiler_input(message));
            },
            (completion, reply) => (completion, match reply {
                Clean::Unit => WorkspaceReply::Unit,
                Clean::WorkspaceId(id) => WorkspaceReply::PublicWorkspace(id),
                Clean::CheckMode(mode) => WorkspaceReply::CheckMode(mode),
                Clean::Count(count) => WorkspaceReply::Count(count),
                Clean::Bytes(bytes) => WorkspaceReply::Bytes(bytes),
                Clean::ByteLists(values) => WorkspaceReply::ByteLists(values),
                Clean::CommandLine { user, system } => WorkspaceReply::CommandLine { user, system },
                Clean::SourceFiles { files, strings } => {
                    WorkspaceReply::SourceFiles { files, strings }
                },
                Clean::CurrentTypeTable | Clean::TypeTable(_) => {
                    return Err(Fault::new("unexpected workspace type table reply"));
                },
                Clean::BuildOptions {
                    options,
                    command_line,
                } => WorkspaceReply::BuildOptions {
                    options,
                    command_line,
                },
                Clean::DataSegment {
                    handle,
                    will_be_created,
                    token,
                } => {
                    token.authenticate(
                        self.memory.domain(),
                        program.workspace_identity(),
                        jai_engine::CompilerDataIdentity::Segment(jai_engine::DataSegmentHandle {
                            workspace: jai_engine::WorkspaceHandle {
                                slot: handle.workspace_slot,
                                generation: handle.workspace_generation,
                            },
                            slot: handle.slot,
                        }),
                        None,
                    )?;
                    WorkspaceReply::DataSegment {
                        handle,
                        will_be_created,
                        token,
                    }
                },
                Clean::GlobalData {
                    handle,
                    byte_count,
                    token,
                } => {
                    let global = jai_engine::GlobalDataHandle {
                        workspace: jai_engine::WorkspaceHandle {
                            slot: handle.workspace_slot,
                            generation: handle.workspace_generation,
                        },
                        slot: handle.slot,
                    };
                    token.authenticate(
                        self.memory.domain(),
                        program.workspace_identity(),
                        jai_engine::CompilerDataIdentity::Global(global),
                        Some(byte_count),
                    )?;
                    if let Some(semantic) = image.semantic {
                        let symbol = crate::ctfe_global_symbol(
                            semantic.execution_owner(),
                            &jai_engine::global_data_symbol_name(global),
                        );
                        self.metadata()
                            .symbols
                            .insert(symbol, super::PlacedImageValue {
                                storage: token.storage(),
                                reflection: None,
                                image_allocation: false,
                            });
                    }
                    WorkspaceReply::GlobalData {
                        handle,
                        byte_count,
                        token,
                    }
                },
                Clean::Message(_) => {
                    return Err(Fault::new("unexpected workspace message reply"));
                },
                Clean::Fault(_) => unreachable!("handled above"),
            }),
        };
        self.with_reply_allocations(|machine| {
            machine.complete_workspace_op(
                image, program, reply.0, reply.1, slots, results, destroy, &mut None,
            )
        })
    }

    /// `options` as the `Build_Options` `ty`, over `out`'s current bytes;
    /// `command_line` is the compiler's own.
    fn encode_build_options(
        &mut self,
        image: &Image<'_>,
        program: &dyn Program,
        ty: TypeId,
        options: &BuildOptions,
        command_line: Vec<Vec<u8>>,
        out: &mut jai_memory::Representation<super::ReferenceInterpretation>,
    ) -> Result<(), Fault> {
        self.encode_answer(image, program, ty, Answer::describe(options)?, out)?;
        self.encode_answer(
            image,
            program,
            ty,
            record([("command_line", texts(command_line))]),
            out,
        )
    }
}

pub(super) fn workspace_request_identity(
    program: &dyn Program,
    activation: ActivationIdentity,
    operation_sequence: &mut u64,
    source_span: Option<jai_jir::SourceSpan>,
    call_origin: Option<&jai_base::SourceOrigin>,
) -> Result<WorkspaceRequestIdentity, Fault> {
    let operation_id = *operation_sequence;
    *operation_sequence = operation_id
        .checked_add(1)
        .ok_or_else(|| Fault::new("Compiler operation identity space is exhausted"))?;
    Ok(WorkspaceRequestIdentity {
        workspace_store: program.workspace_store_identity(),
        workspace: program.workspace_identity(),
        executable: program.incarnation(),
        source_owner: program.source_owner(),
        activation,
        operation: operation_id,
        source_span,
        source_origin: call_origin.cloned(),
        report_source: program.report_source().cloned(),
    })
}

pub(super) fn serve_workspace_operation(
    program: &dyn Program,
    activation: ActivationIdentity,
    operation_sequence: &mut u64,
    applied: &mut Option<jai_comptime_protocol::HostReplySlot>,
    compiler_message_cursor: Option<jai_engine::CompilerMessageCursor>,
    source_span: Option<jai_jir::SourceSpan>,
    call_origin: Option<&jai_base::SourceOrigin>,
    operation: WorkspaceOperation,
    entered: Option<super::native_activation::EnteredExecution>,
) -> Result<WorkspaceReply, Fault> {
    let identity = workspace_request_identity(
        program,
        activation,
        operation_sequence,
        source_span,
        call_origin,
    )?;
    let mut request = WorkspaceRequest::new(identity, operation);
    request.compiler_message_cursor = compiler_message_cursor;
    request.entered = entered;
    if matches!(&request.operation, WorkspaceOperation::WaitForMessage)
        && request.compiler_message_cursor.is_none()
    {
        return Err(Fault::compiler_input(
            "compiler_wait_for_message has no prior begin-intercept cursor",
        )
        .at_source(request.identity.source_span));
    }
    *applied = Some(request.reply_slot.clone());
    program.serve_workspace(request)
}

fn texts(values: Vec<Vec<u8>>) -> Answer {
    Answer::List(values.into_iter().map(Answer::Text).collect())
}
