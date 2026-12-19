// Generated from schema/dispatch.ron; ABI version 1.

pub const DISPATCH_COMPILE_TIME_DEBUG_BREAK: DispatchId = jai_base::DISPATCH_COMPILE_TIME_DEBUG_BREAK;
pub const DISPATCH_SIZE_OF: DispatchId = jai_base::DISPATCH_SIZE_OF;
pub const DISPATCH_ALIGN_OF: DispatchId = jai_base::DISPATCH_ALIGN_OF;
pub const DISPATCH_TYPE_INFO: DispatchId = jai_base::DISPATCH_TYPE_INFO;
pub const DISPATCH_TYPE_OF: DispatchId = jai_base::DISPATCH_TYPE_OF;
pub const DISPATCH_INITIALIZER_OF: DispatchId = jai_base::DISPATCH_INITIALIZER_OF;
pub const DISPATCH_IS_CONSTANT: DispatchId = jai_base::DISPATCH_IS_CONSTANT;
pub const DISPATCH_WRITE_STRING: DispatchId = jai_base::DISPATCH_WRITE_STRING;
pub const DISPATCH_LOCK_CMPXCHG: DispatchId = jai_base::DISPATCH_LOCK_CMPXCHG;
pub const DISPATCH_COMPARE_AND_SWAP: DispatchId = jai_base::DISPATCH_COMPARE_AND_SWAP;
pub const DISPATCH_COMPILER_CREATE_WORKSPACE: DispatchId = jai_base::DISPATCH_COMPILER_CREATE_WORKSPACE;
pub const DISPATCH_COMPILER_DESTROY_WORKSPACE: DispatchId = jai_base::DISPATCH_COMPILER_DESTROY_WORKSPACE;
pub const DISPATCH_COMPILER_ARG_COUNT: DispatchId = jai_base::DISPATCH_COMPILER_ARG_COUNT;
pub const DISPATCH_COMPILER_ARG: DispatchId = jai_base::DISPATCH_COMPILER_ARG;
pub const DISPATCH_GET_CURRENT_WORKSPACE: DispatchId = jai_base::DISPATCH_GET_CURRENT_WORKSPACE;
pub const DISPATCH_GET_BUILD_OPTIONS: DispatchId = jai_base::DISPATCH_GET_BUILD_OPTIONS;
pub const DISPATCH_GET_HOST_BUILD_OPTIONS: DispatchId = jai_base::DISPATCH_GET_HOST_BUILD_OPTIONS;
pub const DISPATCH_SET_BUILD_OPTIONS: DispatchId = jai_base::DISPATCH_SET_BUILD_OPTIONS;
pub const DISPATCH_SET_BUILD_OPTIONS_DC: DispatchId = jai_base::DISPATCH_SET_BUILD_OPTIONS_DC;
pub const DISPATCH_ADD_BUILD_FILE: DispatchId = jai_base::DISPATCH_ADD_BUILD_FILE;
pub const DISPATCH_ADD_BUILD_STRING: DispatchId = jai_base::DISPATCH_ADD_BUILD_STRING;
pub const DISPATCH_COMPILER_ADD_LIBRARY_SEARCH_DIRECTORY: DispatchId = jai_base::DISPATCH_COMPILER_ADD_LIBRARY_SEARCH_DIRECTORY;
pub const DISPATCH_ADD_DATA_SEGMENT: DispatchId = jai_base::DISPATCH_ADD_DATA_SEGMENT;
pub const DISPATCH_ADD_GLOBAL_DATA: DispatchId = jai_base::DISPATCH_ADD_GLOBAL_DATA;
pub const DISPATCH_COMPILER_REPORT: DispatchId = jai_base::DISPATCH_COMPILER_REPORT;
pub const DISPATCH_COMPILER_SET_WORKSPACE_STATUS: DispatchId = jai_base::DISPATCH_COMPILER_SET_WORKSPACE_STATUS;
pub const DISPATCH_COMPILER_BEGIN_INTERCEPT: DispatchId = jai_base::DISPATCH_COMPILER_BEGIN_INTERCEPT;
pub const DISPATCH_COMPILER_WAIT_FOR_MESSAGE: DispatchId = jai_base::DISPATCH_COMPILER_WAIT_FOR_MESSAGE;
pub const DISPATCH_COMPILER_END_INTERCEPT: DispatchId = jai_base::DISPATCH_COMPILER_END_INTERCEPT;
pub const DISPATCH_COMPILER_CUSTOM_LINK_COMMAND_IS_COMPLETE: DispatchId = jai_base::DISPATCH_COMPILER_CUSTOM_LINK_COMMAND_IS_COMPLETE;
pub const DISPATCH_COMPILER_GET_CODE: DispatchId = jai_base::DISPATCH_COMPILER_GET_CODE;
pub const DISPATCH_COMPILER_GET_NODES: DispatchId = jai_base::DISPATCH_COMPILER_GET_NODES;
pub const DISPATCH_COMPILER_GET_COMMAND_LINE_ARGUMENTS: DispatchId = jai_base::DISPATCH_COMPILER_GET_COMMAND_LINE_ARGUMENTS;
pub const DISPATCH_COMPILER_GET_SOURCE_FILES: DispatchId = jai_base::DISPATCH_COMPILER_GET_SOURCE_FILES;
pub const DISPATCH_COMPILER_GET_BASE_PATH: DispatchId = jai_base::DISPATCH_COMPILER_GET_BASE_PATH;
pub const DISPATCH_COMPILER_GET_VERSION_INFO: DispatchId = jai_base::DISPATCH_COMPILER_GET_VERSION_INFO;
pub const DISPATCH_GET_TOPLEVEL_COMMAND_LINE: DispatchId = jai_base::DISPATCH_GET_TOPLEVEL_COMMAND_LINE;
pub const DISPATCH_CODE_TO_STRING: DispatchId = jai_base::DISPATCH_CODE_TO_STRING;
pub const DISPATCH_MAKE_LOCATION: DispatchId = jai_base::DISPATCH_MAKE_LOCATION;
pub const DISPATCH_COMPILER_NODE_TO_STRING: DispatchId = jai_base::DISPATCH_COMPILER_NODE_TO_STRING;
pub const DISPATCH_GET_TYPE_TABLE: DispatchId = jai_base::DISPATCH_GET_TYPE_TABLE;
pub const DISPATCH_BASIC_VISUALIZATION_RELEASE_RESOURCE: DispatchId = jai_base::DISPATCH_BASIC_VISUALIZATION_RELEASE_RESOURCE;
pub const DISPATCH_BASIC_VISUALIZATION_RESOURCE_OWNER: DispatchId = jai_base::DISPATCH_BASIC_VISUALIZATION_RESOURCE_OWNER;
pub const DISPATCH_CHANNEL_OPEN: DispatchId = jai_base::DISPATCH_CHANNEL_OPEN;
pub const DISPATCH_CHANNEL_STEP: DispatchId = jai_base::DISPATCH_CHANNEL_STEP;
pub const DISPATCH_CHANNEL_ALIVE: DispatchId = jai_base::DISPATCH_CHANNEL_ALIVE;
pub const DISPATCH_BASIC_VISUALIZATION_ACQUIRE_PUBLISHER_GATE: DispatchId = jai_base::DISPATCH_BASIC_VISUALIZATION_ACQUIRE_PUBLISHER_GATE;
pub const DISPATCH_COMPILER_MODIFY_PROCEDURE: DispatchId = jai_base::DISPATCH_COMPILER_MODIFY_PROCEDURE;
pub const DISPATCH_REMAP_IMPORT: DispatchId = jai_base::DISPATCH_REMAP_IMPORT;
pub const DISPATCH_PROVIDE_IMPORT: DispatchId = jai_base::DISPATCH_PROVIDE_IMPORT;
pub const DISPATCH_BASIC_BEGIN_OBSERVATION: DispatchId = jai_base::DISPATCH_BASIC_BEGIN_OBSERVATION;
pub const DISPATCH_BASIC_OBSERVE_RANGE: DispatchId = jai_base::DISPATCH_BASIC_OBSERVE_RANGE;
pub const DISPATCH_BASIC_POLL_OBSERVATION: DispatchId = jai_base::DISPATCH_BASIC_POLL_OBSERVATION;
pub const DISPATCH_BASIC_END_OBSERVATION: DispatchId = jai_base::DISPATCH_BASIC_END_OBSERVATION;
pub const DISPATCH_BASIC_BEGIN_PRIOR_WRITE_OBSERVATION: DispatchId = jai_base::DISPATCH_BASIC_BEGIN_PRIOR_WRITE_OBSERVATION;
pub const DISPATCH_WRITE_STRINGS: DispatchId = jai_base::DISPATCH_WRITE_STRINGS;
pub const DISPATCH_COMPILER_SET_CHECK_MODE: DispatchId = jai_base::DISPATCH_COMPILER_SET_CHECK_MODE;
pub const DISPATCH_COMPILER_GET_CHECK_MODE: DispatchId = jai_base::DISPATCH_COMPILER_GET_CHECK_MODE;
pub const DISPATCH_CHANNEL_RELEASE: DispatchId = jai_base::DISPATCH_CHANNEL_RELEASE;
pub const DISPATCH_BASIC_VISUALIZATION_CONNECT_WRITER: DispatchId = jai_base::DISPATCH_BASIC_VISUALIZATION_CONNECT_WRITER;
pub const DISPATCH_RUN_THREAD_START: DispatchId = jai_base::DISPATCH_RUN_THREAD_START;
pub const DISPATCH_RUN_THREAD_JOIN: DispatchId = jai_base::DISPATCH_RUN_THREAD_JOIN;
pub const DISPATCH_RUN_THREAD_CALLER: DispatchId = jai_base::DISPATCH_RUN_THREAD_CALLER;
pub const DISPATCH_RUN_THREAD_ACQUIRE: DispatchId = jai_base::DISPATCH_RUN_THREAD_ACQUIRE;
pub const DISPATCH_RUN_THREAD_RELEASE: DispatchId = jai_base::DISPATCH_RUN_THREAD_RELEASE;
pub const DISPATCH_RUN_THREAD_WAKE: DispatchId = jai_base::DISPATCH_RUN_THREAD_WAKE;
pub const DISPATCH_RUN_THREAD_CONDITION_WAIT: DispatchId = jai_base::DISPATCH_RUN_THREAD_CONDITION_WAIT;
pub const DISPATCH_COMPILER_REJECT_INPUT: DispatchId = jai_base::DISPATCH_COMPILER_REJECT_INPUT;

pub static DISPATCH_CATALOG: &[DispatchEntry] = &[
    DispatchEntry { id: jai_base::DISPATCH_COMPILE_TIME_DEBUG_BREAK, name: "compile_time_debug_break", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_SIZE_OF, name: "size_of", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, DispatchImplementation::ForeignNoSymbol, DispatchImplementation::Compiler, DispatchImplementation::IntrinsicNoSymbol, ], signatures: &["(T: $T) -> (size: s64) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_ALIGN_OF, name: "align_of", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, DispatchImplementation::ForeignNoSymbol, DispatchImplementation::Compiler, DispatchImplementation::IntrinsicNoSymbol, ], signatures: &["(T: $T) -> (size: s64) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_TYPE_INFO, name: "type_info", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, DispatchImplementation::ForeignNoSymbol, DispatchImplementation::Compiler, DispatchImplementation::IntrinsicNoSymbol, ], signatures: &["($$T: Type) -> (info: *Type_Info) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_TYPE_OF, name: "type_of", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, DispatchImplementation::ForeignNoSymbol, DispatchImplementation::Compiler, DispatchImplementation::IntrinsicNoSymbol, ], signatures: &["(value: $T) -> (type: Type) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_INITIALIZER_OF, name: "initializer_of", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, DispatchImplementation::ForeignNoSymbol, DispatchImplementation::Compiler, DispatchImplementation::IntrinsicNoSymbol, ], signatures: &["($$T: Type) -> (initializer: (value: *T))", ] },
    DispatchEntry { id: jai_base::DISPATCH_IS_CONSTANT, name: "is_constant", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, DispatchImplementation::Compiler, ], signatures: &["(value: Any) -> (is_constant: bool) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_WRITE_STRING, name: "write_string", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(s: string, to_standard_error: bool = false) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_LOCK_CMPXCHG, name: "lock_cmpxchg", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, ], signatures: &["(address: *$T, expected: $T, desired: $T) -> (old: $T) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPARE_AND_SWAP, name: "compare_and_swap", roles: DispatchRoles(5), claims: &[DispatchImplementation::Synthetic, ], signatures: &["(address: *$T, expected: $T, desired: $T) -> (success: bool, old: $T) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_CREATE_WORKSPACE, name: "compiler_create_workspace", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(name: string = \"\") -> Workspace #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_DESTROY_WORKSPACE, name: "compiler_destroy_workspace", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_ARG_COUNT, name: "compiler_arg_count", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> int #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_ARG, name: "compiler_arg", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(index: int) -> string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_GET_CURRENT_WORKSPACE, name: "get_current_workspace", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> Workspace #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_GET_BUILD_OPTIONS, name: "get_build_options", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace = 0) -> Build_Options #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_GET_HOST_BUILD_OPTIONS, name: "get_host_build_options", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> Build_Options #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_SET_BUILD_OPTIONS, name: "set_build_options", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(options: Build_Options, workspace: Workspace = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_SET_BUILD_OPTIONS_DC, name: "set_build_options_dc", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(options: Build_Options_During_Compile, workspace: Workspace = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_ADD_BUILD_FILE, name: "add_build_file", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(path: string, workspace: Workspace = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_ADD_BUILD_STRING, name: "add_build_string", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(source: string, workspace: Workspace = 0, target: *Message = null) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_ADD_LIBRARY_SEARCH_DIRECTORY, name: "compiler_add_library_search_directory", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(path: string, workspace: Workspace = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_ADD_DATA_SEGMENT, name: "add_data_segment", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(name: string, flags: Data_Segment_Characteristics) -> *Data_Segment, bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_ADD_GLOBAL_DATA, name: "add_global_data", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(data: []u8, flags: Data_Segment_Index = .READ_ONLY, user_segment: *Data_Segment = null) -> []u8 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_REPORT, name: "compiler_report", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(message: string, loc: Source_Code_Location = #caller_location, mode: Report = Report.ERROR) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_SET_WORKSPACE_STATUS, name: "compiler_set_workspace_status", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(status: Compiler_Workspace_Status, workspace: Workspace = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_BEGIN_INTERCEPT, name: "compiler_begin_intercept", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace = 0, flags: Intercept_Flags = .NONE) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_WAIT_FOR_MESSAGE, name: "compiler_wait_for_message", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> *Message #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_END_INTERCEPT, name: "compiler_end_intercept", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_CUSTOM_LINK_COMMAND_IS_COMPLETE, name: "compiler_custom_link_command_is_complete", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace = 0, exit_code: int = 0) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_CODE, name: "compiler_get_code", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(root: *Code_Node, code_to_copy_scope_from: Code = null) -> Code #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_NODES, name: "compiler_get_nodes", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(code: Code) -> *Code_Node, [..]*Code_Node #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_COMMAND_LINE_ARGUMENTS, name: "compiler_get_command_line_arguments", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> user: []string, system: []string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_SOURCE_FILES, name: "compiler_get_source_files", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> files: []string, run_strings: []string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_BASE_PATH, name: "compiler_get_base_path", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_VERSION_INFO, name: "compiler_get_version_info", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(out_info: *Version_Info) -> string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_GET_TOPLEVEL_COMMAND_LINE, name: "get_toplevel_command_line", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> []string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_CODE_TO_STRING, name: "code_to_string", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(code: Code) -> string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_MAKE_LOCATION, name: "make_location", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(node: *Code_Node) -> Source_Code_Location #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_NODE_TO_STRING, name: "compiler_node_to_string", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(node: *Code_Node) -> string #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_GET_TYPE_TABLE, name: "get_type_table", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(w: Workspace = -1) -> []*Type_Info #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_VISUALIZATION_RELEASE_RESOURCE, name: "basic_visualization_release_resource", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["(owner: u64, resource: u64) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_VISUALIZATION_RESOURCE_OWNER, name: "basic_visualization_resource_owner", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> identity: u64, active: bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_CHANNEL_OPEN, name: "channel_open", roles: DispatchRoles(8), claims: &[DispatchImplementation::Compiler, ], signatures: &["(name: string, extent: s64) -> owner: u64, resource: u64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_CHANNEL_STEP, name: "channel_step", roles: DispatchRoles(8), claims: &[DispatchImplementation::Compiler, ], signatures: &["(owner: u64, resource: u64) -> status: s32, address: *u8, extent: s64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_CHANNEL_ALIVE, name: "channel_alive", roles: DispatchRoles(8), claims: &[DispatchImplementation::Compiler, ], signatures: &["(owner: u64, resource: u64) -> s32 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_VISUALIZATION_ACQUIRE_PUBLISHER_GATE, name: "basic_visualization_acquire_publisher_gate", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> resource: u64, acquired: bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_MODIFY_PROCEDURE, name: "compiler_modify_procedure", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(w: Workspace, body: *Code_Procedure_Body) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_REMAP_IMPORT, name: "remap_import", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace, importer: string, name: string, replacement: string) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_PROVIDE_IMPORT, name: "provide_import", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace, message: *Message_Failed_Import, kind: Provided_Import_Type, payload: string) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_BEGIN_OBSERVATION, name: "basic_begin_observation", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> u64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_OBSERVE_RANGE, name: "basic_observe_range", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["(scope: u64, address: *void, length: u64, tag: u64) -> bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_POLL_OBSERVATION, name: "basic_poll_observation", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["(scope: u64) -> tag: u64, complete: bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_END_OBSERVATION, name: "basic_end_observation", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["(scope: u64) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_BEGIN_PRIOR_WRITE_OBSERVATION, name: "basic_begin_prior_write_observation", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> u64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_WRITE_STRINGS, name: "write_strings", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(strings: ..string, to_standard_error: bool = false) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_SET_CHECK_MODE, name: "compiler_set_check_mode", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace, name: string, mode: Check_Mode, imported_modules: bool = false) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_GET_CHECK_MODE, name: "compiler_get_check_mode", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(workspace: Workspace, name: string, imported: bool = false) -> Check_Mode #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_CHANNEL_RELEASE, name: "channel_release", roles: DispatchRoles(8), claims: &[DispatchImplementation::Compiler, ], signatures: &["(owner: u64, resource: u64, reset: bool) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_BASIC_VISUALIZATION_CONNECT_WRITER, name: "basic_visualization_connect_writer", roles: DispatchRoles(4), claims: &[DispatchImplementation::Compiler, ], signatures: &["(name: string) -> owner: u64, resource: u64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_START, name: "run_thread_start", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["(thread: *Thread, entry: #type (thread: *Thread) #no_context) -> u64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_JOIN, name: "run_thread_join", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["(thread: *Thread, handle: u64, milliseconds: s64) -> bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_CALLER, name: "run_thread_caller", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["() -> u64 #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_ACQUIRE, name: "run_thread_acquire", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["(word: *s32, nanoseconds: s64) -> bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_RELEASE, name: "run_thread_release", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["(word: *s32, limit: s64) -> bool #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_WAKE, name: "run_thread_wake", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["(condition: *Condition, all: bool) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_RUN_THREAD_CONDITION_WAIT, name: "run_thread_condition_wait", roles: DispatchRoles(16), claims: &[DispatchImplementation::Compiler, ], signatures: &["(condition: *Condition, mutex: *s32) #no_context", ] },
    DispatchEntry { id: jai_base::DISPATCH_COMPILER_REJECT_INPUT, name: "compiler_reject_input", roles: DispatchRoles(2), claims: &[DispatchImplementation::Compiler, ], signatures: &["(reason: string, value: s64) #no_context", ] },
];

/// Computed dispatch results; `InitializerOf` derives its Context requirement from the selected type's defaults.
pub static DISPATCH_COMPUTED_RESULTS: &[(DispatchId, DispatchComputedResult)] = &[
    (jai_base::DISPATCH_INITIALIZER_OF, DispatchComputedResult::InitializerOf),
];

pub static CALLER_SOURCE_ORIGIN_DISPATCHES: &[DispatchId] = &[
    jai_base::DISPATCH_ADD_BUILD_FILE,
    jai_base::DISPATCH_ADD_BUILD_STRING,
];
