//! Owned requests and responses for typed workspace operations.

use crate::{
    BuildOptions, CompilerDataSegmentCharacteristics, CompilerDataSegmentIndex, DataSegmentHandle,
    GlobalDataHandle, InterceptHandle, WorkspaceHandle, WorkspaceMessage,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompilerIntrinsicRequest {
    CreateWorkspace {
        name: String,
    },
    DestroyWorkspace {
        workspace: WorkspaceHandle,
    },
    CurrentWorkspace {
        workspace: WorkspaceHandle,
    },
    GetBuildOptions {
        workspace: WorkspaceHandle,
    },
    GetHostBuildOptions,
    SetBuildOptions {
        workspace: WorkspaceHandle,
        options: Box<BuildOptions>,
    },
    AddBuildFile {
        workspace: WorkspaceHandle,
        path: Vec<u8>,
    },
    AddBuildString {
        workspace: WorkspaceHandle,
        destination: jai_base::WorkspaceSourceDestination,
        name: Vec<u8>,
        bytes: Vec<u8>,
        origin: Option<jai_base::SourceOrigin>,
        owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitInstanceFingerprint>>,
    },
    AddLibrarySearchDirectory {
        workspace: WorkspaceHandle,
        path: Vec<u8>,
    },
    AddDataSegment {
        workspace: WorkspaceHandle,
        name: String,
        flags: CompilerDataSegmentCharacteristics,
    },
    AddGlobalData {
        workspace: WorkspaceHandle,
        bytes: Vec<u8>,
        flags: CompilerDataSegmentIndex,
        segment: Option<DataSegmentHandle>,
    },
    BeginIntercept {
        workspace: WorkspaceHandle,
        flags: u64,
    },
    WaitForMessage {
        intercept: InterceptHandle,
    },
    EndIntercept {
        intercept: InterceptHandle,
    },
    SetWorkspaceStatus {
        workspace: WorkspaceHandle,
        status: jai_comptime_protocol::CompilerWorkspaceStatus,
    },
    Report {
        workspace: WorkspaceHandle,
        message: String,
        location: Option<crate::WorkspaceMessageLocation>,
        execution_source: Option<std::sync::Arc<jai_base::SourceOriginSnapshot>>,
        mode: crate::CompilerReportMode,
    },
    CustomLinkComplete {
        workspace: WorkspaceHandle,
        exit_code: i32,
    },
    GetCommandLineArguments,
    SetCommandLineArguments {
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
    },
    GetSourceFiles {
        workspace: WorkspaceHandle,
    },
    GetBasePath,
    GetVersionInfo,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompilerIntrinsicResponse {
    Unit,
    Workspace(WorkspaceHandle),
    Options(Box<BuildOptions>),
    DataSegment {
        handle: DataSegmentHandle,
        will_be_created: bool,
    },
    GlobalData(GlobalDataHandle),
    Intercept(InterceptHandle),
    Message(Option<WorkspaceMessage>),
    SourceFiles {
        files: Vec<Vec<u8>>,
        run_strings: Vec<Vec<u8>>,
    },
    CommandLineArguments {
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
    },
    Bytes(Vec<u8>),
    Text(String),
}
