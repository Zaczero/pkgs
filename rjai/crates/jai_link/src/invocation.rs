//! Running linker processes, draining their output, and owning response files.

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::{
    CleanupCause, CleanupOperation, FileCustody, LinkControl, LinkError, RetainedPathKind,
};

mod child;
mod response;

use child::{LinkerChild, PreparedChild, spawn_prepared_tool};
#[cfg(all(test, unix))]
pub(crate) use response::RESPONSE_FILE_THRESHOLD;
pub(crate) use response::ResponseFileSyntax;
use response::exceeds_command_budget;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stream {
    Stdout,
    Stderr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkerProcessEvent {
    Starting(String),
    Finished(Duration),
}

static LINK_INPUT_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn invoke_linker(
    executable: &Path,
    output_path: &Path,
    arguments: &[OsString],
    observer: &mut Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>>,
) -> Result<(), LinkError> {
    let control = LinkControl {
        observer: observer.as_mut().map(|observer| {
            &mut **observer as &mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>
        }),
        ..LinkControl::default()
    };
    invoke_linker_with_control(executable, output_path, None, arguments, control)
}

pub(crate) fn invoke_linker_with_control(
    executable: &Path,
    output_path: &Path,
    flavor: Option<&str>,
    arguments: &[OsString],
    control: LinkControl<'_>,
) -> Result<(), LinkError> {
    invoke_linker_with_response_syntax(
        executable,
        output_path,
        flavor,
        ResponseFileSyntax::HostDefault,
        arguments,
        control,
    )
}

pub(crate) fn invoke_linker_with_response_syntax(
    executable: &Path,
    output_path: &Path,
    flavor: Option<&str>,
    syntax: ResponseFileSyntax,
    arguments: &[OsString],
    mut control: LinkControl<'_>,
) -> Result<(), LinkError> {
    control.check_admission()?;
    let response_file = if exceeds_command_budget(executable, flavor, arguments) {
        Some(write_response_file_with_custody(
            output_path,
            arguments,
            syntax,
            control.files.clone(),
        )?)
    } else {
        None
    };
    let mut command_arguments = if let Some(response_file) = response_file.as_ref() {
        let mut argument = OsString::from("@");
        argument.push(response_file.path());
        vec![argument]
    } else {
        arguments.to_vec()
    };

    // Multicall LLD chooses a flavor before expanding response files.
    if let Some(flavor) = flavor {
        command_arguments.splice(0..0, [OsString::from("-flavor"), OsString::from(flavor)]);
    }
    let result = invoke_output_tool(
        executable,
        output_path,
        &command_arguments,
        control.reborrow(),
    );
    drop(response_file);
    let result = result.and_then(|value| {
        control.check_admission()?;
        Ok(value)
    });
    finish_result(result, &control.files)
}

#[cfg(all(test, unix))]
pub(crate) fn invoke_process(
    executable: &Path,
    output_path: &Path,
    arguments: &[OsString],
    observer: &mut Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>>,
) -> Result<(), LinkError> {
    invoke_process_with_capture(
        executable,
        output_path,
        arguments,
        observer,
        read_pipe_chunk,
    )
}

#[cfg(all(test, unix))]
fn invoke_process_with_capture(
    executable: &Path,
    output_path: &Path,
    arguments: &[OsString],
    observer: &mut Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>>,
    read_chunk: impl FnMut(Stream, &mut dyn io::Read, &mut [u8]) -> io::Result<usize>,
) -> Result<(), LinkError> {
    invoke_process_with_spawn(
        executable,
        output_path,
        arguments,
        observer,
        spawn_process,
        read_chunk,
    )
}

#[cfg(all(test, unix))]
fn invoke_process_with_spawn(
    executable: &Path,
    output_path: &Path,
    arguments: &[OsString],
    observer: &mut Option<&mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>>,
    spawn_child: impl FnOnce(&Path, &[OsString]) -> io::Result<PreparedChild>,
    read_chunk: impl FnMut(Stream, &mut dyn io::Read, &mut [u8]) -> io::Result<usize>,
) -> Result<(), LinkError> {
    let control = LinkControl {
        observer: observer.as_mut().map(|observer| {
            &mut **observer as &mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>
        }),
        ..LinkControl::default()
    };
    invoke_captured_tool_with_spawn(
        executable,
        arguments,
        control,
        StdoutRole::Diagnostic,
        spawn_child,
        read_chunk,
        |output| validate_output(executable, output_path, arguments, output),
    )
}

pub(crate) fn invoke_output_tool(
    executable: &Path,
    output_path: &Path,
    arguments: &[OsString],
    control: LinkControl<'_>,
) -> Result<(), LinkError> {
    invoke_captured_tool(executable, arguments, control, |output| {
        validate_output(executable, output_path, arguments, output)
    })
}

fn validate_output(
    executable: &Path,
    output_path: &Path,
    arguments: &[OsString],
    output: Output,
) -> Result<(), LinkError> {
    require_success(executable, arguments, &output, None)?;
    if !crate::path_is_file(output_path)? {
        return Err(LinkError::MissingOutput(output_path.to_owned()));
    }
    Ok(())
}

pub(crate) fn require_success(
    executable: &Path,
    arguments: &[OsString],
    output: &Output,
    host_input: Option<&str>,
) -> Result<(), LinkError> {
    if output.status.success() {
        return Ok(());
    }
    let tool = tool_name(executable);
    let command = command_string(executable, arguments);
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    Err(match host_input {
        Some(input) => LinkError::HostCompilerFailed {
            tool,
            input: input.into(),
            status: output.status,
            command,
            stderr,
        },
        None => LinkError::Failed {
            tool,
            command,
            stderr,
        },
    })
}

enum StdoutRole {
    Diagnostic,
    Query,
}

/// Query stdout is one path or target spelling, never a partial diagnostic.
pub(crate) fn invoke_query<T>(
    executable: &Path,
    arguments: &[OsString],
    control: LinkControl<'_>,
    complete: impl FnOnce(Output) -> Result<T, LinkError>,
) -> Result<T, LinkError> {
    invoke_captured_tool_with_spawn(
        executable,
        arguments,
        control,
        StdoutRole::Query,
        spawn_process,
        read_pipe_chunk,
        complete,
    )
}

pub(crate) fn invoke_captured_tool<T>(
    executable: &Path,
    arguments: &[OsString],
    control: LinkControl<'_>,
    complete: impl FnOnce(Output) -> Result<T, LinkError>,
) -> Result<T, LinkError> {
    invoke_captured_tool_with_spawn(
        executable,
        arguments,
        control,
        StdoutRole::Diagnostic,
        spawn_process,
        read_pipe_chunk,
        complete,
    )
}

fn invoke_captured_tool_with_spawn<T>(
    executable: &Path,
    arguments: &[OsString],
    mut control: LinkControl<'_>,
    role: StdoutRole,
    spawn_child: impl FnOnce(&Path, &[OsString]) -> io::Result<PreparedChild>,
    mut read_chunk: impl FnMut(Stream, &mut dyn io::Read, &mut [u8]) -> io::Result<usize>,
    complete: impl FnOnce(Output) -> Result<T, LinkError>,
) -> Result<T, LinkError> {
    let command = command_string(executable, arguments);
    let admission = control.prepare_group()?;
    let child = spawn_child(executable, arguments).map_err(|error| LinkError::Spawn {
        tool: tool_name(executable),
        message: error.to_string(),
    })?;
    let mut child = LinkerChild::new(child, admission, control.files.clone());
    let started = Instant::now();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if let Some(observer) = control.observer.as_mut()
            && let Err(message) = (**observer)(LinkerProcessEvent::Starting(command.clone()))
        {
            return Err(LinkError::Driver {
                operation: "write linker report",
                message,
            });
        }

        let process_result = child
            .collect(executable, role, &mut read_chunk)
            .and_then(|output| {
                if child.was_force_terminated(output.status) {
                    return Err(LinkError::Cancelled);
                }
                if output.status.success() {
                    control.check_admission()?;
                }
                let result = complete(output);
                if result.is_ok() {
                    control.check_admission()?;
                }
                result
            });

        match control.observer.as_mut() {
            None => process_result,
            Some(observer) => {
                let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    (**observer)(LinkerProcessEvent::Finished(started.elapsed()))
                }));
                match (process_result, finished) {
                    (Err(error), Ok(Err(message))) => Err(LinkError::FinishedObserverFailure {
                        primary: Box::new(error),
                        message,
                    }),
                    (Err(error), _) => Err(error),
                    (Ok(value), Ok(Ok(()))) => Ok(value),
                    (Ok(_), Ok(Err(message))) => Err(LinkError::Driver {
                        operation: "write linker report",
                        message,
                    }),
                    (Ok(_), Err(payload)) => std::panic::resume_unwind(payload),
                }
            },
        }
    }));
    drop(child);
    match result {
        Ok(result) => {
            let result = result.and_then(|value| {
                control.check_admission()?;
                Ok(value)
            });
            finish_result(result, &control.files)
        },
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

fn spawn_process(executable: &Path, arguments: &[OsString]) -> io::Result<PreparedChild> {
    spawn_prepared_tool(executable, arguments, Stdio::null())
}

fn finish_result<T>(result: Result<T, LinkError>, files: &FileCustody) -> Result<T, LinkError> {
    let report = files.snapshot();
    match result {
        Err(error) => Err(error.with_cleanup(report)),
        Ok(_) if report.unknown.is_some() => Err(LinkError::Driver {
            operation: "settle tool custody",
            message: "tool completed while producer custody remained unknown".into(),
        }
        .with_cleanup(report)),
        Ok(value) => Ok(value),
    }
}

fn read_pipe_chunk(
    _stream: Stream,
    reader: &mut dyn io::Read,
    buffer: &mut [u8],
) -> io::Result<usize> {
    reader.read(buffer)
}

fn tool_name(executable: &Path) -> String {
    executable
        .to_str()
        .map_or_else(|| format!("{executable:?}"), str::to_owned)
}

fn process_operation_error(
    executable: &Path,
    operation: &'static str,
    message: impl std::fmt::Display,
) -> LinkError {
    LinkError::Driver {
        operation,
        message: format!("{}: {message}", executable.display()),
    }
}

pub(super) struct LinkInputPath {
    role: RetainedPathKind,
    path: PathBuf,
    files: FileCustody,
}

impl LinkInputPath {
    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for LinkInputPath {
    fn drop(&mut self) {
        if self.files.is_unknown() {
            self.files.retain(self.path.clone(), self.role);
            return;
        }
        let (operation, result) = match self.role {
            RetainedPathKind::GeneratedDirectory => (
                CleanupOperation::RemoveGeneratedDirectory,
                std::fs::remove_dir(&self.path),
            ),
            RetainedPathKind::GeneratedFile => (
                CleanupOperation::RemoveGeneratedFile,
                std::fs::remove_file(&self.path),
            ),
            RetainedPathKind::Response => (
                CleanupOperation::RemoveResponse,
                std::fs::remove_file(&self.path),
            ),
        };
        if let Err(error) = result {
            self.files
                .record_cleanup(CleanupCause::io(operation, &error).at_resource(&self.path));
        }
    }
}

/// The file must be released before its containing directory.
pub(super) struct LinkInputArchive {
    pub(super) file: LinkInputPath,
    _directory: LinkInputPath,
}

/// LLD uses the archive basename for --exclude-libs. Isolate name collisions
/// with a fresh directory, not by changing the name seen by the linker.
pub(super) fn write_generated_archive(
    output: &Path,
    archive: &Path,
    contents: &[u8],
    files: FileCustody,
) -> Result<LinkInputArchive, LinkError> {
    let name = archive.file_name().expect("selected runtime archive file");
    let path = link_input_path(output, "archive");
    std::fs::create_dir(&path).map_err(|error| LinkError::Driver {
        operation: "create linker input directory",
        message: format!("{}: {error}", path.display()),
    })?;
    let directory = LinkInputPath {
        role: RetainedPathKind::GeneratedDirectory,
        path,
        files: files.clone(),
    };
    let file = create_link_input_file(
        directory.path().join(name),
        contents,
        |file, contents| file.write_all(contents),
        files,
        RetainedPathKind::GeneratedFile,
    )?;
    Ok(LinkInputArchive {
        file,
        _directory: directory,
    })
}

#[cfg(all(test, unix))]
fn write_response_file(
    output_path: &Path,
    arguments: &[OsString],
) -> Result<LinkInputPath, LinkError> {
    write_response_file_with_custody(
        output_path,
        arguments,
        ResponseFileSyntax::Gnu,
        FileCustody::default(),
    )
}

fn link_input_path(output_path: &Path, suffix: &str) -> PathBuf {
    let parent = output_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let sequence = LINK_INPUT_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut name = OsString::from(".");
    name.push(
        output_path
            .file_name()
            .unwrap_or_else(|| std::ffi::OsStr::new("jai-link")),
    );
    name.push(format!(".{}.{sequence}.{suffix}", std::process::id()));
    parent.join(name)
}

pub(super) fn write_generated_input(
    output_path: &Path,
    suffix: &str,
    contents: &[u8],
    files: FileCustody,
) -> Result<LinkInputPath, LinkError> {
    create_link_input_file(
        link_input_path(output_path, suffix),
        contents,
        |file, contents| file.write_all(contents),
        files,
        RetainedPathKind::GeneratedFile,
    )
}

fn write_response_file_with_custody(
    output_path: &Path,
    arguments: &[OsString],
    syntax: ResponseFileSyntax,
    files: FileCustody,
) -> Result<LinkInputPath, LinkError> {
    let path = link_input_path(output_path, "rsp");
    let contents = syntax
        .render(arguments)
        .map_err(|error| LinkError::ResponseFile {
            path: path.clone(),
            message: error.to_string(),
        })?;

    create_link_input_file(
        path,
        &contents,
        |file, contents| file.write_all(contents),
        files,
        RetainedPathKind::Response,
    )
}

#[cfg(test)]
fn create_response_file(path: PathBuf, contents: &[u8]) -> Result<LinkInputPath, LinkError> {
    create_response_file_with(path, contents, |file, contents| file.write_all(contents))
}

#[cfg(test)]
fn create_response_file_with(
    path: PathBuf,
    contents: &[u8],
    write_contents: impl FnOnce(&mut std::fs::File, &[u8]) -> io::Result<()>,
) -> Result<LinkInputPath, LinkError> {
    create_link_input_file(
        path,
        contents,
        write_contents,
        FileCustody::default(),
        RetainedPathKind::Response,
    )
}

fn create_link_input_file(
    path: PathBuf,
    contents: &[u8],
    write_contents: impl FnOnce(&mut std::fs::File, &[u8]) -> io::Result<()>,
    files: FileCustody,
    role: RetainedPathKind,
) -> Result<LinkInputPath, LinkError> {
    let failure = |path: &Path, error: io::Error| {
        if role == RetainedPathKind::Response {
            LinkError::ResponseFile {
                path: path.to_owned(),
                message: error.to_string(),
            }
        } else {
            LinkError::Driver {
                operation: "write generated linker input",
                message: format!("{}: {error}", path.display()),
            }
        }
    };
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| failure(&path, error))?;
    let input_file = LinkInputPath {
        path,
        role,
        files: files.clone(),
    };
    let write_result = {
        let mut file = file;
        write_contents(&mut file, contents)
    };
    if let Err(error) = write_result {
        let error = failure(&input_file.path, error);
        drop(input_file);
        return Err(error.with_cleanup(files.snapshot()));
    }
    Ok(input_file)
}

pub(crate) fn command_string(tool: &Path, arguments: &[OsString]) -> String {
    std::iter::once(tool.as_os_str())
        .chain(arguments.iter().map(OsString::as_os_str))
        .map(|part| format!("{part:?}"))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
#[path = "invocation/tests.rs"]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;
