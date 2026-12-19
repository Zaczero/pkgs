#!/usr/bin/env python3
"""Exercise relocated development archives and public linking on Linux x86-64."""

from __future__ import annotations

import hashlib
import os
import pathlib
import runpy
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
STAGE_DIST = ROOT / 'tools' / 'stage-dist.sh'
LLVM_LICENSE_SHA256 = '3340babe8ac7bc6ae294d93aa01c310a250d43d5b760e5c12954882d4e5c83c7'
STAGE_TIMEOUT_SECONDS = 2400
JAI_TIMEOUT_SECONDS = 180
PROCESS_TERMINATE_GRACE_SECONDS = 0.25
PROCESS_REAP_TIMEOUT_SECONDS = 2

META_TEMPLATE = r"""#import "Basic";
#import "Compiler";
#import "Process";

link_build :: () {
    workspace := compiler_create_workspace("@@WORKSPACE@@");
    options := get_build_options(workspace);
    options.output_type = .@@OUTPUT_TYPE@@;
    options.backend = .LLVM;
    options.os_target = .@@OS@@;
    options.cpu_target = .X64;
@@RUNTIME_SUPPORT@@
    options.use_custom_link_command = true;
    options.output_path = @@OUTPUT_DIRECTORY@@;
    options.output_executable_name = "@@OUTPUT_NAME@@";
    options.entry_point_name = "@@ENTRY@@";
@@TARGET_OPTIONS@@
    set_build_options(options, workspace);
    compiler_begin_intercept(workspace);
    add_build_file(@@SOURCE_FILE@@, workspace);

    compiler_base := compiler_get_base_path();
    lld_path := tprint("%/bin/lld-linux", compiler_base);
    target_filename := tprint("%1%2", options.output_path, options.output_executable_name);
    link_output := @@LINK_OUTPUT@@;
    while true {
        message := compiler_wait_for_message();
        if !message compiler_report("custom link stream closed before COMPLETE");
        if message.workspace != workspace continue;
        if message.kind == .PHASE {
            phase := cast(*Message_Phase) message;
            if phase.phase == .READY_FOR_CUSTOM_LINK_COMMAND {
                print("compiler-home=%\nlld-path=%\nlink-output=%\ncompiler-output=%\nobject-count=%\n",
                      compiler_base, lld_path, link_output, target_filename,
                      phase.compiler_generated_object_files.count);
                if !phase.compiler_generated_object_files.count {
                    write_string("custom-link request has no compiler objects\n", to_standard_error = true);
                    compiler_custom_link_command_is_complete(workspace, 1);
                    continue;
                }

                link_args: [..] string;
                array_add(*link_args, lld_path);
                array_add(*link_args, "-flavor");
                array_add(*link_args, "@@FLAVOR@@");
@@LINK_OPTIONS@@
@@OUTPUT_OPTION@@
@@CRT_START_OBJECTS@@
                for phase.support_object_files array_add(*link_args, it);
                for phase.compiler_generated_object_files array_add(*link_args, it);
                for phase.user_libraries array_add(*link_args, it);
@@SYSTEM_LIBRARY_OPTIONS@@
@@CRT_END_OBJECTS@@

                link_args_view: [] string = link_args;
                result := run_staged_lld(link_args_view);
                print("link-command=%\n", get_quoted_command_string(link_args_view));
                exit_code := result.exit_code;
                failure: string;
                if result.type == .FAILED_TO_LAUNCH {
                    failure = tprint(
                        "cannot launch staged LLD `%`",
                        lld_path,
                    );
                } else if result.type == .SIGNALED {
                    exit_code = 128 + result.signal;
                    failure = tprint(
                        "staged LLD `%` was terminated by signal %",
                        lld_path,
                        result.signal,
                    );
                } else if exit_code != 0 {
                    failure = tprint(
                        "staged LLD `%` exited with status %",
                        lld_path,
                        exit_code,
                    );
                }
                if failure write_string(tprint("%\n", failure), to_standard_error = true);
                print("link-exit=%\n", exit_code);
                compiler_custom_link_command_is_complete(workspace, exit_code);
                continue;
            }
        }
        // ERROR is an observation; both outcomes must reach COMPLETE.
        if message.kind != .COMPLETE continue;
        done := cast(*Message_Complete) message;
        print("completion=%\n", ifx done.error_code == .NONE then "success" else "failure");
        break;
    }
    compiler_end_intercept(workspace);
}

run_staged_lld :: (arguments: [] string) -> Process_Result {
    process_result := run_command(..arguments);
    return process_result;
}

#run link_build();
"""

GNU_SOURCE = """\
#import "Basic";
main :: () -> s32 {
    print("jai-lld-staged-effect\\n");
    return 37;
}
"""


def say(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def run(
    label: str,
    command: list[str],
    cwd: pathlib.Path,
    environment: dict[str, str],
    timeout: int,
) -> subprocess.CompletedProcess[str]:
    say(f'== {label} ==')
    say(f'$ {shlex.join(command)}')
    process: subprocess.Popen[str] | None = None
    try:
        process = subprocess.Popen(
            command,
            cwd=cwd,
            env=environment,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as timeout_error:
        assert process is not None
        stdout, stderr, cleanup_errors = terminate_process_group(process)
        stdout = decode_output(stdout if stdout is not None else timeout_error.stdout)
        stderr = decode_output(stderr if stderr is not None else timeout_error.stderr)
        report_output(stdout, stderr)
        report_cleanup_errors(cleanup_errors)
        failure = AssertionError(f'{label} exceeded {timeout}s: {shlex.join(command)}')
        attach_process_context(failure, command, stdout, stderr, cleanup_errors)
        raise failure from timeout_error
    except BaseException as primary_error:
        if process is not None:
            stdout, stderr, cleanup_errors = terminate_process_group(process)
            stdout = decode_output(stdout)
            stderr = decode_output(stderr)
            report_output(stdout, stderr)
            report_cleanup_errors(cleanup_errors)
            attach_process_context(
                primary_error, command, stdout, stderr, cleanup_errors
            )
        raise

    result = subprocess.CompletedProcess(command, process.returncode, stdout, stderr)
    _, _, cleanup_errors = terminate_process_group(process)
    if cleanup_errors:
        say(f'exit status: {result.returncode}')
        report_output(result.stdout, result.stderr)
        report_cleanup_errors(cleanup_errors)
        failure = AssertionError(
            f'{label} could not clean up command process group: {shlex.join(command)}'
        )
        attach_process_context(
            failure,
            command,
            result.stdout,
            result.stderr,
            cleanup_errors,
            result=result,
        )
        raise failure from cleanup_errors[0]
    say(f'exit status: {result.returncode}')
    report_output(result.stdout, result.stderr)
    return result


def terminate_process_group(
    process: subprocess.Popen[str],
) -> tuple[str | bytes | None, str | bytes | None, list[BaseException]]:
    cleanup_errors: list[BaseException] = []
    stdout: str | bytes | None = None
    stderr: str | bytes | None = None

    def signal_group(number: int) -> None:
        try:
            os.killpg(process.pid, number)
        except ProcessLookupError:
            pass
        except BaseException as error:  # retain the primary failure
            cleanup_errors.append(error)

    def drain(timeout: float, *, required: bool = False) -> bool:
        nonlocal stdout, stderr
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired as error:
            if error.output is not None:
                stdout = error.output
            if error.stderr is not None:
                stderr = error.stderr
            if required:
                cleanup_errors.append(error)
            return False
        except BaseException as error:  # retain the primary failure
            cleanup_errors.append(error)
            return False
        return True

    signal_group(signal.SIGTERM)
    drain(PROCESS_TERMINATE_GRACE_SECONDS)
    signal_group(signal.SIGKILL)
    if not drain(PROCESS_REAP_TIMEOUT_SECONDS, required=True):
        try:
            process.wait(timeout=PROCESS_REAP_TIMEOUT_SECONDS)
        except BaseException as error:  # retain the primary failure
            cleanup_errors.append(error)

    for stream in (process.stdout, process.stderr):
        if stream is not None and not stream.closed:
            try:
                stream.close()
            except BaseException as error:  # retain the primary failure
                cleanup_errors.append(error)
    return stdout, stderr, cleanup_errors


def report_cleanup_errors(errors: list[BaseException]) -> None:
    for error in errors:
        say(f'process-group cleanup failed: {type(error).__name__}: {error}')


def decode_output(output: str | bytes | None) -> str:
    if isinstance(output, bytes):
        return output.decode(errors='replace')
    return output or ''


def report_output(stdout: str, stderr: str) -> None:
    if stdout:
        say(f'stdout:\n{stdout}')
    if stderr:
        say(f'stderr:\n{stderr}')


def attach_process_context(
    error: BaseException,
    command: list[str],
    stdout: str,
    stderr: str,
    cleanup_errors: list[BaseException],
    *,
    result: subprocess.CompletedProcess[str] | None = None,
) -> None:
    error.command = tuple(command)
    error.stdout = stdout
    error.stderr = stderr
    if result is not None:
        error.result = result
    if cleanup_errors:
        error.cleanup_errors = tuple(cleanup_errors)
        error.add_note(
            'process-group cleanup also failed: '
            + '; '.join(f'{type(cause).__name__}: {cause}' for cause in cleanup_errors)
        )


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def clean_environment(root: pathlib.Path, label: str) -> dict[str, str]:
    xdg = root / label / 'xdg'
    home = root / label / 'home'
    temporary = root / label / 'tmp'
    for directory in (
        home,
        temporary,
        xdg / 'config',
        xdg / 'cache',
        xdg / 'data',
        xdg / 'state',
    ):
        directory.mkdir(parents=True, exist_ok=True)
    return {
        'PATH': os.environ['PATH'],
        'HOME': str(home),
        'XDG_CONFIG_HOME': str(xdg / 'config'),
        'XDG_CACHE_HOME': str(xdg / 'cache'),
        'XDG_DATA_HOME': str(xdg / 'data'),
        'XDG_STATE_HOME': str(xdg / 'state'),
        'TMPDIR': str(temporary),
        'LANG': 'C.UTF-8',
        'LC_ALL': 'C.UTF-8',
        'TERM': 'dumb',
        'NO_COLOR': '1',
    }


def assert_stage_rejected(
    label: str,
    stage: pathlib.Path,
    destination: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
    *diagnostic_parts: str,
) -> None:
    destination.mkdir(parents=True)
    sentinel = destination / 'preserve'
    sentinel.write_text('existing destination\n', encoding='utf-8')
    result = run(
        label,
        [str(stage), str(destination), 'gate'],
        cwd,
        environment,
        timeout=30,
    )
    require(result.returncode != 0, f'{label} unexpectedly succeeded')
    require(
        not result.stdout,
        f'{label} wrote a success path to stdout: {result.stdout!r}',
    )
    for part in diagnostic_parts:
        require(part in result.stderr, f'{label} omitted {part!r}: {result.stderr}')
    require(
        sentinel.read_text(encoding='utf-8') == 'existing destination\n',
        f'{label} replaced its existing destination',
    )
    require(
        sorted(path.name for path in destination.iterdir()) == ['preserve'],
        f'{label} changed the existing destination contents',
    )
    say(f'PASS {label}: no staging output; existing destination preserved')


def stage_failure_controls(root: pathlib.Path) -> None:
    stage = STAGE_DIST
    require(
        shutil.which('ld.lld') is not None,
        'PATH must contain ld.lld for the explicit-override no-fallback control',
    )
    cwd = root / 'unrelated-stage-cwd'
    cwd.mkdir()
    failures = root / 'stage-failures'
    failures.mkdir()

    empty_path = failures / 'empty-path'
    empty_path.mkdir()
    bash = shutil.which('bash')
    require(bash is not None, 'Bash is required to run stage-dist.sh')
    (empty_path / 'bash').symlink_to(bash, target_is_directory=False)
    (empty_path / 'python3').symlink_to(sys.executable, target_is_directory=False)
    missing_default_environment = {'PATH': str(empty_path)}
    assert_stage_rejected(
        'missing default LLD',
        stage,
        failures / 'missing-default-destination',
        cwd,
        missing_default_environment,
        'ld.lld',
        'JAI_LLD',
    )

    normal_environment = os.environ.copy()
    normal_environment.pop('JAI_LLD', None)
    missing = 'jai-staged-lld-not-present'
    missing_environment = normal_environment | {'JAI_LLD': missing}
    assert_stage_rejected(
        'missing explicit JAI_LLD command',
        stage,
        failures / 'missing-override-destination',
        cwd,
        missing_environment,
        f"JAI_LLD command '{missing}' was not found on PATH",
        'does not fall back to ld.lld',
    )

    non_executable = failures / 'not-executable'
    non_executable.write_text('not an executable\n', encoding='utf-8')
    non_executable.chmod(0o644)
    assert_stage_rejected(
        'non-executable JAI_LLD',
        stage,
        failures / 'non-executable-destination',
        cwd,
        normal_environment | {'JAI_LLD': str(non_executable)},
        str(non_executable),
        'not executable',
    )

    unsupported = failures / 'unsupported-coff-flavor'
    unsupported.write_text(
        '#!/bin/sh\n'
        'if [ "$1" = "-flavor" ] && [ "$2" = "Gnu" ]; then\n'
        '    echo "test GNU capability"\n'
        '    exit 0\n'
        'fi\n'
        'echo "test provider rejects COFF" >&2\n'
        'exit 41\n',
        encoding='utf-8',
    )
    unsupported.chmod(0o755)
    assert_stage_rejected(
        'unsupported COFF flavor',
        stage,
        failures / 'unsupported-flavor-destination',
        cwd,
        normal_environment | {'JAI_LLD': str(unsupported)},
        str(unsupported),
        '-flavor link --version',
        'exit status 41',
        'test provider rejects COFF',
    )


def meta_source(
    *,
    workspace: str,
    source_file: pathlib.Path,
    output_directory: pathlib.Path,
    output_name: str,
    entry: str,
    output_type: str,
    link_output: str,
    operating_system: str,
    runtime_support: str,
    flavor: str,
    link_options: str,
    output_option: str,
    crt_start_objects: str = '',
    crt_end_objects: str = '',
    system_library_options: str = '',
    target_options: str = '',
) -> str:
    replacements = {
        '@@WORKSPACE@@': workspace,
        '@@SOURCE_FILE@@': jai_string(str(source_file)),
        '@@OUTPUT_DIRECTORY@@': jai_string(str(output_directory) + os.sep),
        '@@OUTPUT_NAME@@': output_name,
        '@@ENTRY@@': entry,
        '@@TARGET_OPTIONS@@': target_options,
        '@@OUTPUT_TYPE@@': output_type,
        '@@LINK_OUTPUT@@': link_output,
        '@@OS@@': operating_system,
        '@@RUNTIME_SUPPORT@@': runtime_support,
        '@@FLAVOR@@': flavor,
        '@@LINK_OPTIONS@@': link_options,
        '@@OUTPUT_OPTION@@': output_option,
        '@@CRT_START_OBJECTS@@': crt_start_objects,
        '@@CRT_END_OBJECTS@@': crt_end_objects,
        '@@SYSTEM_LIBRARY_OPTIONS@@': system_library_options,
    }
    result = META_TEMPLATE
    for key, value in replacements.items():
        result = result.replace(key, value)
    require('@@' not in result, f'unexpanded Jai metaprogram token in {workspace}')
    return result


def jai_string(value: str) -> str:
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'


def write_project(
    root: pathlib.Path,
    *,
    label: str,
    main_source: str,
    build_source: str,
) -> tuple[pathlib.Path, pathlib.Path]:
    project = root / label
    project.mkdir(parents=True)
    entry = project / 'main.jai'
    meta = project / 'build.jai'
    entry.write_text(main_source, encoding='utf-8')
    meta.write_text(build_source, encoding='utf-8')
    return entry, meta


def public_build(
    label: str,
    compiler: pathlib.Path,
    entry: pathlib.Path,
    meta: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    return run(
        label,
        [
            str(compiler),
            'build',
            str(entry),
            '-meta',
            str(meta),
            '-no_cwd',
        ],
        cwd,
        environment,
        timeout=JAI_TIMEOUT_SECONDS,
    )


def output_field(output: str, name: str) -> str:
    prefix = name + '='
    for line in output.splitlines():
        if line.startswith(prefix):
            return line[len(prefix) :]
    raise AssertionError(f'metaprogram did not report {name!r}:\n{output}')


def c_toolchain_file(compiler: str, name: str, cwd: pathlib.Path) -> pathlib.Path:
    result = run(
        f'locate C runtime {name}',
        [compiler, f'-print-file-name={name}'],
        cwd,
        os.environ.copy(),
        timeout=30,
    )
    require(result.returncode == 0, f'`{compiler}` could not locate {name}')
    path = pathlib.Path(result.stdout.strip())
    require(
        path.is_absolute() and path.is_file(), f'`cc` did not resolve {name}: {path}'
    )
    return path.resolve(strict=True)


def assert_public_link_success(
    label: str,
    result: subprocess.CompletedProcess[str],
    home: pathlib.Path,
    flavor: str,
) -> pathlib.Path:
    require(result.returncode == 0, f'{label} failed with status {result.returncode}')
    require(
        output_field(result.stdout, 'compiler-home') == str(home),
        f'{label} used a different compiler home',
    )
    lld = home / 'bin' / 'lld-linux'
    require(
        output_field(result.stdout, 'lld-path') == str(lld),
        f'{label} did not invoke {lld}',
    )
    require(
        int(output_field(result.stdout, 'object-count')) > 0,
        f'{label} received no compiler-generated objects',
    )
    require(
        output_field(result.stdout, 'link-exit') == '0',
        f'{label} did not acknowledge the successful {flavor} link',
    )
    require(
        output_field(result.stdout, 'completion') == 'success',
        f'{label} did not observe successful workspace completion',
    )
    command = shlex.split(output_field(result.stdout, 'link-command'))
    require(
        command[0] == str(lld)
        and any(
            command[index : index + 2] == ['-flavor', flavor]
            for index in range(len(command) - 1)
        ),
        f'{label} did not run the literal staged linker flavor',
    )
    output = pathlib.Path(output_field(result.stdout, 'link-output'))
    require(
        output.is_absolute(), f'{label} reported a non-absolute output path: {output}'
    )
    require(output.is_file(), f'{label} did not produce {output}')
    return output


def run_gnu_workflows(
    cc: str,
    root: pathlib.Path,
    home: pathlib.Path,
) -> None:
    compiler = home / 'bin' / 'jai'
    lld = home / 'bin' / 'lld-linux'
    require(compiler.is_file(), f'compiler is missing: {compiler}')
    require(lld.is_file(), f'staged LLD is missing: {lld}')
    cwd = root / 'unrelated-runtime-cwd'
    cwd.mkdir()
    environment = clean_environment(root, 'positive-cli')

    c_runtime = {
        name: c_toolchain_file(cc, name, cwd)
        for name in (
            'crt1.o',
            'crti.o',
            'crtn.o',
            'ld-linux-x86-64.so.2',
            'libc.so',
            'libgcc.a',
            'libgcc_eh.a',
        )
    }
    glibc_directory = c_runtime['libc.so'].parent
    gcc_directory = c_runtime['libgcc.a'].parent
    crt1 = jai_string(str(c_runtime['crt1.o']))
    crti = jai_string(str(c_runtime['crti.o']))
    crtn = jai_string(str(c_runtime['crtn.o']))
    interpreter = jai_string(str(c_runtime['ld-linux-x86-64.so.2']))
    libc_directory = jai_string(str(glibc_directory))
    gcc_library_directory = jai_string(str(gcc_directory))
    libgcc = jai_string(str(c_runtime['libgcc.a']))
    libgcc_eh = jai_string(str(c_runtime['libgcc_eh.a']))
    gnu_options = f"""
                array_add(*link_args,
                    "--build-id=none",
                    "--gc-sections",
                    "--eh-frame-hdr",
                    "--no-pie",
                    "--dynamic-linker",
                    {interpreter},
                    "-rpath",
                    {libc_directory},
                    "-rpath",
                    {gcc_library_directory},
                    "-L",
                    {libc_directory},
                    "-L",
                    {gcc_library_directory},
                    "-e",
                    "_start",
                );
    """

    def gnu_build(workspace: str, project: str, output: str) -> str:
        return meta_source(
            workspace=workspace,
            source_file=root / project / 'main.jai',
            output_directory=root / project,
            output_name=output,
            entry='main',
            output_type='EXECUTABLE',
            link_output='target_filename',
            operating_system='LINUX',
            runtime_support='options.runtime_support_definitions = .ENTRY_POINT_AND_INIT;',
            flavor='Gnu',
            link_options=gnu_options,
            output_option="""
                    // The compiler publishes the staged executable after acknowledgement.
                    array_add(*link_args, "-o", phase.executable_name);
            """,
            crt_start_objects=f"""
                    array_add(*link_args,
                        {crt1},
                        {crti},
                    );
            """,
            crt_end_objects=f"""
                    array_add(*link_args,
                        {libgcc},
                        {libgcc_eh},
                        {crtn},
                    );
            """,
            system_library_options="""
                    for phase.system_libraries array_add(*link_args, "-l", it);
            """,
        )

    gnu_source = gnu_build('staged-lld-gnu', 'gnu-project', 'gnu-probe')
    gnu_entry, gnu_meta = write_project(
        root,
        label='gnu-project',
        main_source=GNU_SOURCE,
        build_source=gnu_source,
    )
    gnu_result = public_build(
        'public GNU custom-link metaprogram',
        compiler,
        gnu_entry,
        gnu_meta,
        cwd,
        environment,
    )
    gnu_executable = assert_public_link_success(
        'GNU custom link', gnu_result, home, 'Gnu'
    )
    execution = run(
        'execute GNU-linked Jai program',
        [str(gnu_executable)],
        cwd,
        environment,
        timeout=20,
    )
    require(
        execution.returncode == 37,
        f'GNU-linked program returned {execution.returncode}, expected 37',
    )
    require(
        execution.stdout == 'jai-lld-staged-effect\n',
        f'GNU-linked program produced unexpected effect: {execution.stdout!r}',
    )

    lld_mode = stat.S_IMODE(lld.stat().st_mode)
    try:
        lld.chmod(0o644)
        failure_environment = clean_environment(root, 'failed-cli')
        fail_source = gnu_build(
            'staged-lld-missing-launch', 'failed-project', 'must-not-exist'
        )
        fail_entry, fail_meta = write_project(
            root,
            label='failed-project',
            main_source=GNU_SOURCE,
            build_source=fail_source,
        )
        failed = public_build(
            'public workflow with a non-executable copied LLD',
            compiler,
            fail_entry,
            fail_meta,
            cwd,
            failure_environment,
        )
        require(
            failed.returncode != 0, 'non-executable staged LLD unexpectedly completed'
        )
        require(
            str(lld) in failed.stderr and 'cannot launch staged LLD' in failed.stderr,
            f'public launch failure did not name the copied LLD path:\n{failed.stderr}',
        )
        require(
            int(output_field(failed.stdout, 'link-exit')) != 0,
            'the metaprogram did not report failed completion to the compiler',
        )
        require(
            output_field(failed.stdout, 'completion') == 'failure',
            'the metaprogram did not observe the workspace fail after acknowledgement',
        )
        require(
            not (root / 'failed-project' / 'must-not-exist').exists(),
            'failed custom link produced an executable',
        )
    finally:
        lld.chmod(lld_mode)

    say(
        'PASS public GNU launch-failure path: path, failed acknowledgement, and absent output'
    )


def relocate_compiler_home(root: pathlib.Path, home: pathlib.Path) -> pathlib.Path:
    before_move = root / 'compiler-home-before-move'
    after_move = root / 'compiler-home-relocated'

    require(before_move == home, 'staged-home test path changed')
    require(before_move.is_dir(), f'staged compiler home is missing: {before_move}')
    require(
        not after_move.exists(), f'relocation destination already exists: {after_move}'
    )
    shutil.move(str(before_move), str(after_move))
    require(
        not before_move.exists(),
        'old compiler-home prefix still exists after relocation',
    )
    return after_move


def run_public_workflows(root: pathlib.Path, home: pathlib.Path) -> None:
    for flavor in ('Gnu', 'link', 'wasm'):
        result = run(
            f'relocated public LLD {flavor}',
            [str(home / 'bin/lld-linux'), '-flavor', flavor, '--version'],
            root,
            clean_environment(root, 'relocated-lld'),
            timeout=30,
        )
        require(result.returncode == 0, f'relocated LLD rejected {flavor}')
    configured = os.environ.get('CC', 'cc')
    cc = shutil.which(configured)
    require(cc is not None, f'cannot find host C compiler {configured!r}')
    cc = os.path.abspath(cc)
    source = root / 'archive-member.c'
    main = root / 'archive-main.c'
    obj = root / 'archive-member.o'
    archive = root / 'libarchive-control.a'
    executable = root / 'archive-control.exe'
    source.write_text('int archive_witness(void) { return 42; }\n')
    main.write_text(
        'int archive_witness(void); int main(void) { return archive_witness() != 42; }\n'
    )
    environment = clean_environment(root, 'archive-control')
    for label, command in (
        (
            'compile independent archive member',
            [cc, '-c', str(source), '-o', str(obj)],
        ),
        (
            'create relocated archive',
            [str(home / 'bin/llvm-ar'), 'rcsD', str(archive), str(obj)],
        ),
        (
            'link archive with independent linker',
            [cc, str(main), str(archive), '-o', str(executable)],
        ),
        ('run independently linked archive consumer', [str(executable)]),
    ):
        result = run(label, command, root, environment, timeout=30)
        require(result.returncode == 0, f'{label} failed')
    run_gnu_workflows(cc, root, home)
    say(f'PASS public staged GNU acceptance: relocated={home}; exit=37 observed')


def main() -> int:
    with_coff = sys.argv[1:] == ['--with-coff']
    if len(sys.argv) != 1 and not with_coff:
        say('usage: python3 tools/test-staged-lld.py [--with-coff]')
        return 2

    try:
        with tempfile.TemporaryDirectory(prefix='jai-staged-lld-') as temporary:
            root = pathlib.Path(temporary).resolve()
            stage_failure_controls(root)

            before_move = root / 'compiler-home-before-move'
            archive = root / 'compiler-home.tar.xz'
            stage_environment = os.environ.copy()
            stage_environment.pop('JAI_LLD', None)
            result = run(
                'stage compiler home with PATH ld.lld',
                [str(STAGE_DIST), str(before_move), 'gate', '--archive', str(archive)],
                ROOT,
                stage_environment,
                timeout=STAGE_TIMEOUT_SECONDS,
            )
            require(result.returncode == 0, 'stage-dist failed')
            require(
                result.stdout == f'{before_move}\n',
                f'stage-dist stdout was not one tree path: {result.stdout!r}',
            )

            staged_lld = before_move / 'bin' / 'lld-linux'
            source_lld_text = shutil.which('ld.lld')
            require(source_lld_text is not None, 'PATH must provide ld.lld')
            source_lld = pathlib.Path(source_lld_text).resolve(strict=True)
            staged_lld_metadata = staged_lld.lstat()
            require(
                stat.S_ISREG(staged_lld_metadata.st_mode),
                f'staged LLD is not a regular file: {staged_lld}',
            )
            require(
                stat.S_IMODE(staged_lld_metadata.st_mode) == 0o755,
                'staged LLD mode is not 755',
            )
            require(
                hashlib.sha256(staged_lld.read_bytes()).digest()
                == hashlib.sha256(source_lld.read_bytes()).digest(),
                'staged LLD bytes differ from the selected PATH provider',
            )
            license_path = before_move / 'lib' / 'jai' / 'licenses' / 'LLVM.txt'
            require(
                stat.S_ISREG(license_path.lstat().st_mode),
                f'staged LLVM license is not a regular file: {license_path}',
            )
            require(
                hashlib.sha256(license_path.read_bytes()).hexdigest()
                == LLVM_LICENSE_SHA256,
                f'staged LLVM license does not match the versioned 23.1.0 input: {license_path}',
            )
            for flavor in ('Gnu', 'link', 'wasm'):
                version = run(
                    f'staged LLD {flavor} version',
                    [str(staged_lld), '-flavor', flavor, '--version'],
                    ROOT,
                    stage_environment,
                    timeout=20,
                )
                require(version.returncode == 0, f'staged LLD rejected {flavor}')

            shutil.rmtree(before_move)
            with tarfile.open(archive) as distribution:
                distribution.extractall(root, filter='data')
            home = relocate_compiler_home(root, before_move)
            gnu_failed = False
            try:
                run_public_workflows(root, home)
            except (AssertionError, OSError, RuntimeError) as error:
                say(f'FAIL staged GNU acceptance: {error}')
                gnu_failed = True
            coff_status = 0
            if with_coff:
                # Keep command ownership in the individual runners. A wrapper
                # subprocess would not own their separately started groups.
                coff = runpy.run_path(str(ROOT / 'tools' / 'test-staged-lld-coff.py'))
                coff_status = coff['acceptance'](compiler_home=home)
            if gnu_failed or coff_status != 0:
                return 1
    except (AssertionError, OSError, RuntimeError) as error:
        say(f'FAIL staged LLD acceptance: {error}')
        return 1
    say('PASS staged LLD acceptance')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
