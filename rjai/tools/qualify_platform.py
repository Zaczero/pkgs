"""Exercise an installed Jai compiler with a local C library and a foreign workspace.

Use a native developer shell (Unix cc or x64 MSVC with INCLUDE and LIB).
On Windows set CC_x86_64_pc_windows_msvc or CC to one executable (cl or
clang-cl with lld-link); otherwise prefer cl on PATH. With --linux-sysroot,
copy the cross-linked executable back to Linux and use --run-linux there.
No compiler, source tree or peer library is needed for that last step.
"""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HOST = {'linux': 'LINUX', 'win32': 'WINDOWS', 'darwin': 'MACOS'}[sys.platform]
SOURCE = 'client 测试.v1'
ARG = '雪 🚀 "two words"\\'

PEER = """
#ifdef _WIN32
__declspec(dllexport)
#endif
int visit(int (*callback)(int), int value) { return callback(value + 3) + 1; }
"""

BINDING = """
peer :: #library,no_static_library "peer";
visit :: (callback: #type (n: s32) -> s32 #c_call, value: s32) -> s32 #foreign peer;
double_value :: (n: s32) -> s32 #c_call { return n * 2; }
seed :: #run visit(double_value, 17);
#assert seed == 41;
"""

CLIENT = r"""
#import "Basic";
#load "binding.jai";
File :: #import "File";
System :: #import "System";
Platform :: #import "Platform";
check_files :: (marker: string) -> s32 {
    if !File.write_entire_file("stage 雪.bin", marker) return 5;
    data, ok := File.read_entire_file("stage 雪.bin");
    defer free(data);
    if !ok || data != marker return 6;

    // The prefix exists: silently truncating the path would succeed.
    bad, opened := File.read_entire_file("stage 雪.bin\0tail", log_errors = false);
    code, message := System.get_error_value_and_string();
    defer free(message);
    if opened || bad.count != 0 || bad.data != null || !message return 7;
    windows := ifx #compile_time then Platform.HOST_OS == .WINDOWS else OS == .WINDOWS;
    if windows {
        if code != 123 return 8; // ERROR_INVALID_NAME
    } else {
        if code != 22 return 9; // EINVAL
    }
    formatted := System.get_error_string(code);
    defer free(formatted);
    if message != formatted return 10;
    return 0;
}
host_status :: #run check_files("compiler\0host");
#assert host_status == 0;
#add_context bias: s32 = seed;
Access :: enum_flags u32 { READ; WRITE; }
mask :: Access.READ | .WRITE;
#assert type_of(~mask) == Access;
check :: (bits: Access) -> s32 {
    inverse := ~bits;
    #assert type_of(inverse) == Access;
    if cast(u32) inverse != 0xffff_fffc return 0;
    return context.bias;
}
main :: () -> s32 {
    args := get_command_line_arguments();
    if args.count != 3 || args[1] != "" || args[2] != "雪 🚀 \"two words\"\\" return 1;
    local := context;
    local.bias += 1;
    push_context local {
        if check(mask) != 42 return 2;
    }
    if check(mask) != 41 return 3;
    #if NATIVE {
        if visit(double_value, check(mask)) != 89 return 4;
    }
    status := check_files("program\0target");
    if status != 0 return status;
    print("client ok\n");
    return 0;
}
"""


def run(root, *args, env=None, capture=False):
    print(ascii(args), flush=True)
    return subprocess.run(
        args,
        cwd=root,
        env=env,
        check=True,
        timeout=180,
        stdout=subprocess.PIPE if capture else None,
    ).stdout


def check_marker(root, expected):
    path = root / 'stage 雪.bin'
    actual = path.read_bytes()
    if actual != expected:
        raise ValueError(f'expected {expected!r} in stage file, got {actual!r}')
    path.unlink()


def exercise(root, exe):
    output = run(root, exe, '', ARG, capture=True)
    check_marker(root, b'program\0target')
    if output.splitlines() != [b'client ok']:
        raise ValueError(f'unexpected client output: {output!r}')
    print('client ok', flush=True)


def build_peer(root, cpu):
    (root / 'peer.c').write_text(PEER, encoding='ascii')
    if HOST == 'WINDOWS':
        arch = {'X64': 'x86_64', 'ARM64': 'aarch64'}[cpu]
        cc = (
            os.environ.get(f'CC_{arch}_pc_windows_msvc')
            or os.environ.get('CC')
            or shutil.which('cl.exe')
            or 'clang-cl'
        )
        driver = Path(cc).name.lower().removesuffix('.exe')
        if driver not in ('cl', 'clang-cl'):
            raise ValueError(f'expected {arch} cl or clang-cl, got {cc!r}')
        # JAI_LLD may name the GNU driver for the Linux child, not a PE linker.
        flags = ['-fuse-ld=lld'] if driver == 'clang-cl' else []
        run(
            root,
            cc,
            *flags,
            '/nologo',
            '/LD',
            '/MD',
            'peer.c',
            '/Fe:peer.dll',
            '/link',
            '/IMPLIB:peer.lib',
        )
    elif HOST == 'MACOS':
        run(
            root,
            'cc',
            '-dynamiclib',
            'peer.c',
            '-o',
            'peer.dylib',
            '-Wl,-install_name,@executable_path/peer.dylib',
        )
    else:
        run(root, 'cc', '-shared', '-fPIC', 'peer.c', '-o', 'peer.so')


def qualify_native(root, compiler, cpu=None):
    build_peer(root, cpu or 'X64')
    (root / 'binding.jai').write_text(BINDING, encoding='utf-8')
    source = f'{SOURCE}.jai'
    checks = f'#assert OS == .{HOST};\n'
    if cpu:
        checks += f'#assert CPU == .{cpu} && !Platform.IS_CROSS;\n'
    (root / source).write_text(checks + 'NATIVE :: true;\n' + CLIENT, encoding='utf-8')
    run(root, compiler, 'build', source, '-j', '1')
    check_marker(root, b'compiler\0host')
    exercise(root, root / (SOURCE + ('.exe' if HOST == 'WINDOWS' else '')))


def qualify(root, compiler, sysroot, destination):
    qualify_native(root, compiler)

    # The child has a different OS. Only #run needs the host library; the
    # target must not acquire a runtime dependency on it.
    target = 'WINDOWS' if HOST == 'LINUX' else 'LINUX'
    kind = 'EXECUTABLE' if sysroot else 'OBJECT_FILE'
    name = 'child 雪'
    meta = f'''
#import "Compiler";
#assert OS == .{HOST};
#run {{
    w := compiler_create_workspace();
    o := get_build_options(w);
    o.os_target = .{target};
    o.cpu_target = .X64;
    o.output_type = .{kind};
    o.output_executable_name = "{name}";
    o.append_executable_filename_extension = true;
    set_build_options(o, w);
    add_build_file("child.jai", w);
}}
'''
    (root / 'build.jai').write_text(meta, encoding='utf-8')
    child = f'#assert OS == .{target} && CPU == .X64;\nNATIVE :: false;\n' + CLIENT
    (root / 'child.jai').write_text(child, encoding='utf-8')
    env = os.environ.copy()
    if sysroot:
        env['JAI_LINUX_X64_SYSROOT'] = str(sysroot.resolve(strict=True))
    run(root, compiler, 'meta', 'build.jai', '-j', '1', env=env)
    check_marker(root, b'compiler\0host')
    if target == 'WINDOWS':
        header = (root / (name + '.obj')).read_bytes()[:20]
        if (
            len(header) != 20
            or not header.startswith(b'\x64\x86')
            or header[2:4] == b'\0\0'
        ):
            raise ValueError('expected x64 COFF object')
        return
    artifact = root / (name if sysroot else name + '.o')
    header = artifact.read_bytes()[:20]
    kinds = (2, 3) if sysroot else (1,)
    if not (
        header.startswith(b'\x7fELF\x02\x01')
        and header[18:] == b'>\0'
        and int.from_bytes(header[16:18], 'little') in kinds
    ):
        raise ValueError(f'unexpected ELF header: {header!r}')
    if sysroot:
        with artifact.open('rb') as src, destination.open('xb') as dst:
            shutil.copyfileobj(src, dst)
        print('Linux executable written; runtime check pending', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('compiler', nargs='?', type=Path, help='path to installed jai')
    parser.add_argument('--linux-sysroot', type=Path)
    parser.add_argument(
        '--export-linux', type=Path, help='new output path for Linux x64'
    )
    parser.add_argument(
        '--run-linux', type=Path, help='run transferred executable after chmod +x'
    )
    args = parser.parse_args()
    if args.run_linux:
        if HOST != 'LINUX' or args.compiler or args.linux_sysroot or args.export_linux:
            parser.error('--run-linux is standalone on Linux')
        # Never create files alongside a transferred executable.
        with tempfile.TemporaryDirectory(prefix='jai 雪 ') as folder:
            exercise(Path(folder), args.run_linux.resolve(strict=True))
        return
    if not args.compiler or bool(args.linux_sysroot) != bool(args.export_linux):
        parser.error('provide compiler [--linux-sysroot DIR --export-linux FILE]')
    if HOST == 'LINUX' and args.linux_sysroot:
        parser.error('Linux cross-link requires a non-Linux host')
    with tempfile.TemporaryDirectory(prefix='jai 雪 ') as folder:
        qualify(
            Path(folder).resolve(),
            args.compiler.resolve(strict=True),
            args.linux_sysroot,
            args.export_linux,
        )
    print('platform build checks passed')


if __name__ == '__main__':
    main()
