#!/usr/bin/env bash
# Qualify a fresh archive. On x64, prepare external C witnesses before entering
# an empty-root namespace. ARM64 runs native probes with the ordinary system SDK.
# Usage: qualify-release.sh ARCHIVE NEW_WORK_DIR COMPILER_SHA LLVM_BIN HOST_LIB_DIR
# On x64, HOST_LIB_DIR contains x86_64-linux-gnu/ and gcc/ (e.g. /usr/lib on Jammy).
# JAI_QUALIFY_CC selects the external host fixture compiler (default: cc).
set -euo pipefail
if [[ $# != 5 || ! $3 =~ ^[0-9a-f]{64}$ ]]; then
    echo "usage: $0 ARCHIVE NEW_WORK_DIR COMPILER_SHA LLVM_BIN HOST_LIB_DIR" >&2
    exit 2
fi
repo=$(cd -- "${BASH_SOURCE[0]%/*}/../.." && pwd)
archive=$(realpath -e "$1")
work=$(realpath -m "$2")
compiler_sha=$3
llvm=$(realpath -e "$4")
host_lib=$(realpath -e "$5")
mkdir "$work"
mkdir "$work/"{unpack,project,qa,away}
# Preserve archived public modes even when the caller runs under a strict umask.
(umask 022 && tar -xJpf "$archive" -C "$work/unpack")
version=$(<"$repo/VERSION")
release=$(python3 "$repo/tools/release_name.py")
install="$work/unpack/$release"
printf '%s  %s\n' "$compiler_sha" "$install/bin/jai" | sha256sum --check
python3 "$repo/tools/stage_dist.py" --preflight-release "$install"
chmod -R a-w "$install"
project="$work/project"
cp "$repo/crates/jai_driver/tests/hello.jai" "$project/hello.jai"
cp "$repo/crates/jai_driver/tests/foreign_abi."{jai,c} "$project/"
cp "$repo/crates/jai_native_providers/tests/fixtures/use_bundled.jai" "$project/"
cp "$repo/tools/linux-ci/fixtures/"{multi.jai,runtime.jai,memory64.cjs,meta.jai,call.jai,peer.h,peer.c} "$project/"
mkdir "$project/bindings"
fixture_cc=${JAI_QUALIFY_CC:-cc}
"$fixture_cc" -c "$project/peer.c" -o "$project/bindings/peer.o"
"$llvm/llvm-ar" rcsD "$project/bindings/libprobe.a" "$project/bindings/peer.o"
cp "$project/"{peer.h,call.jai} "$project/bindings/"
# Exercise the very same header selection in the compiler and in a native
# child. Neither caller should need to name the parser or its resource dir.
cat >"$project/bindings/generator.jai" <<'JAI'
#import "Basic";
#import "Bindings_Generator";
generate :: () -> bool {
    options: Generate_Bindings_Options;
    options.use_host_system_include_fallback = false;
    options.add_generator_command = false;
    array_add(*options.source_files, "peer.h");
    array_add(*options.libraries, .{identifier = "probe", filename = "libprobe.a"});
    array_add(*options.library_search_paths, ".");
    return generate_bindings(options, "generated.jai");
}
JAI
printf '%s\n' '#load "generator.jai";' '#assert #run generate();' >"$project/bindings/generate.jai"
printf '%s\n' '#load "generator.jai";' 'main :: () { if !generate() exit(1); }' >"$project/bindings/generate-native.jai"

if [[ $(uname -m) == aarch64 ]]; then
    node=$(command -v node)
    cd "$project"
    # No build overrides, LLVM tree or Rust toolchain on the consumer PATH.
    native=(env -i HOME="$work/away" PATH=/usr/bin:/bin LANG=C.UTF-8 "$install/bin/jai")
    description=$("${native[@]}" --version)
    printf '%s\n' "$description"
    [[ $description == "RJAI $version" ]]
    "${native[@]}" run hello.jai --quiet | cmp - <(printf 'Hello, world!\n')
    for flag in -release -release_debug; do
        "${native[@]}" run hello.jai --quiet "$flag" | cmp - <(printf 'Hello, world!\n')
    done
    "${native[@]}" run use_bundled.jai --quiet | cmp - <(printf 'stb image/read/resize/write and FreeType passed\n')
    "${native[@]}" build runtime.jai --quiet -target wasm64 -o runtime.wasm
    "$node" memory64.cjs runtime.wasm 'runtime memory64 ok' grow
    cd bindings
    "${native[@]}" check generate.jai --quiet
    "${native[@]}" run call.jai --quiet | cmp - <(printf 'generated binding: 42\n')
    # Rename within the same parent: the read-only directory cannot update ../.
    moved="$work/unpack/Jai 雪"
    mv "$install" "$moved"
    mv generated.jai generated-ctfe.jai
    env -i HOME="$work/away" PATH="$moved/bin:/usr/bin:/bin" LANG=C.UTF-8 jai run generate-native.jai --quiet
    cmp generated-ctfe.jai generated.jai
    mv "$moved" "$install"
    exit 0
fi

# Keep the release ABI check separate from runtime execution (which can
# be skipped on a machine without QEMU). Reject stale CRT-bearing DSOs.
for shared in "$install"/modules/*/providers/linux-aarch64-gnu/*.so; do
    readelf -Ws "$shared" >"$work/arm-symbols"
    if grep -E 'crtstuff\.c|register_tm_clones|frame_dummy|__gcc_personality|_Unwind_' "$work/arm-symbols"; then
        echo "unexpected GNU runtime code in $shared" >&2
        exit 1
    fi
done
cat >"$project/worker.jai" <<'JAI'
#import "Basic";
#import "Thread";
worker :: (t: *Thread) -> s64 { return ifx talloc(20000) then 19 else 0; }
main :: () {
    t: Thread;
    assert(thread_init(*t, worker));
    defer thread_deinit(*t);
    assert(thread_start(*t));
    assert(thread_is_done(*t, 3000));
    assert(t.return_value == 19);
    print("worker %\n", t.return_value);
}
JAI
cat >"$project/mismatch.jai" <<'JAI'
one :: (a: u8) #no_context {}
main :: () {
    n: s64 = 256;
    one(n + n);
}
JAI
cat >"$project/base.jai" <<'JAI'
#import "Basic";
#import "Compiler";
#run { print("%\n", compiler_get_base_path()); }
main :: () {}
JAI
# Rehome the test tools' host libraries, without exposing them to the product.
# Per-tool loader arguments avoid mixing these libraries into the guest runtime.
qa_tool() {
    local name=$1 executable loader prefix
    executable=$(realpath "$2")
    prefix="$work/qa/$name"
    mkdir -p "$prefix/lib"
    loader=$(patchelf --print-interpreter "$executable")
    cp -L "$executable" "$prefix/$name"
    cp -L "$loader" "$prefix/loader"
    "$loader" --list "$executable" >"$prefix/libs"
    local path
    while IFS= read -r path; do cp -L "$path" "$prefix/lib/"; done < <(awk '$2 == "=>" && $3 ~ /^\// { print $3 }' "$prefix/libs")
}
qa_tool node "$(command -v node)"
if command -v qemu-aarch64 >/dev/null; then
    qa_tool qemu "$(command -v qemu-aarch64)"
    # Guest thread exit can load the host unwinder on demand.
    if [[ ! -e $work/qa/qemu/lib/libgcc_s.so.1 ]]; then
        cp -L "$host_lib/x86_64-linux-gnu/libgcc_s.so.1" "$work/qa/qemu/lib/"
    fi
fi
# Only the debugger case gets a PATH. Use the installed jai-gdb entry
# point: generated programs deliberately do not auto-load Python scripts.
mkdir -p "$work/qa/gdb/bin"
for tool in bash dirname readlink gdb; do
    cp -L "$(command -v "$tool")" "$work/qa/gdb/bin/$tool"
done
qa_tool bash "$(command -v bash)"
gdb_data="$(dirname "$(dirname "$(realpath "$(command -v gdb)")")")/share/gdb"
python_stdlib=$(gdb -nx -batch -ex 'python import sysconfig; print(sysconfig.get_path("stdlib"))')
cp -aL "$gdb_data" "$work/qa/gdb/data"
mkdir -p "$work/qa/gdb/python/lib"
cp -aL "$python_stdlib" "$work/qa/gdb/python/lib/"

mkdir "$project/"{x64,arm64,wasm}
cp "$project/foreign_abi.jai" "$project/x64/"
cp "$project/foreign_abi.jai" "$project/arm64/"
"$fixture_cc" -c "$project/foreign_abi.c" -o "$project/x64/peer.o"
"$llvm/llvm-ar" rcsD "$project/x64/libpeer.a" "$project/x64/peer.o"
cat >"$project/origin.jai" <<'JAI'
#import "Basic";
Generator :: #import "Bindings_Generator";
main :: () {
    home := Generator.parser_compiler_home();
    print("%\n", ifx home else "detached");
}
JAI
cat >"$project/replace.jai" <<'JAI'
#import "Basic";
#import "POSIX";
main :: () {
    args: [2] *u8;
    args[0] = "./origin";
    execv(args[0], args.data);
    exit(77);
}
JAI

# This controller runs outside the namespace; all installed programs,
# detached executables, debuggers and runtime probes run inside it.
mounts=(--unshare-all --die-with-parent --clearenv --setenv LC_ALL C --setenv HOME /tmp
    --setenv PATH '' --proc /proc --dev /dev --tmpfs /tmp
    --ro-bind "$host_lib/x86_64-linux-gnu" /usr/lib/x86_64-linux-gnu
    --symlink /usr/lib/x86_64-linux-gnu /lib/x86_64-linux-gnu
    --symlink /usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 /lib64/ld-linux-x86-64.so.2
    --ro-bind "$work/qa" /qa)
use_install() {
    product=(--ro-bind "$install" "$1" --bind "$project" /project)
    jai="$1/bin/jai"
}
prefix="/opt/$release"
use_install "$prefix"
host_cc=(--ro-bind "$llvm/clang-23" /bin/cc --ro-bind "$host_lib/gcc" /usr/lib/gcc --setenv PATH /bin)
box() { bwrap "${mounts[@]}" "$@"; }
exact() {
    local expected=$1
    shift
    "$@" >"$work/stdout" 2>"$work/stderr" || { cat "$work/"{stdout,stderr}; return 1; }
    cat "$work/"{stdout,stderr}
    printf '%s\n' "$expected" | cmp - "$work/stdout"
    test ! -s "$work/stderr"
}
node_in_box() { box "${product[@]}" --chdir /project /qa/node/loader --library-path /qa/node/lib /qa/node/node "$@"; }
without_cc() { box "${product[@]}" --chdir /project "$jai" "$@"; }
with_cc() { box "${product[@]}" "${host_cc[@]}" --chdir /project "$jai" "$@"; }
isolation() {
    # Expand these variables in the guest Bash, not in this controller.
    # shellcheck disable=SC2016
    box "${product[@]}" /qa/bash/loader --library-path /qa/bash/lib /qa/bash/bash -c '
        [[ -z $PATH && ! -e /nix/store && ! -e /bin/cc && ! -e /usr/lib/gcc && ! -v CC && ! -v LIBCLANG_PATH ]] || exit 1
        while IFS= read -r mount; do
            read -ra fields <<<"$mount"
            [[ ${fields[4]} != /nix/store && ${fields[4]} != /nix/store/* ]] || exit 1
            if [[ ${fields[4]} == "$1" ]]; then
                [[ ,${fields[5]}, == *,ro,* ]] || exit 1
                readonly_mount=1
            fi
            printf "%s\n" "$mount"
        done </proc/self/mountinfo
        [[ $readonly_mount == 1 ]]
    ' bash "$prefix"
    sha256sum "$archive" "$install/bin/jai"
    readelf -Wd "$install/bin/jai"
    description=$(without_cc --version)
    echo "$description"
    [[ $description == "RJAI $version" ]]
    exact "$prefix" without_cc check base.jai --quiet
    for flavor in Gnu link wasm; do
        box "${product[@]}" "$prefix"/bin/lld-linux -flavor "$flavor" --version
    done
    box "${product[@]}" "$prefix"/bin/llvm-ar --version
    node_in_box --version
}
x64() {
    # The installed linker still needs the host C startup and support files.
    local status=0
    without_cc build hello.jai --quiet -o no-kit >"$work/no-kit.out" 2>"$work/no-kit.err" || status=$?
    cat "$work/no-kit.err"
    [[ $status == 1 && ! -s $work/no-kit.out && ! -e $project/no-kit ]]
    grep -F 'install a host C development kit' "$work/no-kit.err"
    exact 'Hello, world!' with_cc run hello.jai --quiet
    for flag in -g -release -release_debug; do
        with_cc build hello.jai --quiet "$flag" -o "hello$flag"
        exact 'Hello, world!' box "${product[@]}" "/project/hello$flag"
    done
    # Inspect the linked runtime too: a v2-built support archive previously
    # introduced POPCNT even when the program requested the v1 baseline.
    with_cc build hello.jai --quiet -target-cpu x86-64 -o hello-v1
    exact 'Hello, world!' box "${product[@]}" /project/hello-v1
    objdump -d "$project/hello-v1" >"$work/hello-v1.asm"
    if grep -E '[[:space:]]popcnt[[:space:]]' "$work/hello-v1.asm"; then
        echo 'unexpected POPCNT in the baseline x86-64 executable' >&2
        return 1
    fi
    with_cc build x64/foreign_abi.jai --quiet -o x64/abi
    exact 'C ABI ok' box "${product[@]}" /project/x64/abi
    with_cc build use_bundled.jai --quiet -o providers-x64
    exact 'stb image/read/resize/write and FreeType passed' box "${product[@]}" /project/providers-x64
}
metaprogram() {
    with_cc meta meta.jai --quiet -o guest -- 30.14
    exact 'guest 30.14' box "${product[@]}" /project/guest
}
diagnostics() {
    local status=0
    without_cc check mismatch.jai --color always >"$work/ansi.out" 2>"$work/ansi.err" || status=$?
    cat "$work/ansi.err"
    [[ $status == 1 && ! -s $work/ansi.out ]]
    grep -F $'\033[' "$work/ansi.err"
    status=0
    without_cc check mismatch.jai --diagnostics-jsonl-v1 >"$project/diagnostics.jsonl" 2>"$work/jsonl.err" || status=$?
    cat "$work/jsonl.err"
    [[ $status == 1 && ! -s $work/jsonl.err ]]
    node_in_box -e '
        const assert = require("node:assert/strict");
        const lines = require("node:fs").readFileSync("diagnostics.jsonl", "utf8").trim().split("\n").map(line => JSON.parse(line));
        assert(lines.every(line => line.format === "jai-diagnostics-jsonl" && line.version === 1));
        const error = lines.find(line => line.role === "primary" && line.code === "JAI_CHECK" && line.severity === "error");
        assert(error);
        assert(lines.some(line => line.record_type === "source" && line.reference === error.source_ref && line.path === "/project/mismatch.jai"));
        assert(lines.some(line => line.role === "related" && line.group === error.group && line.severity === "note"));
        console.log(JSON.stringify(error));
    '
    sed -i 's/n: s64 = 256;/n: u8 = 1;/' "$project/mismatch.jai"
    without_cc check mismatch.jai --quiet
}
arm() {
    if without_cc build hello.jai --quiet -target linux-arm64 -o hello-arm 2>"$work/cross-error"; then
        echo "unexpected ARM64 build without a cross toolchain" >&2
        return 1
    fi
    grep -F 'Linux ARM64 cross toolchain' "$work/cross-error"
    local cross=${JAI_AARCH64_CROSS_PREFIX-aarch64-linux-gnu-} tool sysroot
    if ! tool=$(command -v "${cross}gcc"); then
        echo "SKIP ARM64 build and execution: missing ${cross}gcc" >&2
        return
    fi
    # Give this leg the distro compiler and its link inputs.
    sysroot=$(dirname "$(dirname "$(realpath -e "$("$tool" -print-file-name=crt1.o)")")")
    [[ $sysroot == /usr/* && -f $sysroot/lib/ld-linux-aarch64.so.1 ]]
    local cross_mounts=(--ro-bind /usr/bin /usr/bin --ro-bind /usr/lib/gcc-cross /usr/lib/gcc-cross
        --ro-bind "$sysroot" "$sysroot" --setenv PATH /usr/bin)
    if [[ -v JAI_AARCH64_CROSS_PREFIX ]]; then
        cross_mounts+=(--setenv JAI_AARCH64_CROSS_PREFIX "$cross")
    fi
    "$tool" -c "$project/foreign_abi.c" -o "$project/arm64/peer.o"
    "$llvm/llvm-ar" rcsD "$project/arm64/libpeer.a" "$project/arm64/peer.o"
    if [[ ! -e $work/qa/qemu ]]; then
        echo 'SKIP ARM64 execution: missing qemu-aarch64 (build still required)' >&2
    fi
    arm_check() {
        box "${product[@]}" "${cross_mounts[@]}" --chdir /project "$jai" build "$1" --quiet -target linux-arm64 -o "$2"
        readelf -Wh "$project/$2" | grep -F AArch64
        if [[ -e $work/qa/qemu ]]; then
            exact "$3" box "${product[@]}" --ro-bind "$sysroot" "$sysroot" --chdir /project \
                /qa/qemu/loader --library-path /qa/qemu/lib /qa/qemu/qemu \
                -cpu cortex-a53 -L "$sysroot" -E "LD_LIBRARY_PATH=$sysroot/lib" "/project/$2"
        fi
    }
    arm_check hello.jai hello-arm 'Hello, world!'
    arm_check runtime.jai runtime-arm 'runtime memory64 ok'
    arm_check worker.jai worker-arm 'worker 19'
    arm_check use_bundled.jai providers-arm 'stb image/read/resize/write and FreeType passed'
    arm_check arm64/foreign_abi.jai arm64/abi 'C ABI ok'
}
wasm() {
    local flavor
    for flavor in debug release; do
        local flags=()
        [[ $flavor != release ]] || flags+=(-release)
        without_cc build hello.jai --quiet -target wasm64 "${flags[@]}" -o "wasm/hello-$flavor.wasm"
        node_in_box memory64.cjs "wasm/hello-$flavor.wasm" 'Hello, world!'
        without_cc build runtime.jai --quiet -target wasm64 "${flags[@]}" -o "wasm/runtime-$flavor.wasm"
        node_in_box memory64.cjs "wasm/runtime-$flavor.wasm" 'runtime memory64 ok' grow
    done
}
ctfe_bindings() {
    box "${product[@]}" --chdir /project/bindings "$jai" check generate.jai --quiet
    test -s "$project/bindings/generated.jai"
    box "${product[@]}" "${host_cc[@]}" --chdir /project/bindings "$jai" build call.jai --quiet -o called
    exact 'generated binding: 42' box "${product[@]}" /project/bindings/called
    mv "$project/bindings/generated.jai" "$project/bindings/generated-ctfe.jai"
}
native_bindings() {
    # Do not let a CTFE result stand in for the native output.
    rm -f "$project/bindings/generated.jai"
    box "${product[@]}" "${host_cc[@]}" --chdir /project/bindings "$jai" run generate-native.jai --quiet -o generate "$@"
    test -s "$project/bindings/generated.jai"
    box "${product[@]}" "${host_cc[@]}" --chdir /project/bindings "$jai" build call.jai --quiet -o called-native
    exact 'generated binding: 42' box "${product[@]}" /project/bindings/called-native
}
binding_parity() {
    sha256sum "$project/bindings/"generated{,-ctfe}.jai
    cmp "$project/bindings/"generated{,-ctfe}.jai
}
relocated() {
    # Only the new read-only mount is visible. Copy inputs, never the first
    # project's generated bindings, native executables or debug companions.
    local root='/elsewhere/Jai tools'
    mkdir -p "$work/relocated/bindings"
    cp "$project/"{base,hello}.jai "$work/relocated/"
    cp "$project/bindings/"{peer.h,libprobe.a,generator.jai,generate.jai,generate-native.jai,call.jai} "$work/relocated/bindings/"
    project="$work/relocated"
    use_install "$root"
    exact "$root" box "${product[@]}" --setenv PATH "$root/bin" --chdir /project jai check base.jai --quiet
    exact 'Hello, world!' with_cc run hello.jai --quiet
    ctfe_bindings
    native_bindings -release
    binding_parity
    readelf -Wd "$project/bindings/generate" >"$work/native.dynamic"
    if grep -E 'RPATH|RUNPATH|libclang' "$work/native.dynamic"; then return 1; fi
    # Source locations in log/assert calls retain their module filenames
    # even in release mode. Neither a home literal nor a parser path belongs here.
    python3 - "$project/bindings/generate" "$root" <<'PYTHON'
import os, pathlib, sys
image = pathlib.Path(sys.argv[1]).read_bytes()
root = os.fsencode(sys.argv[2])
for tail in image.split(root)[1:]:
    path = tail.partition(b"\0")[0]
    if not (path.startswith(b"/modules/") and path.endswith(b".jai")):
        sys.exit("native generator embeds its installation path")
PYTHON
}
detached() {
    exact "$prefix" box "${product[@]}" "${host_cc[@]}" --chdir /project \
        --setenv JAI_INTERNAL_RUN_ORIGIN stale "$jai" run origin.jai --quiet -o origin
    exact detached box "${product[@]}" /project/origin
    exact detached with_cc run replace.jai --quiet
    mv "$project/hello-release" "$work/away/hello"
    exact 'Hello, world!' box --ro-bind "$work/away" /away --chdir /away /away/hello
}
gdb_probe() {
    for flag in -g -release_debug; do
        with_cc build multi.jai --quiet "$flag" -o debug-probe
        box "${product[@]}" --chdir /project --setenv PYTHONHOME /qa/gdb/python \
            --ro-bind "$(command -v env)" /usr/bin/env --setenv PATH /qa/gdb/bin \
            "$prefix/bin/jai-gdb" --data-directory=/qa/gdb/data \
            -nx -batch -iex 'set debuginfod enabled off' \
            -ex 'set disable-randomization off' -ex 'set startup-with-shell off' \
            -ex 'python import os; print([os.path.realpath(p.__call__.__code__.co_filename) for p in gdb.pretty_printers if getattr(p, "name", None) == "jai"])' \
            -ex 'break multi.jai:14' -ex run -ex 'ptype total' -ex 'print total' \
            -ex 'print label' -ex continue ./debug-probe >"$work/gdb.log" 2>&1 || { cat "$work/gdb.log"; return 1; }
        cat "$work/gdb.log"
        grep -F "$prefix/lib/jai/jai_gdb.py" "$work/gdb.log"
        grep -F 'Breakpoint 1,' "$work/gdb.log"
        grep -F '= 42' "$work/gdb.log"
        grep -F 'type =' "$work/gdb.log"
        grep -F '= "multi"' "$work/gdb.log"
        grep -F 'exited normally' "$work/gdb.log"
    done
}
parser_failure() {
    local expected=$1 status=0
    shift
    rm -f "$project/bindings/generated.jai"
    box "${product[@]}" "${host_cc[@]}" --chdir /project/bindings "$@" \
        "$jai" run generate-native.jai --quiet -o generate >"$work/parser-error" 2>&1 || status=$?
    cat "$work/parser-error"
    [[ $status == 1 && ! -e $project/bindings/generated.jai ]]
    grep -F "$expected" "$work/parser-error"
}
negative() {
    local parser="$prefix"/lib/jai/binding-parser
    mkdir "$work/empty"
    parser_failure 'LIBCLANG_PATH=/missing.so' --setenv LIBCLANG_PATH /missing.so
    parser_failure 'Packaged libclang resource header directory is unavailable' --ro-bind "$work/empty" "$parser/lib/clang"
    parser_failure 'Could not inspect packaged libclang' --ro-bind "$work/empty" "$parser"
    exact 'Hello, world!' box "${product[@]}" "${host_cc[@]}" --ro-bind "$work/empty" "$parser" \
        --chdir /project "$jai" run hello.jai --quiet
    cp -a --reflink=auto "$install" "$work/damaged"
    chmod u+w "$work/damaged/bin"
    rm "$work/damaged/bin/lld-linux"
    chmod a-w "$work/damaged/bin"
    local status=0
    box --ro-bind "$work/damaged" /damaged --bind "$project" /project --chdir /project \
        "${host_cc[@]}" /damaged/bin/jai build hello.jai --quiet -o must-not-exist >"$work/negative" 2>&1 || status=$?
    cat "$work/negative"
    [[ $status == 1 && ! -e $project/must-not-exist ]]
    grep -F '/damaged/bin/lld-linux' "$work/negative"
}
exec 9>&2
export BASH_XTRACEFD=9
set -x
failures=0
for case_name in isolation x64 diagnostics arm wasm ctfe_bindings native_bindings binding_parity \
    metaprogram relocated detached gdb_probe negative; do
    set +e
    (set -e; "$case_name")
    status=$?
    set -e
    printf 'CASE %s exit=%s\n' "$case_name" "$status"
    (( failures += status != 0 )) || true
done
test "$failures" = 0
