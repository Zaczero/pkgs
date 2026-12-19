//! Exercise stock modules through the same compiler, filesystem and kernel as a caller.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::os::unix::fs::{MetadataExt, symlink};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Command;

use super::{checked, cli};

fn jai(dir: &Path, args: &[&str]) {
    checked(cli::command(dir, args).args(["-quiet", "-j", "1"]));
}

const CHECK: &str = r#"#import "Basic";
require :: (ok:bool, loc:=#caller_location) { if !ok { print("check failed: %\n", loc.line_number); exit(1); } }
"#;

const MODES: [(&str, &[&str]); 2] = [
    ("checked", &["run", "main.jai"]),
    ("release", &["run", "main.jai", "-release"]),
];

fn exercise(name: &str, source: &str) {
    exercise_in(name, source, |_| {});
}

fn exercise_in(name: &str, source: &str, setup: impl Fn(&Path)) {
    for (mode, flags) in MODES {
        let dir = cli::program(&format!("{name}-{mode}"), &format!("{CHECK}{source}"), &[]);
        setup(&dir);
        jai(&dir, flags);
    }
}

// Bound both the compiler (#run) and its native child. A self-join or a
// missed condition notification can block the test driver itself.
fn exercise_threads(name: &str, source: &str) {
    for (mode, flags) in MODES {
        let dir = cli::program(&format!("{name}-{mode}"), source, &[]);
        let output = jai_process::run_command_builder_with_timeout(
            cli::command(&dir, flags).args(["-quiet", "-j", "1"]),
            std::time::Duration::from_secs(30),
            name,
        )
        .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn condition_variable_notifies_registered_waiters_at_runtime_and_during_run() {
    let source = r#"
T :: #import "Thread";
Shared :: struct {
    mutex: T.Mutex;
    available: T.Condition_Variable;
    entered: T.Semaphore;
    ready: bool;
    passed: s64;
}
worker :: (thread: *T.Thread) -> s64 {
    state := cast(*Shared) thread.data;
    T.lock(*state.mutex);
    defer T.unlock(*state.mutex);
    require(T.signal(*state.entered));
    while !state.ready require(T.wait(*state.available, *state.mutex));
    state.passed += 1;
    return 17;
}
probe :: (workers: [] T.Thread, broadcast: bool) {
    state: Shared;
    require(T.init(*state.mutex));
    defer T.destroy(*state.mutex);
    require(T.init(*state.available));
    defer T.destroy(*state.available);
    require(T.init(*state.entered));
    defer T.destroy(*state.entered);
    T.wake(*state.available);
    T.wake_all(*state.available);
    for *workers {
        require(T.thread_init(it, worker));
        it.data = *state;
        require(T.thread_start(it));
    }
    for workers require(T.wait_for(*state.entered, seconds_to_apollo(3)));
    // Each signal was sent with the mutex held. Acquiring it now proves
    // even the final entrant released it in wait before the notification.
    T.lock(*state.mutex);
    require(state.passed == 0);
    state.ready = true;
    if !broadcast T.wake(*state.available);
    T.unlock(*state.mutex);
    if broadcast T.wake_all(*state.available);
    for *workers {
        require(T.thread_is_done(it, 3000) && it.return_value == 17);
        T.thread_deinit(it);
    }
    require(state.passed == workers.count);
}
exercise_waits :: () {
    single: [1] T.Thread;
    dual: [2] T.Thread;
    probe(single, false);
    probe(dual, true);
}
#run exercise_waits();
main :: () { exercise_waits(); }
"#;
    exercise_threads("condition-variable", &format!("{CHECK}{source}"));
}

#[test]
fn atomics() {
    exercise(
        "atomics",
        r#"
A :: #import "Atomics"; P :: #import "POSIX";
main :: () {
    page := P.mmap(null, 4096, P.PROT_READ | P.PROT_WRITE, P.MAP_PRIVATE | P.MAP_ANONYMOUS, -1, 0);
    require(page != cast(*void) -1);
    n := cast(*u32) (cast(*u8) page + 4092);
    A.atomic_write(n, 4);
    require(A.atomic_decrement(n) == 4 && A.atomic_read(n) == 3);
    require(!A.atomic_bit_test_and_set(n,-1));
    require(P.mprotect(page,4096,P.PROT_READ) == 0);
    require(A.atomic_read(n) == 0x80000003 && A.atomic_bit_test_and_set(n,31));
    require(P.munmap(page,4096) == 0);
    guard := u8.[0x55,0,0xaa]; A.atomic_write(*guard[1],0xff);
    require(A.atomic_read(*guard[1])==0xff && guard[0]==0x55 && guard[2]==0xaa);
    h:u16; A.atomic_write(*h,0xfedc); require(A.atomic_read(*h)==0xfedc);
    w:u64; A.atomic_write(*w,0xdeadbeef76543210); require(A.atomic_read(*w)==0xdeadbeef76543210);
}
"#,
    );
}

#[test]
fn typed_linux_errors() {
    exercise(
        "errno",
        r#"
P :: #import "POSIX";
S :: #import "System";

#assert size_of(P.OS_Error_Code) == 4;
#assert P.OS_Error_Code != s32;
#assert type_of(P.errno()) == P.OS_Error_Code;
#assert type_of(S.get_error_value()) == P.OS_Error_Code;

format_error :: (code: P.OS_Error_Code, buf: [] u8) -> s32 #no_context {
    length: P.size_t = xx buf.count;
    return P.strerror_r(code, buf.data, length);
}
main :: () {
    result := P.close(-1);
    code := P.errno();
    saved, text := S.get_error_value_and_string();
    #assert type_of(saved) == P.OS_Error_Code;
    defer free(text);
    require(result == -1 && code == P.EBADF && saved == code);
    buf: [1024] u8;
    require(format_error(code, buf) == 0);
    require(text.count > 0 && to_string(buf.data) == text);
    require(P.strerror_r(code, buf.data, 1) == P.ERANGE);
}
"#,
    );
}

#[test]
fn lexical_paths() {
    exercise(
        "lexical-paths",
        r#"
#import "File_Utilities";
main :: () {
    raw := parse_path("//src//./old/../main.jai/",, temp);
    require(raw.header_string == "" && raw.number_of_leading_slashes == 2);
    require(path_to_string(reduce_path(raw),, temp) == "//src/main.jai");
    require(path_to_string(raw,, temp) == "//src/./old/../main.jai");
    require(path_to_string(raw, 0,, temp) == "//");
    require(path_to_string(raw, 6,, temp) == "");
    require(path_contains(raw, parse_path("./old").words));
    explicit := parse_path("lib/a", allocator=context.allocator);
    defer array_free(explicit.words);
    require(explicit.words.allocator.proc == context.allocator.proc);
    require(path_to_string(parse_path("/../../x", reduce=true),, temp) == "/x");
    require(path_to_string(parse_path("a/../../../b\\c", true),, temp) == "../../b\\c");
    require(path_to_string(parse_path("a/..", true),, temp) == ".");
    require(path_to_string(parse_path("", true),, temp) == "");
    require(path_to_string(parse_path("/", true),, temp) == "/");

    source := copy_string("C:/lib/cache",, temp);
    parsed := parse_path(source,, temp);
    saved := copy_to_permanent(parsed);
    defer free_permanent(saved);
    source[0] = #char "D";
    source[3] = #char "X";
    parsed.words[1] = "other";
    require(saved.header_string == "C:" && saved.number_of_leading_slashes == 1);
    require(path_to_string(saved, 0,, temp) == "C:/");
    require(path_to_string(saved, 1,, temp) == "C:/lib");
    owned := path_to_string(saved);
    defer free(owned);
    require(owned == "C:/lib/cache");
    array_add(*parsed.words, "more");
    require(path_to_string(parsed,, temp) == "D:/Xib/other/more");
}
"#,
    );
}

#[test]
fn files() {
    exercise_in(
        "files",
        r#"
F :: #import "File"; U :: #import "File_Utilities";
libc :: #system_library "libc";
mkfifo :: (path: *u8, mode: u32) -> s32 #foreign libc;
P :: #import "POSIX";
alarm :: (seconds: u32) -> u32 #foreign libc;
main :: () {
    status, ok := F.read_entire_file("/proc/self/status", zero_terminated=true);
    require(ok && status.count>0 && status.data[status.count]==0);
    abs, resolved := F.get_absolute_path("."); require(resolved && abs[0]==47);
    builder:String_Builder;
    for 0..8191 append(*builder,"0123456789");
    require(F.write_entire_file("tree/input", *builder) && builder_string_length(*builder)==0);
    entries, listed := U.file_list("tree"); require(listed && entries.count==1 && entries[0]=="tree/input");
    missing, partial := U.file_list("not-a-directory"); require(!partial && missing.count==0);
    require(U.copy_directory("tree","out")); require(!F.file_exists("out/link") && U.is_directory("out/empty"));
    input, a := F.read_entire_file("tree/input"); output, b := F.read_entire_file("out/input");
    require(a && b && input.count==81920 && input==output);
    require(!U.copy_file("tree/input","tree/input"));
    require(U.copy_file("tree/input","copy"));
    copied, c := F.read_entire_file("copy"); require(c && copied==input);
    require(P.chmod("out/empty", 0o400) == 0);
    require(U.copy_directory("out/empty/", "empty-copy"));
    if P.getuid() != 0 require(!U.copy_directory("out/empty/.", "unsearchable"));
    require(!U.copy_directory("out/empty", "out"));
    require(P.chmod("out/empty", 0o700) == 0);
    require(!U.copy_directory("tree-link/", "out"));
    require(!U.copy_directory("out", "tree-link/"));
    require(!U.copy_directory("tree-link/./", "rejected"));
    require(!F.file_exists("rejected"));
    require(!U.copy_directory("out", "tree-link//.//./"));
    require(U.copy_directory("tree/./", "dot-copy/./"));
    require(!U.copy_file("tree/input", "tree/link"));
    require(mkfifo("fifo", 0o600) == 0);
    alarm(5); // A regression must not leave the test waiting for a peer.
    require(!U.copy_file("fifo", "unused") && !F.file_exists("unused"));
    require(!U.copy_file("copy", "fifo"));
    alarm(0);
    path := U.parse_path("a//b/c/"); require(path.words.count==3 && U.path_contains(path,U.parse_path("b/c").words));
}
"#,
        |dir| {
            fs::create_dir_all(dir.join("tree/empty")).unwrap();
            symlink("input", dir.join("tree/link")).unwrap();
            symlink("tree", dir.join("tree-link")).unwrap();
        },
    );
}

#[test]
fn directory_copy() {
    for (mode, flags) in MODES {
        let p = cli::program(
            &format!("directory-copy-{mode}"),
            &format!("{CHECK}{DIRECTORY_COPY}"),
            &[],
        );
        for dir in [
            "up/src/src",
            "down/src/target",
            "links/src",
            "links/dst",
            "permissions/src/sub",
            "permissions/dst/sub",
            "mixed/locked/cwd/src",
            "mixed/sibling",
        ] {
            fs::create_dir_all(p.join(dir)).unwrap();
        }
        for (file, contents) in [
            ("up/src/src/victim", "upward input"),
            ("up/src/victim", "upward victim"),
            ("down/src/victim", "downward input"),
            ("down/src/target/victim", "downward victim"),
            ("links/src/victim", "new bytes"),
            ("links/external", "linked victim"),
            ("permissions/src/victim", "root bytes"),
            ("permissions/src/sub/victim", "child bytes"),
            ("mixed/locked/cwd/src/victim", "mixed bytes"),
            ("mixed/victim", "ancestor victim"),
            ("slash\\", "unrelated file"),
        ] {
            fs::write(p.join(file), contents).unwrap();
        }
        fs::hard_link(p.join("links/external"), p.join("links/dst/victim")).unwrap();
        fs::hard_link(
            p.join("permissions/src/victim"),
            p.join("permissions/src/sub/alias"),
        )
        .unwrap();
        jai(&p, flags);
        for (file, contents) in [
            ("up/src/src/victim", "upward input"),
            ("up/src/victim", "upward victim"),
            ("down/src/victim", "downward input"),
            ("down/src/target/victim", "downward victim"),
            ("links/external", "linked victim"),
            ("permissions/dst/victim", "root bytes"),
            ("permissions/dst/sub/victim", "child bytes"),
            ("permissions/dst/sub/alias", "root bytes"),
            ("links/dst/victim", "linked victim"),
            ("mixed/sibling/victim", "mixed bytes"),
            ("mixed/victim", "ancestor victim"),
            ("slash\\literal/copy/victim", "root bytes"),
        ] {
            assert_eq!(
                fs::read(p.join(file)).unwrap(),
                contents.as_bytes(),
                "{file}"
            );
        }
        assert_eq!(
            fs::metadata(p.join("permissions/dst/sub/alias"))
                .unwrap()
                .nlink(),
            1
        );
        assert_eq!(fs::metadata(p.join("links/dst/victim")).unwrap().nlink(), 2);
        for file in ["up/victim", "down/src/target/target"] {
            assert!(
                !p.join(file).try_exists().unwrap(),
                "unexpected output: {file}"
            );
        }
    }
}

const DIRECTORY_COPY: &str = r#"
F :: #import "File"; U :: #import "File_Utilities"; P :: #import "POSIX";
main :: () {
    require(!U.copy_directory("up/src", "up"));
    require(!U.copy_directory("down/src", "down/src/target"));
    require(!U.copy_directory("links/src", "links/dst"));
    require(U.copy_directory("permissions/src", "slash\\literal/copy"));

    require(P.chmod("permissions/dst/sub", 0o300) == 0);
    require(P.chmod("permissions/dst", 0o300) == 0);
    if P.getuid() != 0 {
        require(P.access("permissions/dst", P.R_OK) == -1);
        require(P.access("permissions/dst/sub", P.R_OK) == -1);
    }
    copied := U.copy_directory("permissions/src", "permissions/dst");
    require(P.chmod("permissions/dst", 0o700) == 0);
    require(P.chmod("permissions/dst/sub", 0o700) == 0);
    require(copied);

    ancestor, resolved := F.get_absolute_path("mixed");
    require(resolved && P.chdir("mixed/locked/cwd") == 0);
    require(P.chmod("..", 0) == 0);
    if P.getuid() != 0 require(P.access("..", P.X_OK) == -1);
    sibling := U.copy_directory("src", tprint("%/sibling", ancestor));
    overlapping := U.copy_directory("src", ancestor);
    require(P.chmod("..", 0o700) == 0);
    require(sibling && !overlapping);
}
"#;

#[test]
fn file_stream() {
    exercise(
        "file-stream",
        r#"
F :: #import "File"; P :: #import "POSIX";
#assert size_of(F.File) == size_of(*P.FILE);
#assert type_of(F.DUMB_LINUX_FAILURE_NUMBER) == s64;
#assert F.DUMB_LINUX_FAILURE_NUMBER == 0x7fff_ffff_ffff_ffff;
exercise_stream :: () {
    finish: #type (file: *F.File) = F.file_close;
    missing, found := F.file_open(name="missing", log_errors=false);
    require(!found && missing.handle==null);
    finish(*missing);

    file, ok := F.file_open("stream", for_writing=true);
    require(ok);
    stream: *P.FILE = file.handle;
    fd := P.fileno(stream);
    flags := P.fcntl(fd,P.F_GETFD);
    require(fd>=0 && flags>=0 && (flags & P.FD_CLOEXEC)!=0);
    prefix := "ab";
    require(P.fwrite(prefix.data,1,2,stream)==2);
    builder: String_Builder;
    append(*builder,"cd");
    require(F.file_write(*file,*builder) && builder_string_length(*builder)==0);
    length, measured := F.file_length(file);
    require(measured && length==4 && P.ftello(stream)==4);
    require(F.file_set_position(file,0));
    bytes: [4] u8;
    require(P.fread(bytes.data,1,1,file.handle)==1 && bytes[0]==#char "a");
    pos, told := F.file_current_position(file);
    require(told && pos==1);
    read_ok, count := F.file_read(file,bytes.data,4);
    require(read_ok && count==3 && to_string(bytes.data,count)=="bcd");
    read_ok, count = F.file_read(file,bytes.data,4);
    require(read_ok && count==0);
    require(F.file_set_position(file,0));
    read_ok, count = F.file_read(file,bytes.data,4);
    require(read_ok && count==4 && to_string(bytes.data,count)=="abcd");

    directory, opened := F.file_open(".", log_errors=false);
    require(opened);
    P.__errno_location().* = P.EINTR;
    read_ok, count = F.file_read(directory,bytes.data,4);
    require(!read_ok && count==0 && P.errno()==P.EISDIR);
    finish(*directory);
    require(P.fseek(stream,1,P.SEEK_SET)==0);
    replacement := "X";
    require(F.file_write(*file,replacement.data,length=1));
    finish(*file);
    require(file.handle==null);
    // At compile time other work in the host could already have reused fd.
    if !#compile_time require(P.fcntl(fd,P.F_GETFD)==-1);
    finish(*file);

    kept, reopened := F.file_open("stream", for_writing=true, keep_existing_content=true);
    require(reopened && P.ftello(kept.handle)==0);
    require(F.file_write(*kept,"Y"));
    finish(*kept);
    data, read := F.read_entire_file("stream");
    require(read && data=="YXcd");
    free(data.data);
    truncated, replaced := F.file_open("stream", for_writing=true);
    require(replaced && P.fread(bytes.data,1,1,truncated.handle)==0);
    finish(*truncated);
}
#run exercise_stream();
main :: () { exercise_stream(); }
"#,
    );
}

#[test]
fn threads() {
    exercise_threads(
        "threads",
        concat!(
            include_str!("../../../../modules/Thread/tests/lifecycle.jai"),
            "\n#run main();\n"
        ),
    );
}

#[test]
fn posix_pthread_layout_and_named_arguments() {
    exercise(
        "posix-pthread-layout",
        r#"
P :: #import "POSIX";
#assert size_of(P.pthread_attr_t) == 56 && align_of(P.pthread_attr_t) == 8;
#assert size_of(P.pthread_mutex_t) == 40 && align_of(P.pthread_mutex_t) == 8;
#assert size_of(P.pthread_mutexattr_t) == 4 && align_of(P.pthread_mutexattr_t) == 4;
#assert size_of(P.pthread_condattr_t) == 4 && align_of(P.pthread_condattr_t) == 4;
#assert size_of(P.pthread_barrierattr_t) == 4 && align_of(P.pthread_barrierattr_t) == 4;

main :: () {
    attr: P.pthread_mutexattr_t;
    mutex: P.pthread_mutex_t;
    require(P.pthread_mutexattr_init(*attr) == 0);
    // Supply the arguments in reverse declaration order.
    require(P.pthread_mutex_init(__mutexattr = *attr, __mutex = *mutex) == 0);
    require(P.pthread_mutexattr_destroy(*attr) == 0);
    require(P.pthread_mutex_trylock(*mutex) == 0);
    require(P.pthread_mutex_unlock(*mutex) == 0);
    require(P.pthread_mutex_destroy(*mutex) == 0);
}
"#,
    );
}

#[test]
fn terminal_window_size() {
    exercise(
        "winsize",
        r#"
POSIX :: #import "POSIX";
using POSIX;
#assert size_of(winsize) == 8 && align_of(winsize) == 2;
State :: struct { terminal_size: [4]u16; }
main :: () {
    // Use a private pseudoterminal, never the caller's controlling terminal.
    fd := open("/dev/ptmx", O_RDWR | O_NOCTTY);
    require(fd >= 0);
    defer close(fd);
    size := winsize.{ws_row = 33, ws_col = 120, ws_xpixel = 1920, ws_ypixel = 1080};
    require(ioctl(fd, TIOCSWINSZ, *size) == 0);
    state: State;
    require(ioctl(fd, TIOCGWINSZ, *state.terminal_size) == 0);
    require(state.terminal_size[0] == 33 && state.terminal_size[1] == 120);
    require(state.terminal_size[2] == 1920 && state.terminal_size[3] == 1080);
    require(ioctl(-1, TIOCGWINSZ, *size) == -1 && errno() == EBADF);
}
"#,
    );
}

#[test]
fn sysconf_selectors() {
    exercise(
        "sysconf",
        r#"
#import "POSIX";
P :: #import "POSIX";
getauxval :: (kind: u64) -> u64 #foreign libc;
AT_CLKTCK :: 17; // Linux ELF auxiliary vector, independent of sysconf.
main :: () {
    using _SC_definitions;
    info := cast(*Type_Info_Enum) type_info(_SC_definitions);
    require(info.internal_type == type_info(s32) && info.names.count == 215);
    require(_SC_UIO_MAXIOV == _SC_IOV_MAX && cast(s32) _SC_IPV6 == 235);

    ticks := sysconf(_SC_CLK_TCK);
    require(ticks > 0 && cast(u64) ticks == getauxval(AT_CLKTCK));
    require(sysconf(_SC_PAGESIZE) == getpagesize());
    require(sysconf(30) == getpagesize());
    raw: s32 = 2;
    require(sysconf(cast(_SC_definitions) raw) == ticks);

    require(P._SC_CLK_TCK == _SC_CLK_TCK && P._SC_PAGESIZE == _SC_PAGESIZE);
    require(P.sysconf(P._SC_PAGE_SIZE) == getpagesize());
    require(P.sysconf(P._SC_NPROCESSORS_ONLN) > 0);
}
"#,
    );
}

#[test]
fn process() {
    exercise(
        "process",
        r#"
P :: #import "Process"; OSF :: #import "POSIX";
main :: () {
    r,o,e,t := P.run_command("/bin/sh","-c","printf hi; printf err >&2",capture_and_return_output=true);
    require(!t && r.exit_code==0 && o=="hi" && e=="err");
    r,o,e,t = P.run_command("/bin/sh","-c","while true; do printf xxxxxxxxxxxxxxxxx; done",capture_and_return_output=true,timeout_ms=40);
    require(t && r.signal==9); status:s32; require(OSF.waitpid(-1,*status,OSF.WNOHANG)==-1 && OSF.errno()==OSF.ECHILD);
    child:P.Process; require(P.create_process(*child,"/bin/sh","-c","printf buffered",capture_and_return_output=true));
    empty:[]u8; ok,n:=P.read_pipe(*child.output,empty); require(ok && n==0 && !child.output.eof);
    waited,res:=P.get_process_result(*child); require(waited && res.exit_code==0);
    require(!P.create_process(*child,"/bin/sh","-c",":")); buf:[16]u8; ok,n=P.read_pipe(*child.output,buf);
    require(ok && n==8); P.deinit(*child); require(P.create_process(*child,"/bin/sh","-c",":"));
    waited,res=P.get_process_result(*child); require(waited && res.exit_code==0); P.deinit(*child);
}
"#,
    );
}

#[test]
fn process_long_timeout() {
    exercise(
        "process-long-timeout",
        r#"
P :: #import "Process"; OS :: #import "POSIX";
// Simulate one expired maximum poll slice; the child always writes then exits.
sliced: bool;
#program_export "poll" simulate_poll :: (fds:*OS.pollfd, n:OS.nfds_t, wait:s32) -> s32 #c_call {
    if !sliced {
        if wait != 0x7fff_ffff return -1;
        sliced = true;
        return 0;
    }
    fds.revents = OS.POLLIN;
    return 1;
}
main :: () {
    r,o,e,t := P.run_command("/bin/sh","-c","printf hi",capture_and_return_output=true,timeout_ms=S64_MAX);
    require(sliced && !t && r.exit_code==0 && o=="hi");
}
"#,
    );
}

#[test]
fn watcher() {
    exercise_in(
        "watcher",
        r#"
W :: #import "File_Watcher";
F :: #import "File";
P :: #import "POSIX";

watcher: W.File_Watcher;
Change :: struct { path: string; events: W.File_Change_Events; cookie: u32; }
changes: [..] Change;
retire: bool;
failed: bool;

observe :: (w: *W.File_Watcher(void), change: *W.File_Change, user: *void) {
    array_add(*changes, .{copy_string(change.full_path), change.events, change.move_cookie});
    if retire {
        retire = false;
        // A write from a callback is not delivery work for a nested poll.
        edit("tree/callback.jai");
        changed, later, seconds := W.process_changes(w);
        require(!changed && !later && seconds == 0);
        W.deinit(w.*);
        require(change.full_path == changes[changes.count-1].path);
    }
}

clear_changes :: () {
    for changes free(it.path);
    changes.count = 0;
}

observed :: (path: string, events: W.File_Change_Events) -> bool {
    for changes if it.path == path && (it.events & events) == events return true;
    return false;
}

expect :: (ok: bool, description: string) {
    if ok return;
    print("watcher: %\n", description);
    failed = true;
}

poll :: () {
    clear_changes();
    changed, later, seconds := W.process_changes(*watcher);
    expect(changed == (changes.count != 0) && !later && seconds == 0,
           "a zero-window poll must finish delivery before returning");
}

edit :: (path: string) {
    require(F.write_entire_file(path, "main :: () {}\n"));
}

matched_rename_and_deinit :: () {
    require(W.init(*watcher, observe, merge_window_seconds = 0));
    require(!W.init(*watcher, observe));
    require(W.add_directories(*watcher, "tree"));
    edit("tree/a.jai");
    require(F.file_move("tree/a.jai", "tree/b.jai"));
    poll();
    require(observed("tree/a.jai", .ADDED | .MODIFIED));
    from, to: u32;
    for changes {
        if it.path == "tree/a.jai" && (it.events & .MOVED_FROM) from = it.cookie;
        if it.path == "tree/b.jai" && (it.events & .MOVED_TO) to = it.cookie;
    }
    require(from && from == to);

    require(F.file_move("tree/old", "tree/new"));
    edit("tree/new/sub/item.jai");
    poll();
    require(observed("tree/new/sub/item.jai", .MODIFIED));

    retire = true;
    edit("tree/c.jai");
    edit("tree/d.jai");
    poll();
    require(changes.count == 1);
    poll();
    require(!changes.count);
}

filtered_roundtrip :: () {
    // POSIX treats the backslash as a byte in the directory name.
    raw_dir :: "tree/name\\part";
    raw_source :: "tree/name\\part/code.jai";
    require(P.mkdir(raw_dir, 0o700) == 0);
    require(W.init(*watcher, observe, events_to_watch = W.File_Change_Events.MODIFIED,
                   merge_window_seconds = 0));
    require(W.add_directories(*watcher, "tree"));
    defer W.deinit(*watcher);

    fd := P.open(raw_source, P.O_WRONLY | P.O_CREAT, 0o600);
    require(fd >= 0);
    content := "main :: () {}\n";
    require(P.write(fd, content.data, xx content.count) == content.count);
    require(P.close(fd) == 0);
    poll();
    expect(observed(raw_source, .MODIFIED), "callback must preserve a literal backslash in a directory name");
    for changes expect(it.events == .MODIFIED, "MODIFIED filter must hide ADDED");

    require(F.file_move("tree/new", "outside"));
    edit("outside/sub/ghost.jai");
    require(F.file_move("outside", "tree/returned"));
    poll();
    expect(!observed("tree/new/sub/ghost.jai", .MODIFIED) &&
           !observed("tree/returned/sub/ghost.jai", .MODIFIED),
           "outside write must not be reported under either watched name");
    rescans := 0;
    for changes {
        if it.events == .RESCAN && !it.path && !it.cookie rescans += 1;
        else expect(false, "only RESCAN should pass the MODIFIED filter for the roundtrip");
    }
    expect(rescans == 1, "coverage gap must deliver a pathless RESCAN in the triggering poll");
    poll();
    expect(!changes.count, "RESCAN must not spill into the next poll");
    edit("tree/returned/sub/next.jai");
    poll();
    expect(observed("tree/returned/sub/next.jai", .MODIFIED), "must watch the returned subtree at its new name");
}

overwrite_directory :: () {
    require(P.mkdir("tree/slot", 0o700) == 0);
    require(W.init(*watcher, observe, merge_window_seconds = 0));
    require(W.add_directories(*watcher, "tree"));
    defer W.deinit(*watcher);
    // Install the source watch after the destination, independent of readdir order.
    require(P.mkdir("tree/incoming", 0o700) == 0);
    require(P.mkdir("tree/incoming/sub", 0o700) == 0);
    poll();
    // Keeping the replaced inode open delays its IN_IGNORED notification.
    fd := P.open("tree/slot", P.O_RDONLY | P.O_DIRECTORY);
    require(fd >= 0);
    require(F.file_move("tree/incoming", "tree/slot"));
    require(F.file_move("tree/slot", "tree/replacement"));
    edit("tree/replacement/sub/first.jai");
    poll();
    expect(!observed("tree/slot/sub/first.jai", .MODIFIED), "overwritten name must not retain descendant changes");
    expect(observed("tree/replacement/sub/first.jai", .MODIFIED) || observed("", .RESCAN),
           "replacement must deliver the write or report lost coverage");
    require(P.close(fd) == 0);
    edit("tree/replacement/sub/next.jai");
    poll();
    expect(observed("tree/replacement/sub/next.jai", .MODIFIED), "must keep watching the replacement subtree");
}

recover_displaced_root :: () {
    root :: "parent/src";
    require(P.mkdir("parent", 0o700) == 0);
    require(P.mkdir(root, 0o700) == 0);
    require(W.init(*watcher, observe, merge_window_seconds = 0));
    require(W.add_directories(*watcher, root));
    defer W.deinit(*watcher);

    // Moving the ancestor need not send MOVE_SELF for the watched root.
    require(F.file_move("parent", "retired"));
    edit("retired/src/ghost.jai");
    clear_changes();
    changed, later, seconds := W.process_changes(*watcher);
    expect(!observed("parent/src/ghost.jai", .MODIFIED), "the displaced root must not publish stale paths");
    if !changed || !later || !observed("", .RESCAN) {
        expect(false, "loss must signal RESCAN and schedule root recovery");
        return;
    }

    require(P.mkdir("parent", 0o700) == 0);
    require(P.mkdir(root, 0o700) == 0);
    // Use the advertised deadline, not the implementation's retry interval.
    sleep_milliseconds(cast(s64)(seconds * 1000) + 1);
    poll();
    expect(observed("", .RESCAN), "recovering the root must tell clients to refresh");
    edit("parent/src/live.jai");
    edit("retired/src/ghost.jai");
    poll();
    expect(observed("parent/src/live.jai", .MODIFIED) && !observed("parent/src/ghost.jai", .MODIFIED),
           "only the recovered root must deliver edits");
}

recover_nested_root_as_symlink :: () {
    root :: "project/modules";
    moved :: "project/archive";
    require(P.mkdir("project", 0o700) == 0);
    require(P.mkdir(root, 0o700) == 0);
    require(P.mkdir("external", 0o700) == 0);
    require(P.symlink("../external", "next-root") == 0);
    require(W.init(*watcher, observe, merge_window_seconds = 0));
    require(W.add_directories(*watcher, "project", root));
    defer W.deinit(*watcher);

    require(P.rename(root, moved) == 0);
    edit("project/archive/before.jai");
    clear_changes();
    changed, later, seconds := W.process_changes(*watcher);
    from, to: u32;
    for changes {
        if it.path == root && (it.events & .MOVED_FROM) from = it.cookie;
        if it.path == moved && (it.events & .MOVED_TO) to = it.cookie;
    }
    expect(from && from == to && observed("project/archive/before.jai", .MODIFIED),
           "outer tree must still deliver the matched rename and the following edit");
    expect(changed && later && seconds > 0 && observed("", .RESCAN),
           "losing the explicitly registered nested path must signal RESCAN and schedule recovery");

    // Its original inode is still covered by the outer tree, but the explicit
    // path now names an inode outside that tree's recursive coverage.
    require(P.rename("next-root", root) == 0);
    if later sleep_milliseconds(cast(s64)(seconds * 1000) + 2);
    poll();
    expect(observed("", .RESCAN), "recovering the explicit nested path as a symlink must signal RESCAN");
    edit("external/new.jai");
    edit("project/archive/old.jai");
    poll();
    expect(changes.count == 2 && observed("project/modules/new.jai", .MODIFIED) &&
           observed("project/archive/old.jai", .MODIFIED),
           "must report both inodes once, under their current watched paths");
}

main :: () {
    matched_rename_and_deinit();
    filtered_roundtrip();
    overwrite_directory();
    recover_displaced_root();
    recover_nested_root_as_symlink();
    clear_changes();
    array_free(changes);
    if failed exit(1);
}
"#,
        |dir| {
            fs::create_dir_all(dir.join("tree/old/sub")).unwrap();
        },
    );
}

#[test]
fn sockets() {
    exercise(
        "sockets",
        r#"
S :: #import "Socket"; P :: #import "POSIX";
loopback :: (family:s32, address:*S.sockaddr,size:S.socklen_t) {
    server:=S.socket(family,.STREAM,.IP); require(server>=0 && P.fcntl(server,P.F_GETFD)==P.FD_CLOEXEC);
    require(S.bind(server,address,size)==0 && S.listen(server,2)==0);
    extent:=size; require(S.getsockname(server,address,*extent)==0);
    require(extent==size && S.to_string(address,extent).count>0 && S.to_string(address,size-1).count==0);
    client:=S.socket(family,.STREAM,.IP); require(S.connect(client,address,size)==0);
    peer:=S.accept(server,null,null); require(peer>=0 && P.fcntl(peer,P.F_GETFD)==P.FD_CLOEXEC);
    send_byte:u8=120; require(S.send(client,*send_byte,1)==1); b:u8; require(S.recv(peer,*b,1)==1 && b==120);
    require(S.close_and_reset(*peer) && S.close_and_reset(*client) && S.close_and_reset(*server));
}
main :: () {
    a:S.sockaddr_in; a.sin_family=S.AF_INET; a.sin_addr.s_addr=S.htonl(0x7f000001); loopback(S.AF_INET,cast(*S.sockaddr)*a,16);
    b:S.sockaddr_in6; b.sin6_family=S.AF_INET6; b.sin6_addr.__in6_u.__u6_addr8[15]=1;
    require(S.to_string(cast(*S.sockaddr)*b,28)=="[::1]:0"); loopback(S.AF_INET6,cast(*S.sockaddr)*b,28);
}
"#,
    );
}

#[test]
fn socket_numeric_hosts() {
    exercise(
        "socket_numeric_hosts",
        r#"
#import "Socket";
#import "POSIX";
main :: () {
    fd := socket(AF_INET, .SOCK_STREAM, .TCP);
    require(fd >= 0 && fcntl(fd, F_GETFD) == FD_CLOEXEC);
    require(bind(-1, "0.0.0.0", 0, AF_INET) == -1 && errno() == EBADF);
    host := "127.0.0.1!";
    port: u16;
    require(bind(fd, host, port, AF_INET) == -1 && errno() == EINVAL);
    require(bind(fd, "127.0.0.1\0!", port, AF_INET) == -1 && errno() == EINVAL);
    host.count -= 1;
    require(bind(fd, host, port, AF_INET) == 0);
    endpoint: sockaddr_in;
    len: socklen_t = size_of(sockaddr_in);
    require(getsockname(fd, xx *endpoint, *len) == 0);
    require(ntohl(endpoint.sin_addr.s_addr) == 0x7f000001 && endpoint.sin_port != 0);
    kind: s32;
    len = size_of(s32);
    require(getsockopt(fd, SOL_SOCKET, SO_TYPE, *kind, *len) == 0 && kind == SOCK_STREAM);
    require(close_and_reset(*fd));

    fd = socket(AF_INET6, .STREAM, .TCP);
    require(fd >= 0 && bind(fd, "::1", port, AF_INET6) == 0);
    v6: sockaddr_in6;
    len = size_of(sockaddr_in6);
    require(getsockname(fd, xx *v6, *len) == 0 && v6.sin6_addr.__in6_u.__u6_addr8[15] == 1);
    require(close_and_reset(*fd));

    fd = socket(AF_INET, .STREAM, .TCP);
    require(fd >= 0 && bind(socket = fd, address = cast(u32) 0x7f000001, port = port) == 0);
    require(close_and_reset(*fd));
}
"#,
    );
}

#[test]
fn socket_unix_connect() {
    exercise(
        "socket_unix_connect",
        r#"
#import "POSIX";
#import "Socket";
main :: () {
    address: sockaddr_un;
    address.sun_family = AF_UNIX;
    address.sun_path[0] = #char "s";
    server := socket(AF_UNIX, .STREAM, xx 0);
    require(server >= 0 && bind(__fd = server, __addr = *address, __len = size_of(sockaddr_un)) == 0);
    require(listen(server, 1) == 0);
    client := socket(AF_UNIX, .STREAM, xx 0);
    require(client >= 0 && connect(client, xx *address, size_of(type_of(address))) == 0);
    require(close_and_reset(*client) && close_and_reset(*server));
}
"#,
    );
}

#[test]
fn machine() {
    exercise(
        "machine",
        r#"
S :: #import "System"; M :: #import "Machine_X64"; D :: #import "Debug";
check_bit :: (flag: M.x86_Feature_Flag, slot: int, bit: int) {
    leaves: M.Feature_Leaves;
    leaves[slot] = 1 << bit;
    require(M.check_feature(leaves, flag));
    leaves[slot] = 0xffffffff ^ (1 << bit);
    require(!M.check_feature(leaves, flag));
}
main :: () {
    check_bit(.TSC, 0, 4);
    check_bit(.CX8, 0, 8);
    check_bit(.CMOV, 0, 15);
    check_bit(.PAT, 0, 16);
    check_bit(.PCID, 1, 17);
    check_bit(.MOVBE, 1, 22);
    check_bit(.XSAVE, 1, 26);
    check_bit(.ABM, 4, 5);
    check_bit(.FSGSBASE, 6, 0);
    n,ok:=S.get_username(); require(ok && n.count>0); require(S.read_cpu_counter()!=0);
    info:=M.get_cpu_info(); require(info.feature_leaves[10]>=1);
    if M.check_feature(info.feature_leaves,.AVX) require((M.xgetbv(0)&6)==6);
    if M.check_feature(info.feature_leaves,.AVX512F) require((M.xgetbv(0)&0xe6)==0xe6);
    require(!D.is_debugger_present());
}
"#,
    );
}

#[test]
fn breakpoint_is_sigtrap() {
    let p = cli::program(
        "debugtrap",
        r#"D :: #import "Debug"; main :: () { D.breakpoint(); }"#,
        &[],
    );
    for release in [false, true] {
        let mut flags = vec!["build", "main.jai", "-o", "trap"];
        if release {
            flags.push("-release");
        }
        jai(&p, &flags);
        let out = Command::new(p.join("trap"))
            .current_dir(&p)
            .output()
            .unwrap();
        assert_eq!(out.status.signal(), Some(5));
    }
}

#[test]
fn cross_target_declarations() {
    let p = cli::program(
        "portable",
        r#"
S :: #import "System"; M :: #import "Machine_X64"; W :: #import "Windows"; A :: #import "Atomics";
main :: () {
    n: W.DWORD; #if OS == .LINUX { n = W.GetCurrentProcessId(); tick := S.read_cpu_counter(); }
    #if OS == .WASM { n = 1; A.atomic_write(*n,7); x := A.atomic_read(*n); }
}"#,
        &[],
    );
    for target in ["linux-arm64", "wasm64"] {
        jai(&p, &["check", "main.jai", "-target", target]);
    }
}
