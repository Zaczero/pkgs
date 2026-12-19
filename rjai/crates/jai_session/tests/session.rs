//! Public session API and language compatibility regressions.
//! Source starts at the same admission boundary as `jai`.

#[path = "session/any_dispatch.rs"]
mod any_dispatch;
#[path = "session/ctfe_storage.rs"]
mod ctfe_storage;
#[path = "session/diagnostics.rs"]
mod diagnostics;
#[path = "session/guest_edit.rs"]
mod guest_edit;
#[path = "session/import_priority.rs"]
mod import_priority;
#[path = "session/inspect.rs"]
mod inspect;
#[path = "session/level_detach.rs"]
mod level_detach;
#[path = "session/level_forward.rs"]
mod level_forward;
#[path = "session/level_live.rs"]
mod level_live;
#[path = "session/level_quote.rs"]
mod level_quote;
#[path = "session/level_splice.rs"]
mod level_splice;
#[path = "session/prefix_guard.rs"]
mod prefix_guard;
#[path = "session/prefix_source.rs"]
mod prefix_source;
#[path = "session/prefix_splice.rs"]
mod prefix_splice;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use jai_core::Counter;
use jai_session::{SessionConfig, check_entry};

fn jai_path_literal(path: &Path) -> String {
    jai_parse::quote_string_literal(path.to_str().expect("UTF-8 fixture path").as_bytes())
}

#[test]
fn guest_path_literals_preserve_absolute_paths() {
    for path in [r"C:\Users\李\test file.jai", r#"/tmp/α "quoted".jai"#] {
        let literal = jai_path_literal(Path::new(path));
        assert_eq!(
            jai_parse::decode_string_literal(literal.as_bytes()).unwrap(),
            path.as_bytes()
        );
    }
}

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "jai-session-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn file(&self, name: &str, body: &str) -> PathBuf {
        let file = self.0.join(name);
        fs::write(&file, body).unwrap();
        file
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0)
            && !std::thread::panicking()
        {
            panic!("{}: {error}", self.0.display());
        }
    }
}

#[test]
fn one_anonymous_type_in_a_group_is_shared_but_two_are_distinct() {
    let scratch = Scratch::new();
    let options = SessionConfig {
        jobs: std::num::NonZeroU8::new(4).unwrap(),
        ..SessionConfig::default()
    };
    let shared = scratch.file(
        "shared.jai",
        r#"a, b : struct { x: int; };
           Holder :: struct { A, B : struct { x: int; } : .{1}, .{2}; }
           main :: () { a = b; v := Holder.A; v = Holder.B; }"#,
    );
    let checked = check_entry(&shared, &options).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let split = scratch.file(
        "split.jai",
        "a, b : struct { x: int; }, struct { x: int; }; main :: () { a = b; }",
    );
    let checked = check_entry(&split, &options).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("cannot convert"))
    );
}

#[test]
fn grouped_literals_do_not_turn_sibling_values_into_named_declarations() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "group.jai",
        r#"
        f, g :: () -> int { return 11; }, () -> int { return 22; };
        A, n :: struct { x: int; }, 9;
        sum :: () -> int { a: A; a.x = f(); return a.x + g() + n; }
        #assert #run sum() == 42;
        main :: () -> s32 { return cast(s32) sum(); }
    "#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn grouped_field_types_see_the_declaration_prefix_even_when_demanded_early() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "group.jai",
        r#"
a: u8;
Direct :: struct {
    a, b: [size_of(a)+1]u8;
    later: [size_of(a)+1]u8;
}
Early :: struct {
    WIDTH :: size_of(b);
    #if WIDTH == 2 { selected: u8; }
    a, b: [size_of(a)+1]u8;
}
x: u8;
Runs :: struct {
    a, b: [#run (size_of(a)+1)]u8;
    x, y: [#run size_of(a)]u8, [#run size_of(x)]u8;
}
main :: () {
    d: Direct; e: Early; r: Runs;
    #assert size_of(d.a) == 2 && size_of(d.b) == 2 && size_of(d.later) == 3;
    #assert size_of(e.selected) == 1 && size_of(e.b) == 2;
    #assert size_of(r.a) == 2 && size_of(r.b) == 2 && size_of(r.x) == 2 && size_of(r.y) == 1;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
}

#[test]
fn grouped_field_types_share_the_template_prefix() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "source.jai",
        r#"
a: u8;
head: u16;
S :: struct(T: Type) {
    a, b: [size_of(a)+1]u8;
    head, copy: T, [size_of(head)]u8;
    A, B :: 2;
    first: [A]T;
    second: [B]T;
}
probe :: () -> bool {
    src := cast(*Type_Info_Struct) S;
    return src.members.count == 6 && src.members[0].type.runtime_size == 2 &&
        src.members[0].type == src.members[1].type && src.members[3].type.runtime_size == 2;
}
#assert #run probe();
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn top_timings_only_identify_workspaces_with_ranked_entries() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        timing_mode: jai_session::TimingMode::Trace,
        ..SessionConfig::default()
    };
    let mut output = Vec::new();
    for (number, name, source) in [(2, "empty", ""), (3, "named\nchild", "main :: () {}")] {
        let mut result = check_entry(&scratch.file("main.jai", source), &config).unwrap();
        assert!(result.is_ok(), "{:?}", result.diagnostics());
        result.workspace = Some(jai_base::DiagnosticWorkspace {
            number,
            name: name.into(),
        });
        result.write_top(&mut output).unwrap();
    }
    let text = String::from_utf8(output).unwrap();
    assert!(
        text.starts_with(
            "\nWorkspace 3: named\\nchild\n\nSlowest checked declarations (worker time)"
        ),
        "{text}"
    );
}

#[test]
fn detailed_profile_names_work_without_counting_calls_as_instantiations() {
    let scratch = Scratch::new();
    // Exercise genuine escaping in both DOT and JSON. Windows reserves
    // quotes in filenames but supplies backslashes between components.
    let (path, escaped) = if cfg!(windows) {
        ("profile 雪.jai", r"\\profile 雪.jai:3,")
    } else {
        ("profile\".jai", r#"profile\".jai:3,"#)
    };
    let source = scratch.file(
        path,
        r#"Buffer :: struct(Count: s64) #modify { Count += 1; } { items: [Count] u8; }
size :: () -> s64 #no_context { return size_of(Buffer(3)); }
value :: #run size();
identity :: (x: $T) -> T { return x; }
main :: () {
    a := identity(true);
    b := identity(false);
    c := identity(value);
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        timing_mode: jai_session::TimingMode::Trace,
        dump_deps: true,
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let mut top = Vec::new();
    checked.write_top(&mut top).unwrap();
    let top = String::from_utf8(top).unwrap();
    for name in [
        "µs  #run  ",
        "µs  #modify Buffer  ",
        "µs  main  ",
        "2×  identity  ",
        "1×  Buffer  ",
    ] {
        assert!(top.contains(name), "missing {name}: {top}");
    }
    let mut trace = Vec::new();
    checked.write_trace(&mut trace).unwrap();
    let trace = String::from_utf8(trace).unwrap();
    let dot = checked.dependency_dot().unwrap();
    for name in ["#modify Buffer  ", "identity (`$T = bool`)", escaped] {
        assert!(dot.contains(name), "missing {name}: {dot}");
        assert!(trace.contains(name), "missing {name}: {trace}");
    }
}

#[test]
fn one_certified_run_feeds_two_consumers() {
    let scratch = Scratch::new();
    let source = scratch.file("runs.jai", "seed :: () -> s32 #no_context { return 20; }\nanswer :: #run seed();\na :: () -> s32 #no_context { return answer; }\nb :: () -> s32 #no_context { return answer + 2; }\n");
    let options = SessionConfig {
        jobs: std::num::NonZeroU8::new(4).unwrap(),
        dump_deps: true,
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &options).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 1);
    assert_eq!(checked.counter(Counter::BodiesChecked), 4);
    assert!(checked.dependency_dot().unwrap().contains("ComptimeEval"));
}

#[test]
fn enum_reads_share_backing_values_and_run_sites_before_and_after_shape() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "variants.jai",
        r#"
#no_reset count: int;
next :: () -> int #no_context { count += 1; return count; }
E :: enum {
    A :: #run next();
    #assert A == 1;
    #if A == 1 { B; }
    C :: B + 1;
    #assert C == 3;
    P :: #run next();
    // The shape has consumed P when it blocks on F, which reads P again.
    D :: F + A;
    F :: P + 1;
    #assert P == 2;
}
pair :: () -> s64, s64 #no_context { return 11, 22; }
Pair :: enum {
    LEFT, RIGHT :: #run pair();
    #if RIGHT == 22 { NEXT; }
    #assert LEFT == 11 && RIGHT == 22;
}
#assert cast(int) Pair.RIGHT == 22 && cast(int) Pair.NEXT == 23;
Mask :: enum_flags s8 {
    LOW;
    HIGH :: 0xff;
    #if HIGH == -1 { RESET; }
    BOTH :: LOW | RESET;
    #assert HIGH == -1;
}
#assert cast(int) E.D == 4 && cast(int) E.F == 3;
#assert cast(int) Mask.RESET == 1 && cast(int) Mask.BOTH == 1;
main :: () {}
"#,
    );
    for jobs in [1, 4] {
        let options = SessionConfig {
            jobs: std::num::NonZeroU8::new(jobs).unwrap(),
            ..SessionConfig::default()
        };
        let checked = check_entry(&source, &options).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
    }
}

#[test]
fn enum_early_reads_bind_automatic_predecessors_at_the_definition() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "prefix.jai",
        r#"
B :: 7;
Forward :: enum { B; D :: P + 1; P :: #run (B + 1); }
Reset :: enum { D :: P + 1; A :: 2; B; P :: B + 1; }
Selected :: enum {
    B;
    C :: B + 1;
    #if C == 1 { ZERO :: 0; } else { ZERO :: 9; }
    #insert "_ :: 3; X;";
    Y;
    Z :: Y + 1;
    #if Z == 6 { OK; }
}
Flags :: enum_flags s8 { A :: 0xff; _; B; C :: B | 1; #if C == 3 { NEXT; } }
Empty :: enum { A :: 1; #if C == 3 {} B; C :: B + 1; }
known :: () -> bool #no_context { return true; }
YES :: #run known();
MAYBE :: #run YES;
CHOICE :: #run MAYBE;
E :: enum {
    A :: 1;
    #if #run CHOICE { B; }
    C :: B + 1;
    P :: #run (B + 1);
    read_c :: () -> int #no_context { return C; }
    read_p :: () -> int #no_context { return P; }
}
T :: u8;
#assert cast(int) Forward.D == 2 && cast(int) Reset.D == 5;
#assert cast(int) Selected.ZERO == 0 && cast(int) Selected.OK == 7;
#assert cast(int) Flags.NEXT == 4 && cast(int) Empty.C == 3;
#assert #run E.read_c() == 3;
#assert #run E.read_p() == 3;
main :: () { x: enum T { T :: 1; #if T == 1 { OK; } } = .OK; }
"#,
    );
    for jobs in [1, 4] {
        let options = SessionConfig {
            jobs: std::num::NonZeroU8::new(jobs).unwrap(),
            ..SessionConfig::default()
        };
        let checked = check_entry(&source, &options).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    }
}

#[test]
fn enum_initializer_lookups_follow_late_selection_and_escape() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "prefix.jai",
        r#"
B :: 7;
K :: 10;
known :: () -> bool #no_context { return true; }
YES :: #run known();
MAYBE :: #run YES;
CHOICE :: #run MAYBE;
Direct :: enum {
    X;
    #if C == 2 { #assert true; }
    #if #run CHOICE { B; }
    C :: B + 1;
}
text :: () -> string #no_context { return "B;"; }
Detached :: enum {
    X;
    #if C == 2 { #assert true; }
    #insert #run text();
    C :: #run (B + 1);
}
Opaque :: enum { B; P :: #run (#run (B + K)); #if P == 10 { #insert "OK;"; } }
get :: () -> int #expand { return `B; }
Expanded :: enum { X; B; P :: #run (get() + 1); #if P == 2 { OK; } }
f: #type () -> int;
set :: (g: #type () -> int) -> int { f = g; return 3; }
Escaped :: enum { X; B; P :: #run set(() -> int { return B; }); #if P == 3 { OK; } }
#assert cast(int) Direct.C == 2 && cast(int) Detached.C == 2;
#assert cast(int) Opaque.OK == 11 && cast(int) Expanded.OK == 3;
#assert cast(int) Escaped.OK == 4;
#assert #run f() == 1;
main :: () {}
"#,
    );
    for jobs in [1, 4] {
        let options = SessionConfig {
            jobs: std::num::NonZeroU8::new(jobs).unwrap(),
            ..stock_metaprogram_config()
        };
        let checked = check_entry(&source, &options).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    }
}

#[test]
fn enum_guard_cannot_supply_an_automatic_predecessor_to_its_own_input() {
    let scratch = Scratch::new();
    let options = SessionConfig::default();
    let valid = scratch.file(
        "qualified.jai",
        r#"
Other :: struct { B :: 7; }
E :: enum { A :: 1; #if C == 8 { B; } C :: Other.B + 1; }
#assert cast(int) E.B == 2 && cast(int) E.C == 8;
main :: () {}
"#,
    );
    let checked = check_entry(&valid, &options).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    for input in ["B + 1", "#run (B + 1)"] {
        let invalid = scratch.file(
            "cycle.jai",
            &format!(
                r#"
B :: 7;
E :: enum {{ A :: 1; #if C == 8 {{ B; }} C :: {input}; }}
main :: () {{ x := E.C; }}
"#
            ),
        );
        let checked = check_entry(&invalid, &options).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.code == "DEPENDENCY_CYCLE"),
            "{:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn blocked_aggregate_guards_share_a_later_field_without_a_cycle() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "guard_order.jai",
        r#"
head: u8;
state: int;
first :: () -> string #no_context { state += 1; if state == 1 return "x:u8;"; return "wrong:int;"; }
test :: () -> bool #no_context { state += 1; return state == 2; }
S :: struct {
    #if WIDTH == 2 { a:u8; }
    #if WIDTH == 2 { b:u8; }
    #insert #run first();
    #if #run test() { head:u16; }
    WIDTH :: size_of(head);
}
#assert S.WIDTH == 2 && size_of(S) == 6;
main :: () {}
"#,
    );
    for jobs in [1, 4] {
        let options = SessionConfig {
            jobs: std::num::NonZeroU8::new(jobs).unwrap(),
            ..SessionConfig::default()
        };
        let checked = check_entry(&source, &options).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        assert_eq!(checked.counter(Counter::ComptimeRuns), 2);
    }
}

#[test]
fn cycles_are_located_and_independent_source_is_still_checked() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "cycle.jai",
        "a :: b;\nb :: a;\nc :: () -> s32 #no_context { return 3; }\n",
    );
    let one = check_entry(&source, &SessionConfig::default()).unwrap();
    let four = check_entry(&source, &SessionConfig {
        jobs: std::num::NonZeroU8::new(4).unwrap(),
        ..SessionConfig::default()
    })
    .unwrap();
    assert_eq!(one.diagnostics(), four.diagnostics());
    assert_eq!(one.diagnostics().len(), 1, "{:?}", one.diagnostics());
    assert_eq!(one.diagnostics()[0].code, "DEPENDENCY_CYCLE");
    assert!(one.diagnostics()[0].notes.len() >= 2);
    assert_eq!(one.counter(Counter::BodiesChecked), 1);
}

#[test]
fn a_type_list_demands_each_file_run_but_not_unused_bindings() {
    let scratch = Scratch::new();
    scratch.file(
        "Types.jai",
        r#"
        extent :: () -> int #no_context { return 1; }
        a, b : [#run extent()]u8;
        c, d : [#run extent()]u8, [#run extent()]u8;
        e, f : Missing, Also_Missing;
    "#,
    );
    let source = scratch.file("main.jai", r#"#import,file "Types.jai"; main :: () {}"#);
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
}

#[test]
fn file_effects_follow_operands_but_not_quoted_or_deferred_code() {
    let scratch = Scratch::new();
    scratch.file(
        "Types.jai",
        r#"
        f :: () -> int #no_context { return 1; }
        a, b : [cast(int) (#run f())]int;
        S :: struct { x: int; }
        x :: S.{x = #run f()}.x;
        y :: int.[1, #run f()][#run f()];
        T :: #type [#run f()]u8;
        q :: #code cast(int) (#run f());
        proc :: () -> int { return cast(int) (#run f()); }
        #if false { z :: cast(int) (#run f()); }
        untouched :: Missing.{unresolved};
    "#,
    );
    let source = scratch.file("main.jai", r#"#import,file "Types.jai"; main :: () {}"#);
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 5);
}

#[test]
fn an_inactive_load_does_not_open_a_file_and_imports_leave_unused_bodies_alone() {
    let scratch = Scratch::new();
    scratch.file("Tool.jai", "selected :: () -> s32 #no_context { return 3; }\nunused :: () -> s32 #no_context { return not_in_scope; }\n");
    let source = scratch.file("program.jai", "#if false { #load \"missing.jai\"; }\n#import \"Tool\";\nmain :: () -> s32 #no_context { return selected(); }\n");
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 2);
    assert_eq!(checked.counter(Counter::BodiesChecked), 2);
}

#[test]
fn file_cases_admit_only_selected_bindings_and_effects() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "seed :: 40;");
    scratch.file("selected.jai", "increment :: 2;");
    let source = scratch.file(
        "program.jai",
        r#"
        Api :: enum { VULKAN; OTHER; }
        GRAPHICS_API :: Api.VULKAN;
        #if #complete GRAPHICS_API == {
            case .VULKAN; #load "selected.jai";
            case .OTHER; #load "missing.jai";
        }
        Index :: s64;
        #if Index == {
            case u32; Answer :: missing; #import "Missing";
            case int; #import "Provider"; #through;
            case u64;
                #if increment == { case 1; #assert false; case; Answer :: seed + increment; }
            case; #assert false;
        }
        #if 1 == { case 2; #assert false; }
        #assert Answer == 42;
    "#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 3);
}

#[test]
fn file_cases_check_every_label_before_opening_a_branch() {
    let scratch = Scratch::new();
    for (program, expected) in [
        (
            r#"#if int == { case int; #load "missing.jai"; case s64; }"#,
            "duplicate switch case value",
        ),
        (
            "Api :: enum { A; B; } #if #complete Api.A == { case .A; }",
            "missing cases: .B",
        ),
        (
            "#if 1 == { case 1; case Unknown; }",
            "undeclared name Unknown",
        ),
        ("#if 0 == { case; case; }", "duplicate default case"),
    ] {
        let source = scratch.file("program.jai", program);
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        let errors = checked.diagnostics();
        assert_eq!(errors.len(), 1, "{program}: {errors:?}");
        assert!(
            errors[0].message.contains(expected),
            "{program}: {errors:?}"
        );
    }
}

#[test]
fn physical_aliases_share_the_parse_and_scope_admission() {
    let scratch = Scratch::new();
    let module = scratch.file("One.jai", "f :: () -> s32 #no_context { return 7; }");
    fs::hard_link(&module, scratch.path().join("Two.jai")).unwrap();
    let source = scratch.file(
        "program.jai",
        "#import \"One\";\n#import \"Two\";\nmain :: () -> s32 #no_context { return f(); }",
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 2);
    assert_eq!(checked.counter(Counter::BodiesChecked), 2);
}

#[test]
fn basic_observer_requires_the_selected_physical_sibling_and_stock_bytes() {
    let scratch = Scratch::new();
    let root = scratch.path();
    fs::create_dir(root.join("Basic")).unwrap();
    let basic = scratch.file("Basic/module.jai", "");
    fs::hard_link(&basic, root.join("First.jai")).unwrap();
    let stock = include_str!("../../../modules/Basic/Memory_Observation.jai");
    let sibling = scratch.file("Basic/Memory_Observation.jai", stock);
    fs::hard_link(&sibling, root.join("alias.jai")).unwrap();
    scratch.file("Memory_Observation.jai", stock);
    let config = SessionConfig {
        module_dirs: vec![root.canonicalize().unwrap()],
        ..SessionConfig::default()
    };
    let check = |directives: &str, allowed| {
        let source = scratch.file("program.jai", &format!(
            "{directives}\n#run {{ scope := basic_begin_observation(); basic_end_observation(scope); }}"
        ));
        let checked = check_entry(&source, &config).unwrap();
        let errors = checked.diagnostics();
        if allowed {
            assert!(checked.is_ok(), "{errors:?}");
        } else {
            assert_eq!(errors.len(), 1, "{errors:?}");
            assert_eq!(errors[0].code, "UNREGISTERED_COMPILER_CALL", "{errors:?}");
        }
    };
    check(r#"#load "alias.jai"; #import "Basic";"#, true);
    // The first spelling of the entry file is not the selected import path.
    check(
        r#"#import "First"; #import "Basic"; #load "Basic/Memory_Observation.jai";"#,
        true,
    );
    check(
        r#"#import "First"; #import "Basic"; #load "Memory_Observation.jai";"#,
        false,
    );
    let direct = r#"#import "Basic"; #load "Basic/Memory_Observation.jai";"#;
    check(direct, true);
    fs::write(sibling, format!("{stock}\n")).unwrap();
    check(direct, false);
}

#[test]
fn local_imports_admit_only_selected_sites() {
    let scratch = Scratch::new();
    scratch.file(
        "Chosen.jai",
        "selected :: () -> s32 #no_context { return 7; }\nunused :: () { missing(); }",
    );
    let source = scratch.file(
        "program.jai",
        r#"
main :: () -> s32 #no_context {
    #if false { Absent :: #import "not-present"; }
    Chosen :: #import "Chosen";
    return Chosen.selected();
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 2);
    assert_eq!(checked.counter(Counter::BodiesChecked), 2);
}

#[test]
fn local_import_actuals_use_the_lexical_scope_before_publication() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        "#module_parameters(n: int); result :: n; #assert !#exists(seed);",
    );
    scratch.file("Offset.jai", "offset :: 2;");
    let source = scratch.file(
        "main.jai",
        r#"
seed :: 3;
answer :: () -> int #no_context {
    #if true { seed :: 42; }
    using P :: #import,file "P.jai"(seed);
    return result;
}
bare :: () -> int #no_context {
    #import,file "Offset.jai";
    seed :: 40;
    #import,file "P.jai"(seed + offset);
    return result;
}
observed :: #run answer();
other :: #run bare();
#assert observed == 42;
#assert other == 42;
#assert !#exists(result);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn local_import_actuals_do_not_skip_runtime_shadows() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    let source = scratch.file(
        "main.jai",
        r#"
seed :: 3;
main :: () -> int #no_context {
    seed := 42;
    #import,file "P.jai"(seed);
    return result;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked.diagnostics().iter().any(|diag| diag
            .message
            .contains("module argument cannot read a runtime value")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn local_import_actuals_query_runtime_locals_and_promoted_fields_by_type() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int); #assert n == 2;");
    let source = scratch.file(
        "main.jai",
        r#"
seed :: 3;
Box :: struct { seed: u16; }
main :: () {
    {
        seed: u16 = 42;
        P :: #import,file "P.jai"(size_of(seed));
    }
    using box := Box.{42};
    Q :: #import,file "P.jai"(size_of(seed));
    using other := Box.{1};
    R :: #import,file "P.jai"(size_of(box.seed));
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn local_import_actuals_reject_runtime_field_reads() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(n: int);");
    let runtime = "module argument cannot read a runtime value";
    for (other, argument, expected) in [
        ("", "seed", runtime),
        ("", "box.seed", runtime),
        (
            "using other := Box.{1};",
            "seed",
            "ambiguous promoted field `seed`",
        ),
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
seed :: 3;
Box :: struct {{ seed: u16; }}
main :: () {{
    using box := Box.{{42}};
    {other}
    P :: #import,file "P.jai"({argument});
}}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|diag| diag.message.contains(expected)),
            "{other} {argument}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn bare_import_in_a_file_section_reaches_siblings_but_not_clients() {
    let scratch = Scratch::new();
    scratch.file("Parenthesized.jai", "via_parentheses :: 17;");
    scratch.file(
        "Value.jai",
        r#"
#module_parameters(n: int);
read_value :: () -> int #no_context { return n; }
#scope_module
secret :: 41;
"#,
    );
    scratch.file("Extra.jai", "extra :: 25;");
    scratch.file(
        "imports.jai",
        r#"
#scope_file
(#import,file "Parenthesized.jai");
seed :: 40;
#if true {
    #import,file "Value.jai"(seed);
    #scope_module
    two :: 2;
}
A :: #import,file "Extra.jai";
using A;
#assert extra == 25;
"#,
    );
    scratch.file(
        "reader.jai",
        r#"
#assert via_parentheses == 17;
#assert !#exists(seed);
#assert !#exists(A);
#assert !#exists(extra);
#assert !#exists(secret);
answer :: () -> int #no_context { return read_value() + two; }
"#,
    );
    scratch.file("Facade.jai", "#load \"reader.jai\"; #load \"imports.jai\";");
    let source = scratch.file(
        "main.jai",
        r#"
#import,file "Facade.jai";
#assert !#exists(read_value);
#assert !#exists(two);
observed :: #run answer();
#assert observed == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn host_imports_follow_selected_file_blocks_across_loads() {
    let scratch = Scratch::new();
    scratch.file(
        "Tool.jai",
        r#"
#module_parameters(n: int);
imported_value :: () -> int { return n; }
unused :: () { missing(); }
#scope_module
private_name :: 13;
"#,
    );
    scratch.file("Nested.jai", "nested :: 7;");
    scratch.file(
        "consumer.jai",
        r#"
#scope_file
delta :: 2;
answer :: #run,host -> int { return imported_value() + delta; }
#assert answer == 42;
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
#load "consumer.jai";
#scope_file
seed :: 40;
#if false { #run,host { #import "not-present"; } }
#if true { #run,host {
    #import,file "Tool.jai"(seed);
    x := imported_value();
    #if false { #import "missing"; }
    { #import,file "Nested.jai"; #assert nested == 7; }
    #assert !#exists(nested);
} }
#run,host { #assert !#exists(private_name); #assert !#exists(nested); }
main :: () {
    v :: #run,host imported_value();
    #assert v == 40;
}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn host_imports_are_not_visible_to_ordinary_runs_runtime_or_peer_modules() {
    let scratch = Scratch::new();
    scratch.file("Tool.jai", "imported_value :: () -> int { return 42; }");
    scratch.file("Peer.jai", "#run,host { forbidden := imported_value(); }");
    let source = scratch.file(
        "main.jai",
        r#"
#run,host { #import,file "Tool.jai"; }
#run { forbidden := imported_value(); }
main :: () { forbidden := imported_value(); }
Peer :: #import,file "Peer.jai";
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    let errors = checked.diagnostics();
    assert_eq!(errors.len(), 3, "{errors:?}");
    assert!(
        errors
            .iter()
            .all(|diag| diag.message.contains("undeclared name imported_value")),
        "{errors:?}"
    );
}

#[test]
fn bare_local_import_resolves_stock_generic_exports_only_inside_its_block() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local-table.jai",
        r#"
#import "Basic";
exercise :: () -> s64 {
    #assert !#exists(table_find);
    #if false { #import "not-present"; }
    result: s64;
    {
        #import "Hash_Table";
        String_Table :: Table(string, s64);
        read :: (table: *String_Table) -> s64 {
            found, value := table_find(table, "answer");
            if !found return -1;
            return value;
        }
        Holder :: struct { table: Table(string, s64); }
        holder: Holder;
        table := *holder.table;
        init(table, 8);
        defer deinit(table);
        table_add(table, "answer", 42);
        result = read(table);
    }
    #assert !#exists(Table);
    #assert !#exists(table_find);
    return result;
}
value :: #run exercise();
#assert value == 42;
main :: () { assert(exercise() == value); }
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn bare_local_import_does_not_check_unused_bodies_or_export_private_names() {
    let scratch = Scratch::new();
    scratch.file(
        "Chosen.jai",
        "selected :: () -> s32 #no_context { return 7; }\nunused :: () { missing(); }\n#scope_module\nprivate :: 9;",
    );
    let source = scratch.file(
        "program.jai",
        r#"
main :: () -> s32 #no_context {
    #import "Chosen";
    #assert !#exists(private);
    return selected();
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 2);
    assert_eq!(checked.counter(Counter::BodiesChecked), 2);
}

#[test]
fn bare_local_qualifiers_select_exports_across_peer_views() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 40;\n#scope_module\nhidden :: 7;");
    scratch.file("B.jai", "v :: 2;");
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    #import "A";
    #import "A";
    #import "B";
    #assert !#exists(A.hidden);
    return A.v + B.v;
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn bare_local_qualifiers_respect_privacy_and_block_boundaries() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "v :: 40;\n#scope_module\nhidden :: 7;");
    for (body, error) in [
        (
            r#"#import "A"; x := A.hidden;"#,
            "unknown module member hidden",
        ),
        (r#"{ #import "A"; } x := A.v;"#, "undeclared name A"),
        (r#"#import,file "A.jai"; x := A.v;"#, "undeclared name A"),
    ] {
        let source = scratch.file("client.jai", &format!("main :: () {{ {body} }}"));
        let checked = check_entry(&source, &SessionConfig {
            module_dirs: vec![scratch.path().to_owned()],
            ..SessionConfig::default()
        })
        .unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(error)),
            "{body}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn local_module_using_preserves_export_identity_and_peer_overloads() {
    let scratch = Scratch::new();
    scratch.file(
        "A.jai",
        r#"
Item :: struct { n: int; }
pick :: (item: Item) -> int #no_context { return item.n; }
unused :: () { missing(); }
#scope_module
direct :: 40;
#scope_file
file_only :: 7;
"#,
    );
    scratch.file(
        "B.jai",
        "pick :: (v: string) -> int #no_context { return v.count; }\nblocked :: 1;",
    );
    let source = scratch.file(
        "client.jai",
        r#"
B :: #import,file "B.jai";
read :: () -> int #no_context {
    A :: #import,file "A.jai";
    result: int;
    {
        using A;
        using,except(blocked) B;
        #assert !#exists(blocked) && !#exists(direct) && !#exists(file_only);
        value: A.Item;
        value.n = A.direct;
        copy: Item = value;
        result = pick(copy) + pick("ab");
    }
    #assert !#exists(Item) && !#exists(pick);
    return result;
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn using_type_formal_opens_baked_statics_in_body_and_default_but_not_storage() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "formal.jai",
        r#"
Config :: struct { Value :: 31; spare: int; }
pick :: (using $C: Type, n: int = Value) -> int #expand {
    #assert !#exists(spare);
    return Value + n;
}
Inner :: struct { n: int; }
n :: true;
Outer :: struct { inner: Inner; #if n { using,only(n) inner; } }
read :: (using outer: Outer) -> int { return n; }
#assert #run read(.{.{31}}) == 31;
#assert #run pick(Config) == 62;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn aggregate_using_waits_for_guarded_aliases_in_either_order() {
    let scratch = Scratch::new();
    scratch.file("Loader.jai", "visible :: 3;");
    let source = scratch.file(
        "client.jai",
        r#"
P :: #import,file "Loader.jai";
visible :: 1;
Together :: struct {
    #if visible == 3 { a: int; } else { b: int; }
    #if true { using,only(visible) Owner; Owner :: P; }
}
Split :: struct {
    #if visible == 3 { a: int; } else { b: int; }
    using,only(visible) Owner;
    #if true { Owner :: P; }
}
Siblings :: struct {
    #if true { using,only(visible) Owner; }
    #if true { Owner :: P; }
    #if visible == 3 { a: int; } else { b: int; }
}
Cases :: struct {
    #if visible == 3 { a: int; } else { b: int; }
    #if 1 == { case 1; using,only(visible) Owner; #if true { Owner :: P; } }
}
Inserted :: struct {
    using,only(visible) Owner;
    #insert "Owner :: P;";
    #if visible == 3 { a: int; } else { b: int; }
}
main :: () {
    t: Together; t.a = 1; s: Split; s.a = 2; u: Siblings; u.a = 3;
    c: Cases; c.a = 4; i: Inserted; i.a = 5;
}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn aggregate_using_preserves_promoted_storage_under_static_names() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
Vec :: struct { x, y: int; }
Base :: struct { pos: Vec; }
Other :: 7;
x :: true;
Derived :: struct { using base: Base; pos :: Other; #if x { using,only(x) pos; } }
Unused :: struct { using base: Base; #if false { pos :: Missing; } using,only(x) pos; }
Guarded :: struct { using base: Base; #if x { pos :: Other; } using,only(x) pos; }
Absent :: struct { using base: Base; using,only(y) pos; #if #exists(y) { pos :: Other; } }
main :: () { d: Derived; d.x = 1; u: Unused; u.x = 2; g: Guarded; g.x = 3; a: Absent; a.y = 4; }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn using_type_formal_preserves_module_identity_and_filtered_families() {
    let scratch = Scratch::new();
    scratch.file(
        "Counter.jai",
        r#"
#module_parameters(n: int);
Self_Module :: #this;
allowed :: () -> int { return n; }
allowed :: (flag: bool) -> int { return ifx flag then 2 else 1; }
omitted :: 17;
Number :: s32;
count :: n;
Config :: struct {
    Owner :: Self_Module;
    using,only(allowed, Number, count) Owner;
    spare: int;
}
probe :: () -> int { return pick(Config); }
#scope_module
Result :: int;
pick :: (using $C: Type) -> C.Owner.Result #expand {
    return Owner.allowed() + C.Owner.allowed(true) + allowed() + C.allowed(true);
}
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
A :: #import,file "Counter.jai"(31);
B :: #import,file "Counter.jai"(7);
#assert A.Config.count == 31 && B.Config.count == 7;
read_number :: (using $C: Type) -> C.Number { return 42; }
#assert type_of(read_number(A.Config)) == s32;
#assert #run A.probe() == 66;
#assert #run B.probe() == 18;
#assert size_of(A.Config) == size_of(int);
read :: () -> int {
    using,only(allowed) A.Config;
    #assert !#exists(omitted) && !#exists(spare);
    x: A.Config.Number = 2;
    return allowed() + allowed(x == 2);
}
#assert #run read() == 33;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn using_type_formal_supplies_a_redirected_run_in_the_callers_scope() {
    let scratch = Scratch::new();
    scratch.file(
        "Methods.jai",
        r#"
allowed :: () -> int { return 31; }
allowed :: (flag: bool) -> int { return ifx flag then 2 else -1; }
#scope_module
secret :: 9;
"#,
    );
    scratch.file(
        "Generated.jai",
        r#"
Self_Module :: #this;
Config :: struct { Owner :: Self_Module; using,only(allowed) Owner; }
probe :: ($where: Code) -> bool #expand {
    #insert,scope(where) #code using struct {
        invoke :: (using $C: Type) -> C.Owner.Private_Proc_Type #expand {
            return #insert #run Owner.make();
        }
    };
    check := invoke(Config);
    return check(null);
}
#scope_module
#load "Methods.jai";
Private_T :: struct { value: int; }
Private_Proc_Type :: #type (x: *Private_T) -> bool;
make :: () -> Code #compile_time {
    return #code (x: *Owner.Private_T) -> bool { return allowed() == 31 && allowed(true) == 2; };
}
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
P :: #import,file "Generated.jai";
Owner :: 9;
#assert #run P.probe(#code 0);
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn using_type_formal_requires_a_constant_and_an_exported_selection() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "visible :: 3;\n#scope_module\nhidden :: 4;");
    for (body, error) in [
        (
            "Config :: struct { Value :: 31; } pick :: (using C: Type) -> int #expand { return Value; } #assert #run pick(Config) == 31;",
            "undeclared name Value",
        ),
        (
            r#"P :: #import,file "Provider.jai"; Config :: struct { Owner :: P; using,only(visible, hidden) Owner; } #assert size_of(Config) == 0;"#,
            "Owner does not export hidden",
        ),
        (
            r#"P :: #import,file "Provider.jai"; visible :: true; Config :: struct { #if visible { Owner :: P; } using,only(visible) Owner; } #assert size_of(Config) == 0;"#,
            "using would change an earlier lookup of visible",
        ),
    ] {
        let source = scratch.file("reject.jai", &format!("{body}\nmain :: () {{}}"));
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(error)),
            "{body}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn local_using_type_promotes_procedures_and_splices_a_bare_view() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local_using.jai",
        r#"
read :: ($where: Code) -> int #expand {
    #insert,scope(where) #code using struct {
        answer :: () -> int { return 61; }
    };
    return answer();
}
choose :: () -> int {
    Box :: struct {
        pick :: () -> int { return 1; }
        pick :: (x: bool) -> int { return 2; }
        pick :: (x: string) -> int { return x.count; }
        limit :: 999;
    }
    limit :: 4;
    pick :: () -> int { return 10; }
    using,only(pick) Box;
    return pick() + pick(true) + pick("abc") + limit;
}
#assert #run read(#code 1) == 61;
#assert #run choose() == 19;
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn local_module_using_ranks_values_and_overloads_at_their_lexical_level() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
v :: 42;
f :: 8;
pick :: (x: int) -> int #no_context {return x;}
pick :: (x: string) -> int #no_context {return x.count;}
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Provider.jai";
read :: () -> int #no_context {
    v :: 3;
    using M;
    result := v;
    { using M; result += v; }
    { using,except(v) M; result += v; }
    return result;
}
choose :: () -> int #no_context {
    pick :: (x: int) -> int #no_context {return 3;}
    f :: () -> int #no_context {return 1;}
    using M;
    result := pick(42) + pick("ab") + f();
    { using M; result += pick(42); }
    return result;
}
#assert #run read() == 48;
#assert #run choose() == 48;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn local_module_using_conflicts_with_peer_promotions_and_blocks_outer_calls() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "v :: 3; f :: 8;");
    for (body, error) in [
        (
            "S :: struct { v :: 3; } using S; using M; return v;",
            "ambiguous name `v`",
        ),
        (
            "f :: () -> int #no_context { return 3; } { using M; return f(); }",
            "callee is not a procedure",
        ),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "Provider.jai";
read :: () -> int #no_context {{ {body} }}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(error)),
            "{body}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn local_module_using_opens_at_the_statement_not_the_first_qualifier_read() {
    let scratch = Scratch::new();
    scratch.file("Outer.jai", "get :: () -> int #no_context { return 1; }");
    scratch.file(
        "Inner.jai",
        "get :: () -> int #no_context { return 14; }\nextra :: 7;",
    );
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Outer.jai";
read :: () -> int #no_context {
    quoted :: #code M.get();
    first := M.get();
    #assert !#exists(get);
    using,only(get) M :: #import,file "Inner.jai";
    #assert !#exists(extra);
    captured: int = #insert quoted;
    return first + captured + get();
}
#assert #run read() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn local_module_using_rejects_private_selections_and_conflicting_peers() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "value :: 1;\n#scope_module\ndirect :: 2;");
    scratch.file("B.jai", "value :: 3;");
    for (body, error) in [
        ("using,only(direct) A;", "does not export direct"),
        (
            r#"using A; using B :: #import,file "B.jai"; v := value;"#,
            "ambiguous name `value`",
        ),
        (
            r#"#import,file "B.jai"; using A; v := value;"#,
            "ambiguous name `value`",
        ),
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(r#"main :: () {{ A :: #import,file "A.jai"; {body} }}"#),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(error)),
            "{body}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn multiple_run_results_are_materialized_once_for_ctfe_and_native() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "multiple-run.jai",
        r#"
#no_reset executions: s64;
Payload :: struct { number: s8; text: string; letters: [2]u8; }
produce :: () -> s64, string, Payload #no_context {
    executions += 1;
    return executions, "title", .{number = -7, text = "cooked", letters = .[42, 43]};
}
exercise :: () -> s64 #no_context {
    count, title, payload :: #run produce();
    #assert count == 1;
    #assert title.count == 5;
    #assert payload.number == -7;
    _, copy, result := #run produce();
    sequence: s64;
    sequence, _, _ = #run produce();
    if copy.count != 5 || result.text.count != 6 || result.letters[1] != 43 return -1;
    if sequence != 3 || executions != 3 return -2;
    return count + payload.number + result.number;
}
answer :: #run exercise();
#assert answer == -13;
#program_export "main" main :: () -> s32 #c_call {
    if exercise() != answer return 1;
    return 0;
}
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    assert_eq!(built.checked.counter(Counter::ComptimeRuns), 4);
}

#[test]
fn discard_expressions_evaluate_their_operand_as_an_effect() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "run-discard.jai",
        r#"
#no_reset executions: int;
read :: () -> int, bool, int #must #no_context {
    executions += 1;
    return 7, true, 41;
}
#run #discard read();
#run (#discard read());
exercise :: () -> bool #no_context {
    before := executions;
    #discard read();
    quote :: #code (#discard read());
    #discard (#insert quote);
    return executions == before + 2;
}
#assert #run exercise();
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
}

#[test]
fn discarding_a_zero_result_run_does_not_require_a_value() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "discard-local-run.jai",
        "touch :: () #no_context {}
#run { #discard #run touch(); }
",
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 2);
}

#[test]
fn named_query_operands_inspect_the_same_run_at_file_and_body_scope() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "query-operand.jai",
        r#"
read :: () -> int, bool #must #no_context { return 7, true; }
T :: type_of(operand = (#run read()));
probe :: () -> bool #no_context { return T == type_of(operand = (#run read())); }
#assert #run probe();
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
}

#[test]
fn run_and_insert_lowers_both_statement_and_value_roots() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "run-and-insert.jai",
        r#"
step :: () -> string #no_context { return "x += 2;"; }
value :: () -> string #no_context { return "x + 3"; }
probe :: () -> int #no_context {
    x := 37;
    #run_and_insert step();
    return #run_and_insert value();
}
#assert #run probe() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
}

#[test]
fn run_retains_void_marker_result_slots() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "run-markers.jai",
        r#"
leading :: () -> void, s64 #no_context {
    a: [1]void;
    return a[0], 19;
}
trailing :: () -> s64, void #no_context {
    a: [1]void;
    return 23, a[0];
}
Row :: struct { payload: s64; marker: void; tags: [2]void; }
make :: () -> Row #no_context { return .{payload=2}; }
consume :: (marker: void, n: s64) -> s64 #no_context { return n; }
probe :: () -> s64 #no_context {
    row :: #run make();
    if row.tags.count != row.payload return -1;
    marker, left := #run leading();
    right, _ := #run trailing();
    _, a := leading();
    b, _ := trailing();
    if a != left || b != right return -2;
    return consume(marker, consume(row.marker, left) + consume(row.tags[1], right));
}
#assert #run probe() == 42;
#program_export main :: () -> s32 #c_call {
    if probe() != 42 return 1;
    return 0;
}
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());

    let empty = "empty :: () #no_context {}";
    for (use_site, error) in [
        (
            "_, _ := #run empty();",
            "more assignment targets than #run results",
        ),
        (
            "main :: () { a := #run empty(); }",
            "expression produces no value",
        ),
        (
            "main :: () { a := false && (#run empty()); }",
            "expression produces no value",
        ),
    ] {
        let source = scratch.file("run-no-result.jai", &format!("{empty} {use_site}"));
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(error)),
            "{use_site}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn imported_member_lookup_does_not_wait_for_enclosing_layout() {
    let scratch = Scratch::new();
    let source = scratch.file("program.jai", r#"#import "Types"; #assert N == 8;"#);
    let options = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    for module in [
        "N :: size_of(S.I); S :: struct { I :: struct { a:s64; } x:[N]u8; }",
        "N :: S.K; S :: struct { #if true { K :: 8; } x:[N]u8; }",
        "N :: size_of(S(int).I); S :: struct(T: Type) { I :: struct { a:s64; } x:[N]u8; }",
    ] {
        scratch.file("Types.jai", module);
        let checked = check_entry(&source, &options).unwrap();
        assert!(checked.is_ok(), "{module}: {:?}", checked.diagnostics());
    }
    scratch.file(
        "Types.jai",
        "N :: size_of(S.I); S :: struct { I :: struct { a:[N]u8; } x:[N]u8; }",
    );
    let checked = check_entry(&source, &options).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.code == "DEPENDENCY_CYCLE"
                && d.notes
                    .iter()
                    .any(|note| note.message.contains("`I` waits for `N`"))),
        "{:?}",
        checked.diagnostics()
    );

    for (field, message) in [
        ("x:Missing;", "unknown type Missing"),
        ("#assert false;", "compile-time assertion failed"),
    ] {
        let module =
            format!("N :: size_of(S.I); S :: struct {{ I :: struct {{ a:s64; }} {field} }}");
        scratch.file("Types.jai", &module);
        let checked = check_entry(&source, &options).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(message)),
            "{module}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn using_global_validates_unused_constants_and_keeps_selected_bindings() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        timing_mode: jai_session::TimingMode::Trace,
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let module = |members: &str| {
        scratch.file(
            "Table.jai",
            &format!("Regs :: struct {{ {members} }} r: Regs; using r;"),
        );
    };
    let source = scratch.file("program.jai", r#"#import "Table";"#);
    for (members, message) in [
        (
            "K :: 0x100000000000000000000000000000000;",
            "128-bit magnitude limit",
        ),
        ("K : u8 : 300;", "outside the range"),
        ("K :: 7; K :: 9;", "duplicate struct field"),
    ] {
        module(members);
        let checked = check_entry(&source, &config).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(message)),
            "{members}: {:?}",
            checked.diagnostics()
        );
    }
    module(
        r#"
        K, ALSO :: 0xFE, 254; UNUSED_TOKEN :: 42;
        #if true { Width :: 2 + 2; Label :: "x"; } else { Width :: unknown; Label :: false; }
        bytes: [Width]u8;
        f :: (n: s64) -> s64 #no_context { return K + n; }
        f :: (s: string) -> s64 #no_context { return s.count; }
    "#,
    );
    let client = scratch.file(
        "client.jai",
        r#"
        #import "Table";
        #assert K == 254 && ALSO == K; #assert Width == 4;
        Alias :: Label; #assert Alias == "x";
        E :: enum s8 { Mask :: K; }
        #assert cast(s64) E.Mask == -2;
        #assert f(1) == 255; #assert f("abc") == 3;
        check :: () -> s64 #no_context { K :: 6; return f(K); }
        #assert check() == 260;
    "#,
    );
    let checked = check_entry(&client, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    // Width needs checking. Neither a read nor namespace admission should
    // park a reader for a bare literal that was already checked.
    let scheduled = |name: &str| {
        checked
            .named_phase_spans()
            .any(|(_, label)| label.split_whitespace().next() == Some(name))
    };
    assert!(scheduled("Width"));
    assert!(!scheduled("UNUSED_TOKEN"));
    assert!(!scheduled("ALSO"));

    // Same value, but only the hexadecimal literal supplies mask bits.
    let decimal = scratch.file(
        "decimal.jai",
        r#"
        #import "Table";
        E :: enum s8 { Mask :: ALSO; }
        #assert cast(s64) E.Mask == -2;
    "#,
    );
    let rejected = check_entry(&decimal, &config).unwrap();
    assert!(
        rejected
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("outside the range of `s8`")),
        "{:?}",
        rejected.diagnostics()
    );
}

#[test]
fn nested_aggregate_constants_select_their_lexical_namespace() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "program.jai",
        r#"
VALUE :: 99;
Outer :: struct {
    VALUE :: 7;
    Inner :: struct { payload: s32 = VALUE; }
    nested: Inner;
}
main :: () -> s32 #no_context {
    inner: Outer.Inner;
    return inner.payload + Outer.VALUE - 14;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn sibling_conditionals_wait_only_on_names_their_branches_can_publish() {
    let scratch = Scratch::new();
    scratch.file(
        "Preload.jai",
        "Operating_System_Tag :: enum { LINUX; WINDOWS; WASM; }",
    );
    scratch.file(
        "Options.jai",
        r#"
#module_parameters()(ENABLED: bool = true);
#scope_file
#if OS == .LINUX {
    platform_enabled :: true;
}
#if ENABLED {
    #if platform_enabled {
        #scope_export
        selected :: () -> s32 #no_context { return 7; }
    }
}
#if OS != .LINUX {
    #scope_export
    selected :: () -> s32 #no_context { return missing_in_inactive_branch; }
}
"#,
    );
    let source = scratch.file(
        "program.jai",
        r#"
#import "Options";
main :: () -> s32 #no_context { return selected(); }
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        target: jai_semantic_model::Target::LinuxX64,
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::BodiesChecked), 2);
}

#[test]
fn decorated_procedure_is_the_export_target() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "program.jai",
        r#"
#program_export "main" main :: () -> s32 #c_call { return 0; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::BodiesChecked), 1);
}

#[test]
fn comptime_initializer_and_callback_lower_to_native_ir() {
    let scratch = Scratch::new();
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/native_callback.jai");
    let built = jai_session::build_native_program(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .expect("the callback should lower to certified JIR");
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    assert_eq!(built.checked.counter(Counter::ComptimeRuns), 1);
}

#[test]
fn stock_hello_builds_certified_native_program() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "hello.jai",
        "#import \"Basic\";\n\nmain :: () {\n    print(\"Hello, world!\\n\");\n}\n",
    );
    let modules_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules");
    let config = SessionConfig {
        module_dirs: vec![modules_dir],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).expect("stock hello.jai check call");
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let built = jai_session::build_native_program(&source, &config)
        .expect("stock hello should build a certified native program");
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn windows_project_library_flags_apply_only_to_stems() {
    use jai_semantic_model::{LinkerLibraryIdentity as L, ResolvedLibraryRequest, Target};

    let scratch = Scratch::new();
    for (modifier, stem) in [
        ("", L::Path(scratch.path().join("peer"))),
        (
            ",no_static_library",
            L::ImportLibrary(scratch.path().join("peer")),
        ),
        (",no_dll", L::PreferArchive(scratch.path().join("peer"))),
    ] {
        let source = scratch.file(
            "consumer.jai",
            &format!(
                r#"
shared :: #library{modifier},link_always "peer";
image :: #library{modifier},link_always "peer.dll";
imports :: #library{modifier},link_always "peer.dll.lib";
archive :: #library{modifier},link_always "peer.lib";
#program_export "main" main :: () -> s32 #c_call {{ return 0; }}
"#
            ),
        );
        let built = jai_session::build_native_program(&source, &SessionConfig {
            target: Target::WindowsX64,
            ..SessionConfig::default()
        })
        .unwrap();
        assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
        for expected in [
            stem,
            L::Path(scratch.path().join("peer.dll")),
            L::Path(scratch.path().join("peer.dll.lib")),
            L::Path(scratch.path().join("peer.lib")),
        ] {
            let identity = ResolvedLibraryRequest::External(expected);
            assert!(
                built.libraries.iter().any(|lib| lib.identity == identity),
                "missing {identity:?} for {modifier}"
            );
        }
    }
}

#[test]
fn shared_framework_binary_is_not_a_dylib_stem() {
    use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest, Target};

    let scratch = Scratch::new();
    let source = scratch.file(
        "consumer.jai",
        r#"
peer :: #library,no_static_library,link_always "Peer.framework/Peer";
versioned :: #library,no_static_library,link_always "Peer.framework/Versions/A/Peer";
helper :: #library,no_static_library,link_always "Peer.framework/Helpers/Extra";
dotted :: #library,no_static_library,link_always "peer.so.debug.2";
soname :: #library,no_static_library,link_always "peer.so.1.2";
#program_export "main" main :: () -> s32 #c_call { return 0; }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig {
        target: Target::MacosX64,
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    for path in [
        "Peer.framework/Peer",
        "Peer.framework/Versions/A/Peer",
        "Peer.framework/Helpers/Extra.dylib",
        "peer.so.debug.2.dylib",
        "peer.so.1.2",
    ] {
        let identity = ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(
            scratch.path().join(path),
        ));
        assert!(
            built.libraries.iter().any(|lib| lib.identity == identity),
            "missing {identity:?}"
        );
    }
}

#[test]
fn macos_system_libraries_distinguish_logical_names_from_exact_files() {
    use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest, Target};
    let scratch = Scratch::new();
    let source = scratch.file(
        "mac.jai",
        r#"
peer :: #library,system,link_always "libPeer.tbd";
dotted :: #library,system,link_always "org.socket";
exact :: #library,system,link_always "libSomething.so.thing";
#program_export "main" main :: () -> s32 #c_call { return 0; }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig {
        target: Target::MacosX64,
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    for request in [
        LinkerLibraryIdentity::SystemFilename("libPeer.tbd".into()),
        LinkerLibraryIdentity::LogicalName("org.socket".into()),
        LinkerLibraryIdentity::SystemFilename("libSomething.so.thing".into()),
    ] {
        let expected = ResolvedLibraryRequest::External(request);
        assert!(
            built
                .libraries
                .iter()
                .any(|library| library.identity == expected),
            "missing {expected}"
        );
    }
}

#[test]
fn cross_library_keeps_logical_libc_and_exact_system_names() {
    use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest, Target};

    let scratch = Scratch::new();
    scratch.file("Libs.jai", r#"crt :: #system_library "libc";"#);
    let source = scratch.file(
        "cross.jai",
        r#"
M :: #import,file "Libs.jai";
crt :: 42;
exact :: #library,system,link_always "libExample.LiB";
magnitude :: (x: s32) -> s32 #foreign M.crt "abs";
#assert #run magnitude(-42) == 42;
#program_export "main" main :: () -> s32 #c_call { return magnitude(-42); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig {
        target: if cfg!(windows) {
            Target::LinuxX64
        } else {
            Target::WindowsX64
        },
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    for request in [
        LinkerLibraryIdentity::LogicalName("libc".into()),
        LinkerLibraryIdentity::SystemFilename("libExample.LiB".into()),
    ] {
        let expected = ResolvedLibraryRequest::External(request);
        assert!(
            built
                .libraries
                .iter()
                .any(|library| library.identity == expected),
            "missing {expected}"
        );
    }
}

#[test]
fn invalid_foreign_operands_do_not_become_unbound_symbols() {
    let scratch = Scratch::new();
    scratch.file(
        "Libs.jai",
        r#"value :: 1; #scope_file missing :: #system_library "libc";"#,
    );
    for (declaration, expected) in [
        (
            "x :: () -> s32 #foreign missing #elsewhere missing;",
            "duplicate linkage directive #elsewhere",
        ),
        (
            "x: s32 #elsewhere missing #elsewhere missing;",
            "duplicate linkage directive #elsewhere",
        ),
        (
            r#"x :: () -> s32 #foreign "";"#,
            "empty or NUL-containing #foreign symbol",
        ),
        (
            r#"x :: () -> s32 #elsewhere "a" "\x00";"#,
            "empty or NUL-containing #elsewhere symbol",
        ),
        (
            r#"x :: () -> s32 #foreign "\xff";"#,
            "#foreign symbol must be UTF-8",
        ),
        (
            r#"x: s32 #elsewhere "a" "\xff";"#,
            "#elsewhere symbol must be UTF-8",
        ),
        (
            "x :: () -> s32 #foreign M.missing;",
            "foreign library missing is not defined",
        ),
        (
            "x :: () -> s32 #foreign M.value;",
            "does not name a library declaration",
        ),
        (
            "x :: () -> s32 #foreign M.value();",
            "expected a library name or module path",
        ),
        (
            "x: s32 #elsewhere M.missing;",
            "foreign library missing is not defined",
        ),
    ] {
        let text = format!(
            r#"
M :: #import,file "Libs.jai";
missing :: #system_library "libc";
{declaration}
main :: () {{ y := x; }}
"#
        );
        let source = scratch.file("program.jai", &text);
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        let diagnostic = checked
            .diagnostics()
            .iter()
            .find(|d| d.code == "JAI_CHECK" && d.message.contains(expected))
            .unwrap_or_else(|| panic!("{declaration}: {:?}", checked.diagnostics()));
        if declaration.contains("M.missing") {
            let (_, span) = diagnostic.location.unwrap();
            assert_eq!(&text[span.start as usize..span.end as usize], "M.missing");
        }
    }
}

#[test]
fn bundled_library_identity_requires_the_captured_module_root() {
    use jai_module_libraries::{ModuleLibraryIdentity, ProviderInputs};
    use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest, Target};

    let scratch = Scratch::new();
    let fixtures = ["modules", "override"];
    for root in fixtures {
        fs::create_dir_all(scratch.path().join(root).join("stb_image")).unwrap();
        scratch.file(
            &format!("{root}/stb_image/module.jai"),
            r#"
#scope_module
stb :: #library "linux/stb_image";
#scope_export
other :: () -> s32 #foreign stb "probe";
probe :: () -> s32 #foreign stb;
later :: () -> s32 #foreign stb "probe";
#assert type_of(other) == type_of(probe);
cell: s32 #elsewhere stb "shared_counter";
"#,
        );
    }
    let entry = scratch.file(
        "main.jai",
        r#"
#import "stb_image";
#program_export "main" main :: () -> s32 #c_call { return later() + probe() + cell; }
"#,
    );
    let modules = scratch.path().join("modules");
    let inputs =
        ProviderInputs::capture_development(&modules, &[], scratch.path(), scratch.path()).unwrap();
    for (root, expected) in [
        (
            modules,
            ResolvedLibraryRequest::Bundled(ModuleLibraryIdentity::StbImage),
        ),
        (
            scratch.path().join("override"),
            ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(
                scratch.path().join("override/stb_image/linux/stb_image"),
            )),
        ),
    ] {
        let config = SessionConfig {
            module_dirs: vec![root],
            target: Target::LinuxArm64,
            provider_inputs: std::sync::Arc::clone(&inputs),
            ..SessionConfig::default()
        };
        let built = jai_session::build_native_program(&entry, &config).unwrap();
        let [library] = built.libraries.as_slice() else {
            panic!("expected one demanded library");
        };
        assert_eq!(library.identity, expected);
        assert_eq!(library.symbols.len(), 2);
        for (name, expected) in [("probe", "probe ::"), ("shared_counter", "cell: s32")] {
            let site = library.symbols[name].expect("retained declaration");
            let bytes = built
                .checked
                .source_bytes(site.file)
                .expect("foreign declaration file");
            assert!(
                bytes[site.span.start as usize..site.span.end as usize]
                    .starts_with(expected.as_bytes())
            );
        }
    }
}

#[test]
fn runtime_parameters_follow_each_workspaces_output_and_startup() {
    use jai_engine::{BuildOptions, OutputType, ToggleCheck};
    use jai_session::{MultiWorkspaceSession, WorkspaceId};

    let scratch = Scratch::new();
    scratch.file(
        "Runtime_Support.jai",
        r#"#module_parameters(ENABLE_BACKTRACE_ON_CRASH: bool, DEFINE_INITIALIZATION: bool,
                             DEFINE_SYSTEM_ENTRY_POINT: bool);
#scope_export
has_entry :: DEFINE_SYSTEM_ENTRY_POINT;
has_init :: DEFINE_INITIALIZATION;
has_backtrace :: ENABLE_BACKTRACE_ON_CRASH;"#,
    );
    let build = scratch.file(
        "build.jai",
        "#assert has_entry && has_init && has_backtrace;",
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    };
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &config).unwrap();
        let mut direct = BuildOptions {
            entry_point_name: "kernel_entry".into(),
            additional_linker_arguments: vec!["-ekernel_entry".into(), "-Tlink.ld".into()],
            ..Default::default()
        };
        direct.commonly_propagated.backtrace_on_crash = ToggleCheck::OFF;
        let kernel = session.create_workspace(direct).unwrap();
        session
            .add_build_string(
                kernel,
                b"#assert !has_entry && has_init && !has_backtrace;".to_vec(),
            )
            .unwrap();
        let mut workspaces = vec![kernel, WorkspaceId::BUILD];
        for output_type in [
            OutputType::OBJECT_FILE,
            OutputType::SHARED_LIBRARY,
            OutputType::NO_OUTPUT,
        ] {
            let child = session
                .create_workspace(BuildOptions {
                    output_type,
                    ..Default::default()
                })
                .unwrap();
            session
                .add_build_string(
                    child,
                    b"#assert !has_entry && has_init && has_backtrace;".to_vec(),
                )
                .unwrap();
            workspaces.push(child);
        }
        for id in workspaces {
            session.check_to_quiescence(id).unwrap();
            assert!(
                !session.has_errors(id).unwrap(),
                "{id:?}: {:?}",
                session.diagnostics(id).unwrap().collect::<Vec<_>>()
            );
        }

        // The build file can suppress its own publication after inspecting
        // the selected entry. A second options update must not forget it.
        let initial = session.build_options(WorkspaceId::BUILD).unwrap().clone();
        assert_eq!(initial.frozen_target().unwrap().physical(), config.target);
        let update =
            |kind, name: &str, args: Vec<String>| jai_session::SessionRequest::SetBuildOptions {
                workspace: WorkspaceId::BUILD,
                options: Box::new(BuildOptions {
                    output_type: kind,
                    entry_point_name: name.into(),
                    additional_linker_arguments: args,
                    ..initial.clone()
                }),
            };
        for _ in 0..2 {
            session
                .serve(update(OutputType::NO_OUTPUT, "main", vec![]))
                .unwrap();
        }
        // Both definitions are consumed. An empty name contradicts both;
        // initialization is declared first by this provider.
        for (change, formal) in [
            (
                update(OutputType::OBJECT_FILE, "main", vec![]),
                "DEFINE_SYSTEM_ENTRY_POINT",
            ),
            (
                update(OutputType::NO_OUTPUT, "main", vec!["-emain".into()]),
                "DEFINE_SYSTEM_ENTRY_POINT",
            ),
            (
                update(OutputType::NO_OUTPUT, "", vec![]),
                "DEFINE_INITIALIZATION",
            ),
        ] {
            let Err(error) = session.serve(change) else {
                panic!("discarded the selected entry")
            };
            assert!(error.to_string().contains(formal), "{error}");
        }
        assert_eq!(
            session
                .build_options(WorkspaceId::BUILD)
                .unwrap()
                .output_type,
            OutputType::NO_OUTPUT
        );
        session
            .serve(update(OutputType::EXECUTABLE, "main", vec![]))
            .unwrap();
    });
}

#[test]
fn workspace_updates_preserve_the_admitted_target_not_the_session_default() {
    use jai_semantic_model::{FrozenTarget, Target};
    use jai_session::{MultiWorkspaceSession, SessionRequest, WorkspaceId};

    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "");
    let config = SessionConfig {
        target: Target::WindowsX64,
        ..Default::default()
    };
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &config).unwrap();
        let mut options = session.build_options(WorkspaceId::BUILD).unwrap().clone();
        assert_eq!(options.frozen_target().unwrap().physical(), config.target);
        options.apply_frozen_target(&FrozenTarget::of(Target::LinuxX64));
        let child = session.create_workspace(options.clone()).unwrap();
        session
            .add_build_string(child, b"x :: 1;".to_vec())
            .unwrap();
        options.output_executable_name = b"child".to_vec();
        let update = |workspace| SessionRequest::SetBuildOptions {
            workspace,
            options: Box::new(options.clone()),
        };
        session.serve(update(child)).unwrap();
        let Err(error) = session.serve(update(WorkspaceId::BUILD)) else {
            panic!("retargeted the build workspace after source admission");
        };
        assert!(
            error.to_string().contains("cannot change target"),
            "{error}"
        );
        assert_eq!(session.build_options(child), Some(&options));
    });
}

#[test]
fn runtime_parameters_freeze_on_use_not_on_provider_admission() {
    use jai_engine::{BuildOptions, RuntimeSupportDefinitions};
    use jai_session::{MultiWorkspaceSession, SessionRequest};

    let scratch = Scratch::new();
    scratch.file(
        "Runtime_Support.jai",
        r#"#module_parameters(DEFINE_INITIALIZATION: bool, provider_default := 7);
#assert provider_default == 7;
#scope_export
has_init :: DEFINE_INITIALIZATION;"#,
    );
    let build = scratch.file("build.jai", "");
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    };
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &config).unwrap();
        let workspace = session.create_workspace(BuildOptions::default()).unwrap();
        session.check_to_quiescence(workspace).unwrap();
        let change = |definitions| {
            let mut options = BuildOptions::default();
            options.commonly_propagated.runtime_support_definitions = definitions;
            SessionRequest::SetBuildOptions {
                workspace,
                options: Box::new(options),
            }
        };
        session
            .serve(change(RuntimeSupportDefinitions::OMIT))
            .unwrap();
        session
            .add_build_string(workspace, b"#assert !has_init;".to_vec())
            .unwrap();
        session.check_to_quiescence(workspace).unwrap();
        assert!(
            !session.has_errors(workspace).unwrap(),
            "{:?}",
            session.diagnostics(workspace).unwrap().collect::<Vec<_>>()
        );
        let Err(error) = session.serve(change(RuntimeSupportDefinitions::ENTRY_POINT_AND_INIT))
        else {
            panic!("a consumed initialization parameter changed");
        };
        let message = error.to_string();
        assert!(
            message.contains("DEFINE_INITIALIZATION") && message.contains("Runtime_Support.jai:1:"),
            "{message}"
        );
        assert_eq!(
            session
                .build_options(workspace)
                .unwrap()
                .commonly_propagated
                .runtime_support_definitions,
            RuntimeSupportDefinitions::OMIT
        );
    });
}

#[test]
fn preload_storage_size_freezes_on_use_even_without_output() {
    use jai_engine::{BuildOptions, OutputType};
    use jai_session::{MultiWorkspaceSession, SessionRequest};

    let scratch = Scratch::new();
    scratch.file("Preload.jai", "");
    let build = scratch.file("build.jai", "");
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    };
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &config).unwrap();
        let options = |temporary_storage_size| BuildOptions {
            output_type: OutputType::NO_OUTPUT,
            temporary_storage_size,
            ..Default::default()
        };
        let workspace = session.create_workspace(options(4096)).unwrap();
        let change = |size| SessionRequest::SetBuildOptions {
            workspace,
            options: Box::new(options(size)),
        };
        session.check_to_quiescence(workspace).unwrap();
        for invalid in [0, i64::MAX as u64 + 1] {
            let Err(error) = session.serve(change(invalid)) else {
                panic!("accepted invalid temporary storage size {invalid}")
            };
            assert!(
                error.to_string().contains("temporary_storage_size"),
                "{error}"
            );
        }
        session.serve(change(5120)).unwrap();
        session.add_build_string(workspace,
            b"#assert type_of(TEMPORARY_STORAGE_SIZE) == s64; #assert TEMPORARY_STORAGE_SIZE == 5120;".to_vec(),
        ).unwrap();
        session.check_to_quiescence(workspace).unwrap();
        assert!(
            !session.has_errors(workspace).unwrap(),
            "{:?}",
            session.diagnostics(workspace).unwrap().collect::<Vec<_>>()
        );
        session.serve(change(5120)).unwrap();
        let Err(error) = session.serve(change(4096)) else {
            panic!("changed a consumed Preload constant")
        };
        assert!(
            error.to_string().contains("TEMPORARY_STORAGE_SIZE"),
            "{error}"
        );
        assert_eq!(
            session
                .build_options(workspace)
                .unwrap()
                .temporary_storage_size,
            5120
        );
    });
}

#[test]
fn linux_runtime_libc_uses_its_authored_posix_library_handle() {
    let scratch = Scratch::new();
    let posix = scratch.file("POSIX.jai", "libc :: #system_library \"libc\";");
    scratch.file(
        "Runtime_Support.jai",
        r#"
#scope_export
runtime_test :: () -> s32 #no_context { return getpid(); }
#scope_file
POSIX :: #import "POSIX";
getpid :: () -> s32 #foreign libc;
"#,
    );
    let source = scratch.file(
        "program.jai",
        r#"#program_export "main" main :: () -> s32 #c_call { return runtime_test(); }"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        target: jai_semantic_model::Target::LinuxX64,
        ..SessionConfig::default()
    })
    .expect("runtime linkage retains the exported POSIX handle");
    let [library] = built.libraries.as_slice() else {
        panic!("expected one selected POSIX library");
    };
    assert!(library.symbols.keys().map(AsRef::as_ref).eq(["getpid"]));
    assert_eq!(
        built.checked.source_path(library.file),
        Some(posix.as_path())
    );
}

#[test]
fn qualified_module_callback_keeps_the_loaded_enum_identity() {
    let scratch = Scratch::new();
    scratch.file("Handler.jai", "#if true #load \"platform.jai\";");
    scratch.file(
        "platform.jai",
        r#"
init :: (handler: Handler_Proc = handle) { handler(.BUS, null, null); }
handle :: (signal: Signal, info: *Info, data: *void) #c_call {}
Handler_Proc :: #type (signal: Signal, info: *Info, data: *void) #c_call;
Info :: struct { code: s32; }
#scope_module
using Signal;
Signal :: enum s32 { BUS :: 7; }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
main :: () { H.init(callback); }
callback :: (signal: H.Signal, info: *H.Info, data: *void) #c_call {
    H.handle(signal, info, data);
}
H :: #import,file "Handler.jai";
#assert !#exists(H.Signal) && !#exists(H.BUS);
#assert #exists(H.Signal.BUS);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn qualified_module_merges_direct_overloads_and_resolves_named_aliases() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
pick :: (v: string) -> int #no_context { return v.count; }
#scope_module
pick :: (v: int, n := 1) -> int #no_context { return v+n; }
State :: struct { field: int; }
value :: 20;
"#,
    );
    scratch.file(
        "Facade.jai",
        "#scope_module\nChild :: #import,file \"Provider.jai\";",
    );
    let source = scratch.file(
        "main.jai",
        r#"
F :: #import,file "Facade.jai";
P :: F.Child;
Picker :: #type (int, int) -> int #no_context;
#assert !#exists(F.Child) && !#exists(P.value) && #exists(P.pick);
check :: () -> int #no_context {
    Local :: #import,file "Provider.jai";
    state: F.Child.State;
    local_state: Local.State;
    local_state.field = F.Child.value;
    state = local_state;
    selected: Picker = P.pick;
    return F.Child.pick(state.field) + selected(Local.value, 0) + P.pick("x");
}
#assert #run check() == 42;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn qualified_module_is_shadowed_by_a_promoted_local() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
#scope_module
y: int;
f :: () -> int #no_context { return 12; }
T :: struct { a: int; }
"#,
    );
    scratch.file("Facade.jai", "Child :: #import \"Provider\";");
    let source = scratch.file(
        "main.jai",
        r#"
P :: #import "Provider";
#import "Facade";
R :: struct { y: int; T :: u8; f :: () -> int #no_context { return 9; } }
S :: struct { P: R; }
local :: () -> int #no_context {
    using o: S;
    v: P.T;
    P.y = 9;
    return o.P.y + P.f() + size_of(type_of(v));
}
#assert #run local() == 19;
through_alias :: () -> int #no_context {
    v: Facade.Child.T;
    v.a = Facade.Child.f();
    Facade.Child.y = v.a;
    return Facade.Child.y;
}
#assert #run through_alias() == 12;
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn qualified_module_typed_selection_includes_exported_using_overloads() {
    let scratch = Scratch::new();
    scratch.file(
        "Base.jai",
        "pick :: (v: string) -> int #no_context { return v.count; }",
    );
    scratch.file(
        "Other.jai",
        "pick :: (v: string) -> int #no_context { return 50; }",
    );
    let source = scratch.file(
        "main.jai",
        r#"
P :: #import,file "Provider.jai";
Picker :: #type (string) -> int #no_context;
check :: () -> int #no_context {
    selected: Picker = P.pick;
    return selected("hello");
}
#assert #run check() == 5;
"#,
    );
    for (declarations, error) in [
        (
            "#scope_module\npick :: (v: int) -> int #no_context { return v; }",
            None,
        ),
        (
            "#scope_module\npick :: (v: string) -> int #no_context { return 5; }",
            None,
        ),
        ("#scope_module\npick :: 42;", Some("cannot convert")),
        (
            "Other :: #import,file \"Other.jai\"; using,only(pick) Other;\n#scope_module\npick :: (v: int) -> int #no_context { return v; }",
            Some("no unique pick overload"),
        ),
    ] {
        scratch.file(
            "Provider.jai",
            &format!("Base :: #import,file \"Base.jai\"; using,only(pick) Base;\n{declarations}"),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if let Some(error) = error {
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains(error)),
                "{declarations}: {:?}",
                checked.diagnostics()
            );
        } else {
            assert!(
                checked.is_ok(),
                "{declarations}: {:?}",
                checked.diagnostics()
            );
        }
    }
}

#[test]
fn qualified_module_does_not_follow_private_views_or_lexical_parents() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "parent_only :: 11;");
    scratch.file("Dependency.jai", "imported :: 8;");
    scratch.file(
        "Provider.jai",
        r#"
visible :: 42;
#scope_module
own :: 17;
#import "Dependency";
using Kind;
Kind :: enum { PROMOTED; }
#scope_file
file_only :: 10;
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let source = scratch.file(
        "client.jai",
        r#"
P :: #import "Provider";
using P;
#import "Provider";
#assert P.own == 17 && visible == 42 && Provider.visible == 42;
#assert !#exists(own) && !#exists(P.own) && !#exists(PROMOTED);
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    for (name, access) in [
        ("file_only", "P.file_only"),
        ("parent_only", "P.parent_only"),
        ("imported", "P.imported"),
        ("PROMOTED", "P.PROMOTED"),
        ("own", "Provider.own"),
    ] {
        let source = scratch.file(
            "denied.jai",
            &format!("P :: #import \"Provider\"; #import \"Provider\"; attempt :: {access};"),
        );
        let checked = check_entry(&source, &config).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(&format!("module member {name}"))),
            "{access}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn exists_resolves_qualified_types_but_only_probes_the_leaf() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
Api :: enum { VALID; }
Outer :: struct {
    Inner :: struct {
        method :: () { missing_symbol(); }
        field: int;
    }
}
#scope_module
hidden :: 42;
"#,
    );
    scratch.file("Facade.jai", r#"Child :: #import,file "Provider.jai";"#);
    let source = scratch.file(
        "main.jai",
        r#"
P :: #import,file "Provider.jai";
F :: #import,file "Facade.jai";
Alias :: P.Api;
#assert #exists(P.Api.VALID) && #exists(Alias.VALID) && !#exists(P.Api.UNKNOWN);
#assert #exists(P.Outer.Inner.method) && #exists(P.Outer.Inner.field);
#assert #exists(F.Child.Api) && !#exists(F.Child.hidden);
#assert #exists(F.Child.Api.VALID) && !#exists(F.Child.Outer.Inner.absent);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn qualified_module_exists_observes_only_exports_without_demanding_bodies() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "from_parent :: 42;");
    scratch.file(
        "Lookup.jai",
        r#"
#if true { present :: () { missing_symbol(); } }
#scope_module
private_name :: 8;"#,
    );
    scratch.file("Peer.jai", "seen :: 7; Mode :: enum { ACTIVE; }");
    let source = scratch.file(
        "main.jai",
        r#"
L :: #import "Lookup";
#import "Peer";
#assert #exists(L.present) && #exists(Peer.seen);
#assert #exists(Peer.Mode.ACTIVE) && !#exists(Peer.Mode.UNKNOWN);
#assert !#exists(L.private_name) && !#exists(L.unknown);
#assert #exists(from_parent) && !#exists(L.from_parent) && !#exists(Peer.from_parent);
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let demand = scratch.file(
        "demand.jai",
        r#"L :: #import "Lookup"; main :: () { L.present(); }"#,
    );
    let checked = check_entry(&demand, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("undeclared name missing_symbol")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn context_includes_imports_behind_sibling_conditional_loads() {
    let scratch = Scratch::new();
    scratch.file(
        "Conditional_Context.jai",
        r#"#if OS == .LINUX #load "linux.jai";
#if OS == .MACOS #load "macos.jai";"#,
    );
    scratch.file("linux.jai", r#"#import "Errors";"#);
    scratch.file("Errors.jai", "#add_context last_error: s32 = 42;");
    let source = scratch.file(
        "read.jai",
        r#"#assert #run read_error() == 42;
read_error :: () -> s32 { return context.last_error; }
#import "Conditional_Context";"#,
    );
    let mut config = stock_metaprogram_config();
    config.target = jai_session::Target::LinuxX64;
    config.module_dirs.push(scratch.path().to_owned());
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn loaded_context_field_waits_for_its_checked_shape() {
    let scratch = Scratch::new();
    scratch.file(
        "Preload.jai",
        "Context_Base :: struct { code: s32; }\nContext :: struct { using #as base: Context_Base; }",
    );
    scratch.file(
        "Styles.jai",
        "Print_Style :: struct { width: s32 = 7; }\n#add_context print_style: Print_Style;",
    );
    let source = scratch.file(
        "program.jai",
        "#import \"Styles\";\nmain :: () -> s32 { return context.print_style.width; }",
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        dump_deps: true,
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert!(
        checked
            .dependency_dot()
            .unwrap()
            .contains("ContextFrontier")
    );
}

#[test]
fn builtin_compiler_module_and_default_metaprogram_use_distinct_admission_paths() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "Source_Code_Location :: struct {}");
    scratch.file("Compiler.jai", "#assert false;");
    scratch.file("Default_Metaprogram.jai", "from_disk :: 7;");
    let source = scratch.file(
        "program.jai",
        r#"
#import "Compiler";
#import "Compiler";
#import "Default_Metaprogram";
#assert #exists(compiler_modify_procedure);
main :: (w: Workspace, options: *Build_Options) -> s32 #no_context { return from_disk; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 4);
    assert!(
        (0..4).any(|file| checked.source_path(jai_base::FileId(file))
            == Some(Path::new("<compiler>/Compiler.jai")))
    );
}

#[test]
fn stepped_session_preserves_checked_results_and_execution_count() {
    use jai_session::{SessionRunner, SessionStep};
    let scratch = Scratch::new();
    scratch.file("Helper.jai", "seed :: () -> s32 #no_context { return 7; }");
    let source = scratch.file("program.jai", "#import \"Helper\";\nanswer :: #run seed();\na :: () -> s32 #no_context { return answer; }\nb :: () -> s32 #no_context { return answer; }");
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        dump_deps: true,
        ..SessionConfig::default()
    };
    let inline = check_entry(&source, &config).unwrap();
    let parallel = SessionConfig {
        jobs: std::num::NonZeroU8::new(4).unwrap(),
        ..config
    };
    let (stepped, yields) = jai_base::run_on_compiler_stack(|| {
        let mut runner = SessionRunner::open(&source, &parallel).unwrap();
        let mut yields = 0;
        while runner.step_until_quiescent_or_yield() == SessionStep::Yielded {
            yields += 1;
        }
        (runner.finish().unwrap(), yields)
    });
    assert!(inline.is_ok(), "{:?}", inline.diagnostics());
    assert!(yields > 1);
    assert_eq!(inline.diagnostics(), stepped.diagnostics());
    assert_eq!(inline.dependency_dot(), stepped.dependency_dot());
    assert_eq!(inline.counter(Counter::ComptimeRuns), 1);
    assert_eq!(stepped.counter(Counter::ComptimeRuns), 1);
    assert_eq!(
        inline.counter(Counter::BodiesChecked),
        stepped.counter(Counter::BodiesChecked)
    );
}

#[test]
fn code_node_type_waits_in_standalone_runs_and_modify_hooks() {
    let scratch = Scratch::new();
    scratch.file(
        "commands.jai",
        r#"
first :: (x: float32) { never(); }
second :: (x: *Payload) { never(); }
Payload :: struct { value: int; }
"#,
    );
    let source = scratch.file(
        "program.jai",
        r#"
#import,file "commands.jai";
#import "Compiler";
has_type :: ($proc: Code) -> bool { node := compiler_get_nodes(proc); return node.type != null; }
#assert #run has_type(first);
accept :: ($proc: Code) #modify {
    node := compiler_get_nodes(proc);
    return node.type != null;
} {}
main :: () { accept(second); }
"#,
    );
    let config = stock_metaprogram_config();
    let checked = jai_base::run_on_compiler_stack(|| {
        jai_session::SessionRunner::open(&source, &config)
            .unwrap()
            .finish()
            .unwrap()
    });
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn native_lowering_recognizes_the_virtual_compiler_dispatch() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "Source_Code_Location :: struct {}");
    let source = scratch.file(
        "program.jai",
        r#"
#import "Compiler";
#program_export "main" main :: () -> s32 #c_call { return cast(s32) compiler_arg_count(); }
"#,
    );
    let error = jai_session::build_native_program(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .err()
    .expect("a compiler operation cannot reach native code");
    let jai_session::SessionError::Check(checked) = error else {
        panic!("expected a located compiler operation diagnostic, got {error}");
    };
    assert!(
        matches!(checked.diagnostics(), [diag]
            if diag.code == "NATIVE_COMPILER_CALL"
                && diag.message == "`compiler_arg_count` is only available during compile-time execution"
                && diag.location.is_some()),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn target_body_edit_is_checked_and_selected_at_native_handoff() {
    use jai_engine::{BuildOptions, CompilationPhase};
    use jai_jir::{InstructionKind, JirRootKind};
    use jai_semantic_model::ConstantValue;
    use jai_session::{CompilerMessage, MultiWorkspaceSession, WorkspaceId};

    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {};");
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        let target = session.create_workspace(BuildOptions::default()).unwrap();
        assert_ne!(target, WorkspaceId::BUILD);
        session.begin_intercept(target, 1).unwrap();
        let source = session
            .add_build_string(
                target,
                br#"
#program_export "main" main :: () -> s32 #c_call { return 7; }
new_body :: () -> s32 #no_context { return 42; }
"#
                .to_vec(),
            )
            .unwrap();
        assert_eq!(
            session.next_message(target),
            Some(CompilerMessage::File(source))
        );
        session.check_to_quiescence(target).unwrap();
        assert_eq!(
            session.next_message(target),
            Some(CompilerMessage::Phase(
                CompilationPhase::AllSourceCodeParsed
            ))
        );
        assert_eq!(
            session.next_message(target),
            Some(CompilerMessage::Phase(
                CompilationPhase::TypecheckedAllWeCan
            ))
        );
        let target_body = session.procedure_body(target, "main").unwrap();
        let donor = session.procedure_body(target, "new_body").unwrap();
        let edit = session.capture_body(target, donor).unwrap();
        let wrong_workspace = session.capture_body(target, donor).unwrap();
        assert!(
            session
                .modify_procedure(WorkspaceId::BUILD, target_body, wrong_workspace)
                .is_err()
        );
        assert_eq!(target_body.revision(), 0);
        assert_eq!(
            match session
                .serve(jai_session::SessionRequest::ModifyProcedure {
                    workspace: target,
                    procedure: target_body,
                    edit: Box::new(edit),
                })
                .unwrap()
            {
                jai_session::SessionReply::BodyRevision(revision) => revision,
                _ => panic!("expected a body revision"),
            },
            1
        );
        let stale = session.capture_body(target, donor).unwrap();
        assert!(
            session
                .modify_procedure(target, target_body, stale)
                .is_err()
        );
        session.check_to_quiescence(target).unwrap();
        assert_eq!(
            session.procedure_body(target, "main").unwrap().revision(),
            1
        );
        assert_eq!(
            session.next_message(target),
            Some(CompilerMessage::Phase(
                CompilationPhase::TypecheckedAllWeCan
            ))
        );
        let too_late = session.capture_body(target, donor).unwrap();
        let built = session.prepare_native(target).unwrap();
        assert!(
            session
                .modify_procedure(target, target_body, too_late)
                .is_err()
        );
        assert_eq!(
            session.next_message(target),
            Some(CompilerMessage::Phase(CompilationPhase::PreWriteExecutable))
        );
        assert!(built.checked.is_ok());
        assert_eq!(built.checked.counter(Counter::BodiesChecked), 3);
        let JirRootKind::Program { entry } = built.certified.root_kind() else {
            panic!("expected program root")
        };
        let body = built.certified.graph().function(entry).unwrap();
        let constants = built.certified.image().constants();
        assert!(body.instructions.iter().any(|instruction| {
            let InstructionKind::Constant { constant } = instruction.kind else { return false; };
            matches!(constants.get(constant), Some(ConstantValue::Integer(value)) if value.to_string() == "42")
        }));
    });
}

#[test]
fn native_preparation_demands_an_imported_pointer_pointee_shape() {
    let scratch = Scratch::new();
    scratch.file("Types.jai", "Payload :: struct { number: s32; }");
    let source = scratch.file(
        "program.jai",
        r#"
#import "Types";
accept :: (payload: *Payload) -> s32 #no_context { return 0; }
#program_export "main" main :: () -> s32 #c_call { return accept(null); }
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        dump_deps: true,
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let initial = checked.dependency_dot().unwrap();
    let (shape, _) = initial
        .lines()
        .find(|line| line.contains("AggregateShape"))
        .expect("import registers but does not check the aggregate shape")
        .trim()
        .split_once(' ')
        .unwrap();
    assert!(
        !initial
            .lines()
            .any(|line| line.trim_end().ends_with(&format!(" -> {shape};")))
    );
    let built = jai_session::build_native_program(&source, &config)
        .expect("lowering demands Payload's shape");
    assert!(built.checked.is_ok());
    assert_eq!(built.checked.counter(Counter::FilesParsed), 2);
    assert_eq!(
        built.checked.counter(Counter::BodiesChecked),
        checked.counter(Counter::BodiesChecked)
    );
}

#[test]
fn a_late_native_shape_failure_returns_its_check_diagnostic() {
    let scratch = Scratch::new();
    scratch.file(
        "Types.jai",
        "Payload :: struct { number: MissingFieldType; }",
    );
    let source = scratch.file(
        "program.jai",
        r#"
#import "Types";
accept :: (payload: *Payload) -> s32 #no_context { return 0; }
#program_export "main" main :: () -> s32 #c_call { return accept(null); }
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    assert!(check_entry(&source, &config).unwrap().is_ok());
    let error = jai_session::build_native_program(&source, &config)
        .err()
        .expect("shape must be checked for native lowering");
    let jai_session::SessionError::Check(checked) = error else {
        panic!("expected a located shape diagnostic, got {error}");
    };
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diag| diag.message.contains("MissingFieldType")),
        "{:?}",
        checked.diagnostics()
    );
}

fn staged_output<'a>(path: PathBuf) -> jai_session::EmittedTarget<'a> {
    jai_session::EmittedTarget {
        compiler_objects: vec![],
        runtime_objects: vec![],
        publish: Box::new(move |_, _| Ok(jai_session::TargetDelivery::Published(path))),
    }
}

// Use the trait's default child_failed: errors are buffered until the guest's
// disposition is known, rather than replaced by the streaming Reported marker.
#[derive(Default)]
struct BufferedPublisher {
    messages: Vec<String>,
}

impl<'a> jai_session::TargetPublisher<'a> for BufferedPublisher {
    fn emit(
        &mut self,
        _: jai_session::OutputWorkspace,
        _: &jai_engine::BuildOptions,
        _: jai_session::NativeBuildPlanOutput,
    ) -> Result<jai_session::EmittedTarget<'a>, jai_session::SessionError> {
        panic!("a no-output inspection must not request native emission")
    }

    fn checked(
        &mut self,
        report: &jai_session::CheckResult,
    ) -> Result<(), jai_session::SessionError> {
        self.messages
            .extend(report.diagnostics().iter().map(|diag| diag.message.clone()));
        Ok(())
    }
}

#[test]
fn buffered_child_inspection_acknowledgement_preserves_outer_exit() {
    use jai_session::{SessionError, run_metaprogram};

    const DIAGNOSTIC: &str = "undeclared name missing_inspection_value";
    let scratch = Scratch::new();
    let source = r#"
#import "Compiler";
#import "Basic";
#run {
    w := compiler_create_workspace("inspection");
    o := get_build_options(w);
    o.output_type = .NO_OUTPUT;
    o.dead_code_elimination = .NONE;
    set_build_options(o, w);
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("main :: () { x := missing_inspection_value; }", w);
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != w compiler_report("lost inspection");
        if m.kind == .COMPLETE {
            if m.(*Message_Complete).error_code != .COMPILATION_FAILED compiler_report("missing failure");
            // acknowledge
            break;
        }
    }
    compiler_end_intercept(w);
    compiler_destroy_workspace(w);
    // exit
}
"#;
    for (acknowledge, requested, effective) in [
        (true, None, None),
        (true, Some(0), Some(0)),
        (false, Some(0), None),
        (false, Some(7), Some(7)),
    ] {
        let program = source.replace(
            "// acknowledge",
            if acknowledge {
                "compiler_set_workspace_status(.OK, w);"
            } else {
                ""
            },
        );
        let program = match requested {
            Some(code) => program.replace("// exit", &format!("exit({code});")),
            None => program,
        };
        let file = scratch.file("build.jai", &program);
        let mut publisher = BufferedPublisher::default();
        let result = run_metaprogram(&file, &stock_metaprogram_config(), &mut publisher);
        if requested.is_some() {
            let Err(SessionError::Terminated(stop)) = result else {
                panic!(
                    "expected a terminated build for acknowledge={acknowledge}, exit={requested:?}"
                );
            };
            assert_eq!(stop.requested_exit(), requested);
            assert_eq!(stop.effective_exit(), effective);
            let [SessionError::Check(report)] = stop.reports() else {
                panic!(
                    "expected one retained child inspection: {:?}",
                    stop.reports()
                );
            };
            assert_eq!(report.workspace.as_ref().unwrap().name, "inspection");
            assert!(
                matches!(report.diagnostics(), [diagnostic] if diagnostic.message == DIAGNOSTIC)
            );
            assert!(publisher.messages.is_empty());
        } else {
            assert!(result.unwrap().is_ok());
            assert_eq!(publisher.messages, [DIAGNOSTIC]);
        }
    }
}

#[test]
fn buffered_build_report_survives_termination_while_draining_children() {
    use jai_session::{SessionError, run_metaprogram};

    let scratch = Scratch::new();
    let file = scratch.file(
        "build.jai",
        r##"
#import "Compiler";
#run {
    compiler_report("outer warning before draining", mode = .WARNING);
    w := compiler_create_workspace("late exit");
    add_build_string("#import \"Basic\"; #run { exit(7); }", w);
}
"##,
    );
    let mut publisher = BufferedPublisher::default();
    let Err(SessionError::Terminated(stop)) =
        run_metaprogram(&file, &stock_metaprogram_config(), &mut publisher)
    else {
        panic!("expected the unwatched child's exit during the final drain");
    };
    assert_eq!(stop.requested_exit(), Some(7));
    assert_eq!(stop.effective_exit(), Some(7));
    let [SessionError::Check(report)] = stop.reports() else {
        panic!("expected the retained build report: {:?}", stop.reports());
    };
    assert!(report.workspace.is_none());
    assert!(
        matches!(report.diagnostics(), [diagnostic] if diagnostic.message == "outer warning before draining")
    );
    assert!(publisher.messages.is_empty());
}

#[test]
fn child_publication_requires_acknowledgement_when_the_publisher_defers_linking() {
    use jai_session::{EmittedTarget, ExternalLink, SessionError, TargetDelivery, run_metaprogram};

    let scratch = Scratch::new();
    let unwatched = scratch.file(
        "unwatched.jai",
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace("target");
    add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return 0; }", w);
}
"##,
    );
    let watched_source = r##"
#import "Compiler";
#run {
    w := compiler_create_workspace("watched");
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return 0; }", w);
    linked := false;
    published := false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE {
            p := cast(*Message_Phase)m;
            if p.phase == .ALL_TARGET_CODE_BUILT compiler_add_library_search_directory("one", w);
            if p.phase == .PRE_WRITE_EXECUTABLE compiler_add_library_search_directory("two", w);
            if p.phase == .READY_FOR_CUSTOM_LINK_COMMAND {
                libs := p.system_libraries;
                if libs.count != 3 || libs[0] != "m" || libs[1] != ":libprobe.so.2" || libs[2] != "m"
                    compiler_report("wrong custom-link library names or order");
                compiler_custom_link_command_is_complete(w, 0);
                linked = true;
            }
            if p.phase == .POST_WRITE_EXECUTABLE {
                if !linked compiler_report("published before link acknowledgement");
                published = true;
            }
        }
        if m.kind == .COMPLETE {
            if !published || (cast(*Message_Complete)m).error_code != .NONE compiler_report("premature or failed completion");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##;
    let watched = scratch.file("watched.jai", watched_source);
    let config = stock_metaprogram_config();
    fn publisher<'a>(
        workspace: jai_session::OutputWorkspace,
        _: &jai_engine::BuildOptions,
        native: jai_session::NativeBuildPlanOutput,
    ) -> Result<EmittedTarget<'a>, SessionError> {
        assert!(native.search_paths.is_empty());
        Ok(EmittedTarget {
            compiler_objects: vec![],
            runtime_objects: vec![],
            publish: Box::new(move |options, paths| {
                assert!(!options.commonly_propagated.use_custom_link_command);
                if matches!(workspace.name.as_str(), "watched" | "stopped") {
                    let cwd = std::env::current_dir().unwrap();
                    assert_eq!(paths, [cwd.join("one"), cwd.join("two")]);
                } else {
                    assert!(paths.is_empty());
                }
                Ok(TargetDelivery::AwaitLink(ExternalLink {
                    inputs: jai_engine::LinkPlanPublication {
                        output_path: b"target".to_vec(),
                        compiler_objects: vec![],
                        runtime_objects: vec![],
                        search_paths: paths.iter().map(|p| jai_base::path_to_bytes(p)).collect(),
                        archive_inputs: vec![],
                        libraries: vec!["m".into(), ":libprobe.so.2".into(), "m".into()],
                        entry_symbol: "main".into(),
                        dynamic_linker: None,
                    },
                    finish: Box::new(move || {
                        if workspace.name == "stopped" {
                            jai_session::eval("exit(23);", &[], &stock_metaprogram_config())?;
                            panic!("the link script should have exited");
                        }
                        assert_eq!(workspace.name, "watched", "unexpected publication");
                        Ok(PathBuf::from("target"))
                    }),
                }))
            }),
        })
    }
    assert!(matches!(
        run_metaprogram(&unwatched, &config, &mut publisher),
        Err(SessionError::Entry(message)) if message == "custom linker was not acknowledged"
    ));
    assert!(
        run_metaprogram(&watched, &config, &mut publisher)
            .unwrap()
            .is_ok()
    );
    // A terminal link script must stop the parked guest, not send it a
    // failed COMPLETE that would trigger its own compiler_report above.
    let stopped = scratch.file("stopped.jai", &watched_source.replace("watched", "stopped"));
    let Err(SessionError::Terminated(stop)) = run_metaprogram(&stopped, &config, &mut publisher)
    else {
        panic!("expected the custom link script's exit");
    };
    assert_eq!(stop.effective_exit(), Some(23));
    assert!(stop.reports().is_empty(), "{stop:?}");

    // An error from the default build can still stop publication between
    // external linking and acknowledgment, without changing guest status.
    let cancelled = br##"
#import "Compiler";
#run {
    w := compiler_create_workspace("cancelled");
    compiler_begin_intercept(w, .SKIP_ALL);
    add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return 0; }", w);
    failed := false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("lost child");
        if m.kind == .PHASE && (cast(*Message_Phase)m).phase == .READY_FOR_CUSTOM_LINK_COMMAND {
            compiler_report("build cancelled", mode = .ERROR_CONTINUABLE);
            compiler_custom_link_command_is_complete(w, 0);
        }
        if m.kind == .ERROR failed = true;
        if m.kind == .COMPLETE {
            if !failed || (cast(*Message_Complete)m).error_code == .NONE compiler_report("expected failure");
            break;
        }
    }
    compiler_end_intercept(w);
}
"##;
    let Err(SessionError::Check(report)) =
        jai_session::run_default_metaprogram(cancelled.as_slice().into(), &config, &mut publisher)
    else {
        panic!("expected a build error")
    };
    assert!(
        matches!(report.diagnostics(), [error] if error.message == "build cancelled"),
        "{:?}",
        report.diagnostics()
    );
}

#[test]
fn detached_compiler_requests_drive_one_target_to_a_certified_completion() {
    use jai_engine::{BuildOptions, CompilationPhase, CompilerReportMode};
    use jai_session::{
        CompilerMessage, MessagePoll, MultiWorkspaceSession, SessionReply as Reply,
        SessionRequest as Request,
    };
    use jai_vm::machine::{ActivationIdentity, DuringCompileBuildOptions};

    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {}");
    let helper = scratch.file("helper.jai", "value :: () -> s32 #no_context { return 7; }");
    jai_base::run_on_compiler_stack(|| {
        let mut publish = |_, _: &_, native: jai_session::NativeBuildPlanOutput| {
            assert!(native.checked.is_ok());
            assert_eq!(native.checked.diagnostics()[0].message, "from metaprogram");
            Ok(staged_output(PathBuf::from("artifacts/target")))
        };
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        session.set_publisher(&mut publish);
        let Reply::Workspace(workspace) = session
            .serve(Request::CreateWorkspace(Box::default()))
            .unwrap()
        else {
            panic!("target workspace")
        };
        let options = BuildOptions {
            output_executable_name: b"previous".to_vec(),
            ..BuildOptions::default()
        };
        assert!(matches!(
            session
                .serve(Request::SetBuildOptions {
                    workspace,
                    options: Box::new(options)
                })
                .unwrap(),
            Reply::Unit
        ));
        let invalid = BuildOptions {
            temporary_storage_size: 0,
            ..BuildOptions::default()
        };
        assert!(
            session
                .serve(Request::SetBuildOptions {
                    workspace,
                    options: Box::new(invalid)
                })
                .is_err()
        );
        let Reply::BuildOptions(options) =
            session.serve(Request::GetBuildOptions(workspace)).unwrap()
        else {
            panic!("build options")
        };
        assert_eq!(options.output_executable_name, b"previous");
        let activation = ActivationIdentity::fresh();
        session
            .serve(Request::BeginIntercept {
                activation,
                workspace,
                flags: 1,
            })
            .unwrap();
        let unrelated = ActivationIdentity::fresh();
        assert!(matches!(
            session.serve(Request::WaitForMessage(unrelated)).unwrap(),
            Reply::Message(MessagePoll::Closed)
        ));
        assert!(
            session
                .serve(Request::EndIntercept {
                    activation: unrelated,
                    workspace
                })
                .is_err()
        );
        let Reply::Source(helper_file) = session
            .serve(Request::AddBuildFile {
                workspace,
                path: helper,
            })
            .unwrap()
        else {
            panic!("disk source")
        };
        let Reply::Source(entry_file) = session
            .serve(Request::AddBuildString {
                workspace,
                bytes: br#"#program_export "main" main :: () -> s32 #c_call { return value(); }"#
                    .to_vec(),
                origin: None,
            })
            .unwrap()
        else {
            panic!("source from memory")
        };
        assert_ne!(helper_file, entry_file);
        assert!(
            session
                .serve(Request::Report {
                    workspace,
                    mode: CompilerReportMode::ErrorContinuable,
                    location: Some((entry_file, jai_base::TextRange::new(0, 1000))),
                    message: "outside source".into(),
                })
                .is_err()
        );
        session
            .serve(Request::Report {
                workspace,
                mode: CompilerReportMode::Warning,
                location: Some((entry_file, jai_base::TextRange::new(0, 15))),
                message: "from metaprogram".into(),
            })
            .unwrap();
        let mut yielded = false;
        let mut events = Vec::new();
        for _ in 0..24 {
            let Reply::Message(poll) = session.serve(Request::WaitForMessage(activation)).unwrap()
            else {
                panic!("message reply")
            };
            match poll {
                MessagePoll::Pending => yielded = true,
                MessagePoll::Ready(message) => {
                    events.push(message.clone());
                    if message == CompilerMessage::Phase(CompilationPhase::PreWriteExecutable) {
                        assert!(
                            session
                                .add_build_string(workspace, b"late :: 1;".to_vec())
                                .is_err()
                        );
                        session
                            .serve(Request::SetBuildOptionsDuringCompile {
                                workspace,
                                options: DuringCompileBuildOptions {
                                    do_output: true,
                                    write_added_strings: false,
                                    output_executable_name: b"target".to_vec(),
                                    output_path: b"artifacts".to_vec(),
                                    append_linker_arguments: vec!["--as-needed".into()],
                                },
                            })
                            .unwrap();
                    }
                    if matches!(message, CompilerMessage::Complete { .. }) {
                        break;
                    }
                },
                MessagePoll::Closed => panic!("intercept closed before completion"),
            }
        }
        assert!(
            yielded,
            "target checking should yield between coordinator effects"
        );
        assert_eq!(events, [
            CompilerMessage::File(helper_file),
            CompilerMessage::File(entry_file),
            CompilerMessage::Phase(CompilationPhase::AllSourceCodeParsed),
            CompilerMessage::Phase(CompilationPhase::TypecheckedAllWeCan),
            CompilerMessage::Phase(CompilationPhase::PreWriteExecutable),
            CompilerMessage::Phase(CompilationPhase::AllTargetCodeBuilt),
            CompilerMessage::Phase(CompilationPhase::PostWriteExecutable),
            CompilerMessage::Complete { success: true }
        ]);
        let options = session.build_options(workspace).unwrap();
        assert_eq!(options.output_executable_name, b"target");
        assert_eq!(options.output_path, b"artifacts");
        assert_eq!(options.additional_linker_arguments, ["--as-needed"]);
        assert!(!options.commonly_propagated.write_added_strings);
        session
            .serve(Request::EndIntercept {
                activation,
                workspace,
            })
            .unwrap();
        assert!(matches!(
            session.serve(Request::WaitForMessage(activation)).unwrap(),
            Reply::Message(MessagePoll::Closed)
        ));
    });
}

#[test]
fn unlocated_compiler_report_is_distinct_from_start_of_first_file() {
    use jai_base::{FileId, TextRange};
    use jai_engine::CompilerReportMode;
    use jai_session::{MultiWorkspaceSession, SessionError, SessionRequest, WorkspaceId};

    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {}");
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        let workspace = WorkspaceId::BUILD;
        let start = TextRange::new(0, 0);
        for location in [None, Some((FileId(0), start))] {
            session
                .serve(SessionRequest::Report {
                    workspace,
                    mode: CompilerReportMode::ErrorContinuable,
                    location,
                    message: "same headline".into(),
                })
                .unwrap();
        }
        assert!(
            session
                .diagnostics(workspace)
                .unwrap()
                .map(|diag| diag.location)
                .eq([None, Some((FileId(0), start))])
        );
        let Err(SessionError::Check(checked)) = session.prepare_native(workspace) else {
            panic!("reports must stop native preparation");
        };
        let report = checked.diagnostic_report().unwrap();
        let [located, unlocated] = report.groups() else {
            panic!("distinct reports were merged: {:?}", checked.diagnostics());
        };
        assert_eq!(located.primary.diagnostic.file(), Some(FileId(0)));
        assert_eq!(located.primary.diagnostic.range(), start);
        assert!(located.primary.source.is_some());
        assert_eq!(unlocated.primary.diagnostic.file(), None);
        assert_eq!(unlocated.primary.source, None);
        let mut rendered = Vec::new();
        checked.write_diagnostics(&mut rendered).unwrap();
        let text = String::from_utf8(rendered).unwrap();
        assert_eq!(text.matches("same headline").count(), 2, "{text}");
        assert!(
            text.contains("build.jai:1,1: Error: same headline"),
            "{text}"
        );
        assert!(
            text.lines().any(|line| line == "jai: Error: same headline"),
            "{text}"
        );
    });
}

#[test]
fn fatal_compiler_report_aborts_requester_and_fails_target_completion() {
    use jai_engine::CompilerReportMode;
    use jai_session::{
        CompilerMessage, MessagePoll, MultiWorkspaceSession, SessionReply, SessionRequest,
    };
    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {}");
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        let workspace = session
            .create_workspace(jai_engine::BuildOptions::default())
            .unwrap();
        session.begin_intercept(workspace, 0).unwrap();
        assert!(matches!(
            session
                .serve(SessionRequest::Report {
                    workspace,
                    mode: CompilerReportMode::Error,
                    location: None,
                    message: "stop".into(),
                })
                .unwrap(),
            SessionReply::Abort
        ));
        for _ in 0..12 {
            if session.poll_or_step_message(workspace).unwrap()
                == MessagePoll::Ready(CompilerMessage::Complete { success: false })
            {
                return;
            }
        }
        panic!("fatal report did not close the target");
    });
}

#[test]
fn a_struct_default_sees_only_its_instances_preceding_binders() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "template-defaults.jai",
        r#"
Buffer :: struct(T: Type, N: s64, Capacity: s64 = N + 1) {
    items: [Capacity] T;
}
a: Buffer(s32, 2);
b: Buffer(s64, 4);
#program_export "main" main :: () -> s32 #c_call {
    return cast(s32) (a.items.count + b.items.count);
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn parameterized_imports_reuse_the_source_but_keep_their_bindings_separate() {
    let scratch = Scratch::new();
    scratch.file(
        "Scaled.jai",
        "#module_parameters (SCALE := 3);\nread :: () -> s64 #no_context { return SCALE; }",
    );
    let source = scratch.file(
        "imports.jai",
        r#"
A :: #import "Scaled"(2);
B :: #import "Scaled"(SCALE = 5);
Same_A :: #import "Scaled"(SCALE = 2);
sum :: () -> s64 #no_context { return A.read() * 100 + B.read() * 10 + Same_A.read(); }
value :: #run sum();
#if value != 252 { not_the_selected_instance :: unknown; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 2);
    assert_eq!(checked.counter(Counter::ComptimeRuns), 1);
}

#[test]
fn quoted_body_insertion_runs_with_the_captured_local() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "code-insert.jai",
        r#"
compute :: () -> s32 #no_context {
    result : s32 = 3;
    #insert #code { result = result + 4; };
    return result;
}
value :: #run compute();
#if value != 7 { lost_capture :: unknown; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 1);
}

#[test]
fn a_run_generated_insert_retains_its_own_source() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "generated-insert.jai",
        r#"
generate :: () -> string #no_context { return "result = result + 6;"; }
compute :: () -> s32 #no_context {
    result : s32 = 3;
    #insert #run generate();
    return result;
}
value :: #run compute();
#if value != 9 { ignored_generated_text :: unknown; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn modify_round_trips_caller_location_and_captured_code_from_each_invocation() {
    let scratch = Scratch::new();
    scratch.file(
        "operations.jai",
        r#"
assign :: (p: *$B, key: $F, value: s64, $loc := #caller_location, $call := #caller_code) -> int
#modify {
    F = B;
    loc.line_number += 10;
    return true;
} {
    p.* = key;
    captured :: #location(call);
    #assert captured.line_number + 10 == loc.line_number;
    #assert captured.character_number == loc.character_number;
    return loc.line_number;
}
"#,
    );
    let source = scratch.file(
        "sites.jai",
        r#"#load "operations.jai";
set :: assign;
set :: (word: *u32, value: u32) { word.* = value; }
Mode :: enum u32 { code :: 2; other :: 1; }
exercise :: () -> bool {
    mode: Mode;
    a := set(*mode, .code, 0);
    b := set(*mode, .other, value = 2);
    return mode == .other && a == 17 && b == 18;
}
#assert #run exercise();
main :: () { exercise(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn modify_checks_value_slots_with_their_incoming_types() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "modify-inputs.jai",
        r#"
Box :: struct(T: Type, N: u16) { x: T; }
get :: ($b: Box($T, $n)) -> T
#modify {
    delta := increment();
    defer { b.x += delta; }
    return type_of(n) == u16 && type_of(b.x) == s16;
}
{ return b.x; }
increment :: () -> s16 #no_context { return 1; }
#assert #run get(Box(s16, 4).{7}) == 8;
#assert Box(s16, cast(u16) true) == Box(s16, 1);
#assert Box(s16, 1) != Box(u16, 1);

Bytes :: struct(N: [2]u8) { x: int; }
pair :: () -> [2]u8 #no_context { return .[65, 66]; }
#assert Bytes(.["A", "AB"[1]]) == Bytes(#run pair());

count: int;
tick :: (n: int) -> int { count += 1; return n + 1; }
f :: ($$n: int = 2, $$m: $T = #run tick(n), $$p: T = 0) -> T
#modify { return type_of(m) == int; }
{ return m + p; }
probe :: (k: int) -> bool {
    return f(p = xx 4) == 7 && f(2) == 3 && f(5, p = xx 1) == 7
        && f(p = k) == 7 && count == 2;
}
#assert #run probe(4);
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_value_modify_hook_changes_the_concrete_instance() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "modify-value.jai",
        r#"
Buffer :: struct(Count: s64) #modify { Count += 1; } {
    items: [Count] u8;
}
size :: () -> s64 #no_context { return size_of(Buffer(3)); }
value :: #run size();
#if value != 4 { original_binder_was_retained :: unknown; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_guest_metaprogram_drives_an_intercept_to_certified_completion() {
    use jai_session::{MultiWorkspaceSession, WorkspaceId};

    let scratch = Scratch::new();
    let target_file = scratch.file(
        "target.jai",
        r##"
#import "Basic";
value: int = 13;
original_seed :: #run () -> int { value += 1; return value; }();
#assert original_seed == 14;
seed :: cast(s32) 7;
"##,
    );
    let source = scratch.file(
        "guest-build.jai",
        &r##"
#import "Compiler";
#run {
    target := compiler_create_workspace("target");
    compiler_begin_intercept(target, .SKIP_ALL);
    add_build_file("TARGET_SOURCE", target);
    file_seen := false;
    import_seen := false;
    phase_seen := false;
    while true {
        message := compiler_wait_for_message();
        if message == null { compiler_report("intercept stopped before COMPLETE"); break; }
        if message.workspace != target compiler_report("wrong message workspace");
        if message.kind == {
            case .FILE;
                file := cast(*Message_File) message;
                if !file.from_a_string && file.fully_pathed_filename == "TARGET_SOURCE" file_seen = true;
            case .IMPORT;
                imported := cast(*Message_Import) message;
                if imported.module_name == "Basic" && imported.fully_pathed_filename.count > 0 import_seen = true;
            case .PHASE;
                phase := cast(*Message_Phase) message;
                if phase.phase == .TYPECHECKED_ALL_WE_CAN && !phase_seen {
                    phase_seen = true;
                    add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return seed; }", target);
                }
            case .COMPLETE;
                complete := cast(*Message_Complete) message;
                if complete.error_code != .NONE compiler_report("target failed");
        }
        if message.kind == .COMPLETE break;
    }
    compiler_end_intercept(target);
    if !(file_seen && import_seen && phase_seen) compiler_report("missing intercept events");
}
"##.replace("\"TARGET_SOURCE\"", &jai_path_literal(&target_file)),
    );
    let config = stock_metaprogram_config();
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&source, &config).unwrap();
        let mut published = false;
        let mut publish = |_, _: &_, product: jai_session::NativeBuildPlanOutput| {
            assert!(product.checked.is_ok());
            published = true;
            Ok(staged_output(PathBuf::from("test-artifact")))
        };
        session.set_publisher(&mut publish);
        session.check_to_quiescence(WorkspaceId::BUILD).unwrap();
        assert!(
            !session.has_errors(WorkspaceId::BUILD).unwrap(),
            "build metaprogram diagnostics: {:?}",
            session
                .diagnostics(WorkspaceId::BUILD)
                .unwrap()
                .collect::<Vec<_>>(),
        );
        drop(session);
        assert!(published);
    });
}

#[test]
fn plugin_registry_has_its_own_source() {
    let scratch = Scratch::new();
    let entry = scratch.file(
        "registry_test.jai",
        r#"#import "Metaprogram_Plugins"; main :: () { ok, plugin := get_plugin("Check"); }"#,
    );
    let mut config = SessionConfig {
        module_dirs: vec![PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
        ..SessionConfig::default()
    };
    for configured in [false, true] {
        if configured {
            std::sync::Arc::make_mut(&mut config.arguments)
                .set_build_arguments(vec![b"+Check".to_vec()], vec![]);
        }
        let checked = check_entry(&entry, &config).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        let mut registry = false;
        for id in (0..).map(jai_base::FileId) {
            let Some(path) = checked.source_path(id) else {
                break;
            };
            if path.ends_with("Metaprogram_Plugins/module.jai") || path.ends_with("registry.jai") {
                let bytes = checked.source_bytes(id).unwrap();
                if path.is_absolute() {
                    assert_eq!(bytes, fs::read(path).unwrap());
                }
                if path.ends_with("registry.jai") {
                    assert_eq!(path.is_relative(), configured);
                    assert!(
                        std::str::from_utf8(bytes)
                            .unwrap()
                            .contains("get_plugin ::")
                    );
                    registry = true;
                }
            }
        }
        assert!(registry);
    }
}

#[test]
fn check_serves_compiler_requests_for_the_current_workspace() {
    let scratch = Scratch::new();
    let program = r##"
#import "Compiler";
LOC :: #location();
#run {
    current := get_current_workspace();
    if !current compiler_report("missing current workspace");
    options := get_build_options();
    options.output_executable_name = "changed";
    set_build_options(options);
    updated := get_build_options(current);
    if updated.output_executable_name != "changed" compiler_report("wrong executable name");
    add_build_string("generated :: 42; #assert generated == 42;");
    compiler_report("build string accepted", loc = LOC, mode = .WARNING);
    compiler_report("same site", loc = LOC, mode = .WARNING);
}
"##;
    let source = scratch.file("self-build.jai", program);
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let offset = program.find("#location").unwrap();
    assert_eq!(checked.diagnostics().len(), 2);
    for (diagnostic, expected) in checked
        .diagnostics()
        .iter()
        .zip(["build string accepted", "same site"])
    {
        assert_eq!(diagnostic.message, expected);
        let (file, range) = diagnostic.location.unwrap();
        assert_eq!(range, jai_base::TextRange::new(offset, offset));
        assert_eq!(checked.source_path(file), Some(source.as_path()));
    }
}

#[test]
fn placeholder_readers_wait_for_build_strings_in_the_executing_workspace() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "generated.jai",
        r##"
#placeholder TRUTH;
#if true { #placeholder ZERO; }
#if false { #placeholder INACTIVE; }
#placeholder DEFAULT;
#run {
    #import "Compiler";
    add_build_string("TRUTH :: true;", -1);
    add_build_string("ZERO :: 0;", 0);
    add_build_string("DEFAULT :: 42;");
}
main :: () -> int { if TRUTH return ZERO + DEFAULT; return -1; }
#assert is_constant(TRUTH);
"##,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn placeholder_wait_survives_quiescence_until_the_intercept_supplies_source() {
    use jai_engine::{BuildOptions, CompilationPhase};
    use jai_session::{CompilerMessage, MultiWorkspaceSession};

    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {};");
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        let target = session.create_workspace(BuildOptions::default()).unwrap();
        session.begin_intercept(target, 1).unwrap();
        session
            .add_build_string(
                target,
                br#"
#placeholder GENERATED;
#program_export "main" main :: () -> s32 #c_call { return GENERATED; }
"#
                .to_vec(),
            )
            .unwrap();
        session.check_to_quiescence(target).unwrap();
        let phases: Vec<_> = std::iter::from_fn(|| session.next_message(target)).collect();
        assert!(phases.contains(&CompilerMessage::Phase(
            CompilationPhase::TypecheckedAllWeCan
        )));
        assert!(!session.has_errors(target).unwrap());
        assert!(session.procedure_body(target, "main").is_none());

        session
            .add_build_string(target, b"GENERATED :: 7;".to_vec())
            .unwrap();
        session.check_to_quiescence(target).unwrap();
        assert!(session.procedure_body(target, "main").is_some());
        let native = session.prepare_native(target).unwrap();
        assert!(native.checked.is_ok(), "{:?}", native.checked.diagnostics());
    });
}

#[test]
fn intercept_reports_still_missing_names_at_source_close() {
    use jai_engine::BuildOptions;
    use jai_session::{MultiWorkspaceSession, SessionError};

    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {};");
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        let target = session.create_workspace(BuildOptions::default()).unwrap();
        session.begin_intercept(target, 0).unwrap();
        let file = session
            .add_build_string(target, b"caller :: () { generated(); }".to_vec())
            .unwrap();
        session.check_to_quiescence(target).unwrap();
        assert!(!session.has_errors(target).unwrap());
        session
            .add_build_string(target, b"#scope_file\ngenerated :: () {}".to_vec())
            .unwrap();
        session.check_to_quiescence(target).unwrap();
        // A specialization binds the same spelling during pure checking,
        // but cannot discharge the parked caller in another scope.
        session
            .add_build_string(
                target,
                b"copy :: (x: $generated) -> generated { return x; } demand :: () -> int { return copy(12); }".to_vec(),
            )
            .unwrap();
        session.check_to_quiescence(target).unwrap();
        assert!(session.procedure_body(target, "demand").is_some());
        assert!(session.procedure_body(target, "caller").is_none());
        let Err(SessionError::Check(checked)) = session.prepare_native(target) else {
            panic!("expected a located lookup failure before emission");
        };
        let [error] = checked.diagnostics() else {
            panic!("{:?}", checked.diagnostics())
        };
        assert_eq!(error.location.unwrap().0, file);
        assert_eq!(error.message, "undeclared name generated");
    });
}

#[test]
fn placeholder_unfulfilled_and_invalid_workspace_are_not_current_bindings() {
    let scratch = Scratch::new();
    let config = stock_metaprogram_config();
    let cases = [
        ("", false),
        (
            r##"
#run {
    #import "Compiler";
    peer := compiler_create_workspace();
    options := get_build_options(peer);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, peer);
    compiler_begin_intercept(peer, .SKIP_ALL);
    add_build_string("MISSING :: 7; #assert MISSING == 7;", peer);
    while true {
        message := compiler_wait_for_message();
        if !message { compiler_report("lost peer completion"); break; }
        if message.kind != .COMPLETE continue;
        if (cast(*Message_Complete) message).error_code != .NONE compiler_report("peer failed");
        break;
    }
    compiler_end_intercept(peer);
}
"##,
            false,
        ),
        (
            r##"#run { #import "Compiler"; add_build_string("MISSING :: 7;", 999); }"##,
            true,
        ),
        (
            r##"#run { #import "Compiler"; add_build_string("MISSING :: 7;", -2); }"##,
            true,
        ),
    ];
    for (i, (effect, invalid)) in cases.into_iter().enumerate() {
        let program =
            format!("#placeholder MISSING;\nmain :: () -> int {{ return MISSING; }}\n{effect}");
        let source = scratch.file(&format!("unfulfilled-{i}.jai"), &program);
        let checked = check_entry(&source, &config).unwrap();
        let diagnostics = checked.diagnostics();
        assert_eq!(
            diagnostics.len(),
            if invalid { 2 } else { 1 },
            "{diagnostics:?}"
        );
        assert!(
            diagnostics
                .iter()
                .any(|d| d.message == "unfulfilled #placeholder `MISSING`")
        );
        if invalid {
            assert!(
                diagnostics
                    .iter()
                    .any(|d| d.message.contains("unknown workspace"))
            );
        }
    }
}

#[test]
fn placeholder_follows_new_bindings_but_not_import_views() {
    let scratch = Scratch::new();
    scratch.file("Offer.jai", "VALUE :: 42;");
    scratch.file(
        "Provider.jai",
        r#"
#scope_module
#placeholder supplied;
#scope_export
read :: () -> s32 #no_context { return supplied(); }
"#,
    );
    scratch.file("Loaded.jai", "LOADED :: 9;");
    let mut config = stock_metaprogram_config();
    config.module_dirs.insert(0, scratch.path().to_owned());
    let source = scratch.file(
        "transfers.jai",
        r##"
P :: #import "Provider";
#placeholder Alias;
#placeholder LOADED;
#load "Loaded.jai";
#run {
    #import "Compiler";
    add_build_string("Alias :: #import \"Offer\";");
}
#scope_file
supplied :: () -> s32 #no_context { return 42; }
#poke_name P, supplied;
#assert #run P.read() == 42;
#assert Alias.VALUE == 42;
#assert LOADED == 9;
"##,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "view.jai",
        r##"
#placeholder VALUE;
#import "Offer";
main :: () -> int { return VALUE; }
"##,
    );
    let checked = check_entry(&source, &config).unwrap();
    let [diagnostic] = checked.diagnostics() else {
        panic!(
            "expected one unfulfilled promise: {:?}",
            checked.diagnostics()
        );
    };
    assert_eq!(diagnostic.message, "unfulfilled #placeholder `VALUE`");
}

#[test]
fn pending_placeholder_does_not_hide_unrelated_diagnostics() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "independent.jai",
        r#"
#placeholder MISSING;
suspended :: () -> int { return MISSING; }
wrong :: () -> int { return unrelated; }
a :: b;
b :: a;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let diagnostics = checked.diagnostics();
    assert_eq!(diagnostics.len(), 3, "{diagnostics:?}");
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message == "unfulfilled #placeholder `MISSING`")
    );
    assert!(
        diagnostics
            .iter()
            .any(|d| d.message == "undeclared name unrelated")
    );
    assert!(
        diagnostics
            .iter()
            .any(|d| d.code == "DEPENDENCY_CYCLE" && d.notes.len() >= 2)
    );
}

#[test]
fn compiler_type_table_rejects_unknown_and_destroyed_workspaces() {
    let scratch = Scratch::new();
    for (i, request) in [
        "get_type_table(-2);",
        "get_type_table(999);",
        "w := compiler_create_workspace(); compiler_destroy_workspace(w); get_type_table(w);",
    ]
    .into_iter()
    .enumerate()
    {
        let source = scratch.file(
            &format!("invalid-{i}.jai"),
            &format!("#import \"Compiler\"; #run {{{request}}}"),
        );
        let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
        assert!(!checked.is_ok(), "invalid request succeeded: {request}");
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|diag| diag.message.contains("unknown workspace")),
            "{request}: {:?}",
            checked.diagnostics(),
        );
    }
}

#[test]
fn ctfe_globals_keep_mutations_and_generated_strings_use_stock_allocators() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "generated.jai",
        r##"
#import "Basic";
number: int = 17;
first :: #run () -> int { number += 1; return number; }();
other: int = 25;
second :: #run () -> int { return number + first + other; }();
#assert second == 61;
make_body :: () -> string {
    builder: String_Builder;
    append(*builder, tprint("return %", second));
    append(*builder, sprint(" + %;", first));
    return builder_to_string(*builder);
}
main :: () -> s32 {
    #insert #run make_body();
}
"##,
    );
    let prepared = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        prepared.checked.is_ok(),
        "{:?}",
        prepared.checked.diagnostics()
    );
}

#[test]
fn ctfe_default_allocator_reference_preserves_resize_and_reports_caps() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "default-allocator.jai",
        r##"
#import "Basic";
heap_work :: () -> int {
    allocator := jai_runtime_default_allocator_proc;
    p := cast(*u8) allocator(.ALLOCATE, 16, 0, null, null);
    p.* = 41;
    p = cast(*u8) allocator(.RESIZE, 64, 16, p, null);
    owned := allocator(.IS_THIS_YOURS, 0, 0, p, null);
    value := p.*;
    allocator(.FREE, 0, 64, p, null);
    name: string;
    caps := cast(u64) allocator(.CAPS, 0, 0, *name, null);
    if owned == null || name.count == 0 || (caps & 2) != 2 return -1;
    return value;
}
heap_value :: #run heap_work();
#assert heap_value == 41;
"##,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

fn stock_metaprogram_config() -> SessionConfig {
    SessionConfig {
        module_dirs: vec![PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
        ..SessionConfig::default()
    }
}

#[test]
fn stock_bucket_array_for_expansion_executes_the_authored_loop_body() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "bucket-iterator.jai",
        r#"
#import "Bucket_Array";
visit :: () -> s64 {
    array: Bucket_Array(s64, 2);
    defer bucket_array_reset(*array);
    bucket_array_add(*array, 71);
    sum: s64;
    for array { sum += it; }
    return sum;
}
value :: #run visit();
#if value != 71 { missing_bucket_value :: unknown; }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn nested_for_expansion_keeps_named_iteration_slots_in_scope() {
    let scratch = Scratch::new();
    let program = r#"
#import "Basic";
Pair :: struct { items: [2]int; }
for_expansion :: (p: *Pair, body: Code, flags: For_Flags) #expand {
    for *item, offset: p.items {
        `it := item;
        `it_index := offset;
        #insert body;
    }
}
visit :: (p: *Pair, body: Code, flags: For_Flags) #expand {
    for *element, ordinal: p {
        `it := element;
        `it_index := ordinal + 1;
        #insert body;
        it.* += it_index;
    }
}
score :: () -> int {
    p: Pair;
    for *item, offset: p { item.* = offset + 2; }
    for :visit *v, n: p { v.* *= n; n += 1; }
    return p.items[0] * 10 + p.items[1];
}
value :: #run score();
#assert(value == 49);
"#;
    let source = scratch.file("nested.jai", program);
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let escaped = program.replace("return p.items[0] * 10 + p.items[1];", "return n;");
    let source = scratch.file("escaped.jai", &escaped);
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message == "undeclared name n"),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn stock_hash_table_for_expansion_checks_the_remove_hook() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "hash-iterator.jai",
        r#"
#import "Basic";
H :: #import "Hash_Table"(COUNT_COLLISIONS = true);
main :: () {
    table: H.Table(s64, s64);
    for table { if it < 0 remove; }
}
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn plain_assertions_do_not_pull_the_formatter_into_the_executable_graph() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        target: jai_semantic_model::Target::Wasm64,
        native_debug: true,
        ..stock_metaprogram_config()
    };
    for (details, formatted) in [(r#""100%""#, false), (r#""value %", 42"#, true)] {
        let source = scratch.file(
            "assertion.jai",
            &format!(r#"#import "Basic"; main :: () {{ assert(false, {details}); }}"#),
        );
        let built = jai_session::build_native_program(&source, &config).unwrap();
        assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
        let calls_formatter = built
            .certified
            .graph()
            .functions()
            .any(|(_, body)| body.debug_name.as_deref() == Some("tprint"));
        assert_eq!(calls_formatter, formatted, "{details}");
    }
}

#[test]
fn stock_basic_push_allocator_and_int128_modify_reach_native_lowering() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "basic-metaprogram.jai",
        r#"
#import "Basic";
main :: () {
    push_allocator(context.allocator);
    widened := to_s128(cast(s32) -3);
    if widened.high != -1 print("unexpected high half\n");
}
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn file_using_record_namespace_preserves_filter_visibility_and_overloads() {
    let scratch = Scratch::new();
    scratch.file(
        "Parts.jai",
        r#"
Catalog :: struct {
    Record :: struct { number: int = 20; }
    bonus :: 4;
    spare :: 12;
    field: int;
    #if true { enabled :: true; }
    measure :: (value: Record) -> int #no_context { return value.number; }
    measure :: (value: bool) -> int #no_context { return ifx value then 18 else 0; }
}
"#,
    );
    scratch.file(
        "Facade.jai",
        r#"
make :: () -> Record #no_context { return .{}; }
read :: () -> int #no_context { return measure(make()) + measure(enabled) + bonus; }
#scope_file
P :: #import "Parts";
Alias :: P.Catalog;
Chain :: Alias;
using,except(spare) Chain;
#assert !#exists(field) && !#exists(spare);
#scope_export
using,only(enabled) P.Catalog;
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
F :: #import "Facade";
#assert F.enabled && #run F.read() == 42;
#assert !#exists(F.Record) && !#exists(F.measure) && !#exists(F.P) && !#exists(F.spare);
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn using_only_requires_a_static_member_of_a_record_type() {
    let scratch = Scratch::new();
    for (name, using, message) in [
        (
            "file.jai",
            "using,only(field) Catalog;",
            "Catalog does not export field",
        ),
        (
            "local.jai",
            "read :: () { using,only(field) Catalog; }",
            "unknown static member in only filter: field",
        ),
    ] {
        let source = scratch.file(
            name,
            &format!("Catalog :: struct {{ field: int; fixed :: 1; }}\n{using}\nmain :: () {{}}"),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.diagnostics().iter().any(|d| d.message == message),
            "{name}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn file_scope_using_promotes_checked_enum_values_without_leaking_private_names() {
    let scratch = Scratch::new();
    scratch.file(
        "Handler.jai",
        r#"
check_signal :: () -> bool #no_context {
    return type_of(SIGSEGV) == Signal && SIGSEGV == Signal.SIGSEGV
        && cast(s32) SIGSEGV == 11 && type_of(NEXT) == Signal && cast(s32) NEXT == 13;
}
#scope_module
using Signal;
Signal :: enum s32 { SIGBUS :: 7; SIGSEGV :: 11; _; NEXT; }
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
Handler :: #import "Handler";
#assert #run Handler.check_signal();
#assert !#exists(Handler.Signal) && !#exists(Handler.SIGSEGV);
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn file_scope_using_resolves_qualified_enum_with_module_visibility() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
#scope_file
Secret :: enum { HIDDEN; }
#scope_module
Signal :: enum u32 { FIRST :: 8; NEXT; }
unused :: () { not_needed(); }
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let source = scratch.file(
        "client.jai",
        r#"
P :: #import "Provider";
using,only(NEXT) P.Signal;
#assert type_of(NEXT) == P.Signal && cast(u32) NEXT == 9;
#assert !#exists(P.Signal) && !#exists(FIRST) && !#exists(Signal);
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    scratch.file("Bridge.jai", r#"Bridge :: #import "Provider";"#);
    scratch.file("Left.jai", r#"Child :: #import "Provider";"#);
    scratch.file("Right.jai", r#"Child :: #import "Bridge";"#);
    scratch.file("Hub.jai", r#"#import "Left"; #import "Right";"#);
    let fallback = scratch.file(
        "fallback.jai",
        r#"
#import "Bridge";
H :: #import "Hub";
#assert #exists(H.Child) && !#exists(Bridge.Signal);
using Bridge.Signal;
#assert type_of(NEXT) == Bridge.Signal;
"#,
    );
    let checked = check_entry(&fallback, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    for (name, source, member) in [
        (
            "ambiguous.jai",
            r#"H :: #import "Hub"; using H.Child.Signal;"#,
            "Child",
        ),
        (
            "private.jai",
            r#"P :: #import "Provider"; using P.Secret;"#,
            "Secret",
        ),
        (
            "bare.jai",
            r#"#import "Provider"; using Provider.Signal;"#,
            "Signal",
        ),
    ] {
        let checked = check_entry(&scratch.file(name, source), &config).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message == format!("unknown or ambiguous using target {member}")),
            "{:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn file_scope_using_filters_enum_views_independently_across_aliases() {
    let scratch = Scratch::new();
    scratch.file(
        "Access.jai",
        r#"
#scope_file
Flags :: enum_flags u32 { READ; WRITE; EXECUTE; }
Rights :: Flags;
#scope_module
using,except(EXECUTE) Rights;
#assert !#exists(EXECUTE);
#assert type_of(READ) == Flags && cast(u32) (READ | WRITE) == 3;
#scope_export
using,only(READ) Flags;
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
#import "Access";
#assert cast(u32) READ == 1;
#assert !#exists(WRITE) && !#exists(EXECUTE) && !#exists(Flags);
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn file_scope_using_preserves_overloads_without_reexporting_private_views() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
choose :: (value: s32) -> s32 #no_context { return value + 1; }
choose :: (value: string) -> s32 #no_context { return 20; }
public_value :: 50;
private_helper :: () -> s32 #no_context { return 2; }
blocked_first :: 1;
blocked_second :: 2;
unused_body :: () #no_context { unknown_in_unused_body(); }
"#,
    );
    scratch.file(
        "Facade.jai",
        r#"
#scope_file;
P :: #import "Provider";
using,except(blocked_first, blocked_second) P;
#scope_export;
using,only(choose, public_value) P;
blocked_first :: 11;
blocked_second :: 12;
use_private_view :: () -> s32 #no_context {
    return private_helper() + cast(s32) (blocked_first + blocked_second);
}
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let source = scratch.file(
        "client.jai",
        r#"
#import "Facade";
read :: () -> s32 #no_context {
    return choose(cast(s32) 3) + choose("other overload") + cast(s32) public_value + use_private_view();
}
value :: #run read();
#if value != 99 { lost_using_names_or_overloads :: unknown; }
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "private.jai",
        "#import \"Facade\"; main :: () -> s32 #no_context { return private_helper(); }",
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(!checked.is_ok());
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diag| diag.message.contains("private_helper"))
    );
}

#[test]
fn stock_string_integer_parsing_checks_destination_width_and_preserves_suffix() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "parse-integer.jai",
        r#"
#import "String";
check_numbers :: () -> s32 {
    low, low_ok, suffix := string_to_int("-80!", base = 16, T = s8);
    if !low_ok || low != -128 || suffix != "!" return 1;
    _, overflow, rejected := string_to_int("128", T = s8);
    if overflow || rejected != "128" return 2;
    high, high_ok, rest := string_to_int("255x", T = u8);
    if !high_ok || high != 255 || rest != "x" return 3;
    integer, integer_ok := string_to_int("-14");
    if !integer_ok || integer != -14 return 4;
    return 0;
}
observed :: #run check_numbers();
#assert observed == 0;
main :: () -> s32 { return check_numbers(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn explicit_string_and_byte_view_casts_preserve_the_borrowed_descriptor() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "byte-views.jai",
        r#"
check_views :: () -> s32 #no_context {
    storage := u8.[65, 0, 90];
    text: string = .{storage.count, storage.data};
    bytes := cast([]u8) text;
    bytes[2] = 66;
    back := cast(string) bytes;
    if bytes.count != 3 || back.count != 3 return -1;
    if bytes.data != storage.data || back.data != storage.data return -2;
    if back[1] != 0 || back[2] != 66 return -3;
    return 42;
}
observed :: #run check_views();
#assert observed == 42;
main :: () -> s32 #no_context { return check_views() - 42; }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn procedure_of_call_selects_a_specialization_without_evaluating_the_sample() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "selection.jai",
        r#"
calls: s32;
sample :: () -> s32 #no_context { calls += 1; return 100; }
add :: (a: $T, b: T) -> T #no_context { return a + b; }
add :: (value: string) -> s32 #no_context { return -1; }
exercise :: () -> s32 #no_context {
    selected :: #procedure_of_call add(sample(), cast(s32) 2);
    return selected(cast(s32) 40, cast(s32) 2) + calls;
}
observed :: #run exercise();
#assert observed == 42;
main :: () -> s32 #no_context { return exercise() - 42; }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn local_using_discards_open_filtered_views_only_inside_the_block() {
    let scratch = Scratch::new();
    scratch.file(
        "first.jai",
        r#"
left :: () -> s32 #no_context { return 20; }
skip :: 3;
#scope_file
secret :: 4;
"#,
    );
    scratch.file(
        "second.jai",
        r#"
right :: () -> s32 #no_context { return 22; }
other :: 5;
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
check :: () -> s32 #no_context {
    sum: s32;
    {
        using,only(left) _ :: #import,file "first.jai";
        using,except(other) _ :: #import,file "second.jai";
        #assert !#exists(_) && !#exists(skip) && !#exists(other) && !#exists(secret);
        sum = left() + right();
    }
    #assert !#exists(left) && !#exists(right);
    return sum;
}
#assert #run check() == 42;
main :: () -> s32 #no_context { return check() - 42; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn local_using_discard_validates_the_export_filter() {
    let scratch = Scratch::new();
    scratch.file("first.jai", "#scope_file\nsecret :: 4;");
    let source = scratch.file(
        "main.jai",
        r#"
main :: () -> s32 #no_context {
    using,only(secret) _ :: #import,file "first.jai";
    return 0;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("does not export secret")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn using_discard_promotes_filtered_names_without_a_public_alias() {
    let scratch = Scratch::new();
    scratch.file("provider.jai", "seen :: 5; hidden :: 6;");
    scratch.file(
        "bridge.jai",
        r#"
        using,except(hidden) _ :: #import,file "provider.jai";
        #assert seen == 5 && !#exists(hidden) && !#exists(_);
    "#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
        Bridge :: #import,file "bridge.jai";
        #assert !#exists(Bridge._);
    "#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn using_import_declaration_admits_an_alias_and_filtered_relative_exports() {
    let scratch = Scratch::new();
    scratch.file(
        "provider.jai",
        r#"
choose :: (value: s32) -> s32 #no_context { return value + 1; }
choose :: (value: string) -> s32 #no_context { return 20; }
hidden :: 7;
"#,
    );
    let source = scratch.file(
        "client.jai",
        r#"
using,only(choose) Pick :: #import,file "provider.jai";
hidden :: 40;
read :: () -> s32 #no_context {
    return choose(cast(s32) 3) + choose("other overload") + cast(s32) (hidden + Pick.hidden);
}
observed :: #run read();
#assert observed == 71;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_parameterized_import_waits_for_reexports_before_validating_its_actual() {
    let scratch = Scratch::new();
    let declaration = "Item :: struct { n: s64; }";
    scratch.file("Base.jai", declaration);
    scratch.file("Other.jai", declaration);
    let source = scratch.file(
        "client.jai",
        r#"
#import,file "Base.jai";
#import,file "Stage.jai"(Item);
wrap :: (item: Item) -> Wrapper { return .{ item }; }
"#,
    );
    for provider in ["Base", "Other"] {
        scratch.file(
            "Stage.jai",
            &format!(
                r#"
#module_parameters(T: Type);
Wrapper :: struct {{ value: T; }}
#import,file "{provider}.jai";
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        if provider == "Base" {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(
                checked.diagnostics().iter().any(|diag| {
                    diag.code == "SCOPE_MUTATION"
                        && diag
                            .message
                            .contains("would change an earlier lookup of Item")
                }),
                "{:?}",
                checked.diagnostics()
            );
        }
    }
}

#[test]
fn guarded_import_respects_direct_bindings_across_module_visibility() {
    let scratch = Scratch::new();
    scratch.file(
        "Feature.jai",
        r#"
#module_parameters(enabled := false);
#if enabled available :: () -> s32 #no_context { return helper(); }
#scope_module
#if enabled #import,file "Helper.jai";
"#,
    );
    scratch.file(
        "Helper.jai",
        "#module_parameters(enabled := false); helper :: () -> s32 #no_context { return 37; }",
    );
    let source = scratch.file(
        "main.jai",
        r#"
M :: #import,file "Feature.jai"(enabled = true);
#assert M.enabled && #run M.available() == 37;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    // Standalone #import targets the module even under #scope_file.
    // An explicit using stays in the file and would change the guard.
    let source = scratch.file(
        "inner.jai",
        r#"
Helper :: #import,file "Helper.jai";
enabled :: true;
#scope_file
#if enabled using Helper;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.code == "SCOPE_MUTATION" && d.message.contains("enabled")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn qualified_module_guards_against_late_common_declarations_not_private_views() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
number :: 7;
#scope_file
P :: #import "Provider";
#if P.number == 7 #load "Extra.jai";
"#,
    );
    scratch.file("Side.jai", "number :: 8;");
    // The load itself must reject the change, even without a second read.
    let source = scratch.file("main.jai", r#"P :: #import "Provider"; #assert P.loaded;"#);
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    for (common, conflict) in [
        ("#scope_module number :: 8;", true),
        ("#scope_file number :: 8;", false),
        (r#"#scope_module #import "Side";"#, false),
        ("#scope_module other :: 8;", false),
    ] {
        scratch.file(
            "Extra.jai",
            &format!("#module_parameters(N := 1) {{ {common} }}\nloaded :: true;"),
        );
        let checked = check_entry(&source, &config).unwrap();
        if conflict {
            assert_eq!(
                checked.diagnostics().len(),
                1,
                "{:?}",
                checked.diagnostics()
            );
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.code == "SCOPE_MUTATION" && d.message.contains("number")),
                "{common}: {:?}",
                checked.diagnostics()
            );
        } else {
            assert!(checked.is_ok(), "{common}: {:?}", checked.diagnostics());
        }
    }
}

#[test]
fn a_reused_import_still_protects_the_lookup_in_its_actual() {
    let scratch = Scratch::new();
    scratch.file("Base.jai", "number :: 7;");
    scratch.file(
        "Stage.jai",
        "#module_parameters(N := 1); ready :: N == 7; number :: 8;",
    );
    // Force both the constant and the instance to be ready before the bare
    // import, without first reading `number` unqualified.
    let source = scratch.file(
        "client.jai",
        r#"
#import,file "Base.jai";
B :: #import,file "Base.jai";
First :: #import,file "Stage.jai"(B.number);
#if First.ready #import,file "Stage.jai"(number);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diag| { diag.code == "SCOPE_MUTATION" && diag.message.contains("number") }),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn preload_can_call_its_exported_and_private_overloads_together() {
    let scratch = Scratch::new();
    scratch.file(
        "Preload.jai",
        r#"
choose :: (n: s32) -> int #no_context { return 1; }
inside :: () -> int #no_context {
    n: s32 = 8;
    return choose(n) + choose(false) + choose("x");
}
#scope_file
choose :: (n: bool) -> int #no_context { return 2; }
#scope_module
choose :: (n: string) -> int #no_context { return 4; }
"#,
    );
    let source = scratch.file("client.jai", "#assert #run inside() == 7;");
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn implicit_preload_does_not_extend_a_visible_overload_family() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    scratch.file(
        "Preload.jai",
        r#"
choose :: (n: s32) -> int #no_context { return 1; }
fallback :: (n: int) -> int #no_context { return 4; }
"#,
    );
    scratch.file(
        "Select.jai",
        "choose :: (n: s64) -> int #no_context { return 2; }",
    );
    let source = scratch.file(
        "client.jai",
        r#"
#import "Select";
P :: #import "Preload";
choose :: (n: bool) -> int #no_context { return 3; }
selected :: () -> bool #no_context {
    n: s32 = 8;
    return choose(n) == 2 && choose(false) == 3 && P.choose(n) == 1 && fallback(n) == 4;
}
#assert #run selected();
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "mismatch.jai",
        r#"
choose :: (n: bool) -> int #no_context { return 3; }
selected :: () -> int #no_context { n: s32 = 8; return choose(n); }
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(!checked.is_ok());
}

#[test]
fn runtime_exports_join_file_overloads_without_importing_preload_declarations() {
    let scratch = Scratch::new();
    scratch.file(
        "Runtime_Support.jai",
        "write_digits :: (n: u64, base := 10) -> int #no_context { return base; }",
    );
    scratch.file(
        "Preload.jai",
        "write_digits :: (n: bool) -> int #no_context { return 100; }",
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let source = scratch.file(
        "test.jai",
        r#"
#scope_file
write_digits :: (dest: *[]u8, n: u64, base := 10) -> int #no_context { return 1; }
choose :: () -> int #no_context {
    n := 5;
    buffer: []u8;
    return write_digits(*buffer, 2) + write_digits(cast,no_check(u64) n, 16);
}
#assert #run choose() == 17;
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "mismatch.jai",
        r#"
write_digits :: (n: string) -> int #no_context { return 1; }
choose :: () -> int #no_context { return write_digits(true); }
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("no overload accepts"))
    );
}

#[test]
fn conditional_import_does_not_claim_its_preload_parent_as_an_export() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "feature :: true;");
    scratch.file("Provider.jai", "selected :: 12;");
    let source = scratch.file(
        "client.jai",
        r#"
#if feature #import "Provider";
else #import "Unreachable";
#assert selected == 12;
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn link_always_preserves_repeated_inputs_but_not_repeated_uses() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r#"
peer :: #system_library "peer";
first :: #system_library,link_always "a";
second :: #system_library,link_always "b";
third :: #system_library,link_always "a";
forced :: #system_library,link_always "peer";
probe :: () -> s32 #foreign peer;
#program_export "main" main :: () -> s32 #c_call { return probe() + probe(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    assert!(built.libraries.iter().all(|row| row.link_always()));
    let names = built
        .libraries
        .iter()
        .map(|row| row.spec.as_ref().unwrap().name.as_str());
    assert!(names.eq(["peer", "a", "b", "a"]));
    assert_eq!(built.libraries[0].symbols.len(), 1);
    assert!(built.libraries[0].symbols["probe"].is_some());
    assert_ne!(
        built.libraries[1].declaration,
        built.libraries[3].declaration
    );
}

#[test]
fn imported_private_link_always_library_reaches_native_requirements() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "#load \"details.jai\";");
    scratch.file(
        "details.jai",
        r#"
#scope_file;
linked :: #library,system,link_always "required_always";
lazy :: #library,system "not_required";
#if false inactive :: #library,system,link_always "not_active";
"#,
    );
    let source = scratch.file(
        "main.jai",
        "Provider :: #import \"Provider\"; main :: () -> s32 #no_context { return 0; }",
    );
    let built = jai_session::build_native_program(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    let names: Vec<_> = built
        .libraries
        .iter()
        .filter_map(|library| library.spec.as_ref().map(|spec| spec.name.as_str()))
        .collect();
    assert_eq!(names, ["required_always"]);
}

#[test]
fn using_only_validates_every_name_in_the_target_exports() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "preload_only :: 7;");
    scratch.file("Provider.jai", "present :: 1;");
    let source = scratch.file(
        "absent.jai",
        "P :: #import \"Provider\"; using,only(present, preload_only) P;",
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(
        checked.diagnostics().iter().any(|diag| {
            diag.code == "USING" && diag.message.contains("does not export preload_only")
        }),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn stock_math_using_views_allow_abs_and_reexport_basic_limits() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "math.jai",
        r#"
#import "Math";
compute :: () -> s32 { return abs(cast(s32) -7) + cast(s32) S8_MAX; }
value :: #run compute();
#if value != 134 { wrong_math_result :: unknown; }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn bare_file_import_qualifies_and_does_not_shadow_local_values() {
    let scratch = Scratch::new();
    scratch.file(
        "File.jai",
        r#"
File :: struct { number: s32; }
file_open :: (path: string) -> File #no_context { return .{ number = 11 }; }
"#,
    );
    scratch.file(
        "second.jai",
        r#"
#scope_module;
#import "File";
#scope_export;
read_second :: () -> s32 #no_context {
    f: File.File = File.file_open("second");
    return f.number;
}
"#,
    );
    let source = scratch.file(
        "program.jai",
        r#"
#scope_module;
#import "File";
#scope_export;
#load "second.jai";
Shadow :: struct { file_open: s32; }
shadow_value :: () -> s32 #no_context {
    File: Shadow;
    File.file_open = 8;
    return File.file_open;
}
read_both :: () -> s32 #no_context {
    f: File = File.file_open("first");
    f2: File.File = File.file_open("other");
    return f.number + f2.number + read_second() + shadow_value();
}
value :: #run read_both();
#if value != 41 { lost_import_qualifier_or_shadow :: unknown; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::FilesParsed), 3);
}

#[test]
fn polymorphic_new_and_dynamic_array_allocator_lower_in_both_stages() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "array-allocator.jai",
        r#"
New :: ($T: Type, initialized := true) -> *T #no_context {
    if initialized && size_of(T) == 4 return null;
    return null;
}
exercise :: () -> s32 {
    item := New(s32);
    marker: s32;
    context.allocator.data = cast(*void) *marker;
    arr: [..] s32;
    arr.allocator = context.allocator;
    if item == null && arr.allocator.data == cast(*void) *marker return 19;
    return 0;
}
computed :: #run exercise();
#if computed != 19 { wrong_allocator_place :: unknown; }
main :: () { exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn local_procedure_siblings_keep_their_declaration_imports_across_calls() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "v :: 42;");
    for view in ["using M;", r#"#import,file "Provider.jai";"#] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "Provider.jai";
v :: 3;
read :: () -> int #no_context {{
    early :: () -> int #no_context {{ return v; }}
    first := early();
    forward := later();
    {view}
    later :: () -> int #no_context {{ return v; }}
    both :: () -> int #no_context {{ return 100*early() + later(); }}
    if first != 3 || forward != 42 || early() != 3 || later() != 42 return -1;
    return both();
}}
#assert #run read() == 342;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{view}: {:?}", checked.diagnostics());
    }
}

#[test]
fn forward_procedure_captures_the_selected_view_not_the_callers_scope() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "v :: 42; Box :: struct { value: int; }");
    let source = scratch.file(
        "client.jai",
        r#"
v :: 3;
read :: () -> int #no_context {
    first: int;
    { first = g(); }
    #assert !#exists(Box);
    if v != 3 return -1;
    #if true { using,only(v,Box) M :: #import,file "Provider.jai"; }
    g :: () -> int #no_context { boxed: Box; boxed.value = v; return boxed.value; }
    return 100*first + g();
}
#assert #run read() == 4242;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn nested_constant_procedures_share_siblings_and_keep_defaults_lazy() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local-procs.jai",
        r#"
compute :: () -> s32 #no_context {
    a :: (x: s32, increment: s32 = 3) -> s32 #no_context { return x + increment; }
    b :: (x: s32) -> s32 #no_context { return a(x); }
    unused :: () #no_context { no_such_function(); }
    answer: s32 = 0;
    {
        a :: () -> s32 #no_context { return 17; }
        answer = a();
    }
    return answer + b(7) + a(1);
}
value :: #run compute();
#assert value == 31;
#program_export "main" main :: () -> s32 #c_call { return compute(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn initializer_of_selects_only_the_nonzero_default_procedure() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "initializer.jai",
        r#"
Zero :: struct { number: s32; }
Nonzero :: struct { number: s32 = 23; }
compute :: () -> s32 #no_context {
    a: Zero;
    b: Nonzero;
    a.number = 3;
    b.number = 4;
    zero_init :: initializer_of(Zero);
    #if zero_init { zero_init(*a); }
    initializer :: initializer_of(Nonzero);
    #if initializer { initializer(*b); }
    return a.number + b.number;
}
value :: #run compute();
#assert value == 26;
#program_export "main" main :: () -> s32 #c_call { return compute(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn enum_condition_and_bool_cast_survive_forwarded_results() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "forward-results.jai",
        r#"
State :: enum u8 { EMPTY :: 0; FULL :: 1; }
pair :: (state: State, flag: bool) -> (u64, s16) #no_context {
    if state return cast(u64) flag, 7;
    return 0, 3;
}
forward :: (state: State, flag: bool) -> (u64, s32) #no_context { return pair(state, flag); }
compute :: () -> s32 #no_context {
    first, second := forward(.FULL, true);
    empty, last := forward(.EMPTY, true);
    zero, _ := forward(.FULL, false);
    return cast(s32) first * 100 + second + cast(s32) empty * 10 + last + cast(s32) zero * 1000;
}
value :: #run compute();
#assert value == 110;
#program_export "main" main :: () -> s32 #c_call { return compute(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn stock_array_add_and_array_view_select_concrete_generic_arguments() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "stock-arrays.jai",
        r#"
#import "Basic";
Row :: struct { number: s32; }
main :: () {
    rows: [..] Row;
    array_add(*rows, .{number = 7});
    array_add(*rows, Row.{number = 11}, Row.{number = 13});
    view := array_view(rows, 1);
    if view.count != 2 print("unexpected array view\n");
}
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn anonymous_procedures_and_quick_lambdas_infer_types_and_run_in_ctfe_and_native() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "quick-lambdas.jai",
        r#"
apply :: (x: $T, f: (T) -> $R #no_context) -> R #no_context {
    return f(x);
}
compute :: () -> s64 #no_context {
    sub := (a: s64, b: s64) -> s64 #no_context { return a - b; };
    add := (a: s64, b: s64) #no_context => a + b;
    mul: (s64, s64) -> s64 #no_context = (a, b) => a * b;
    inc: (s64) -> s64 #no_context = x => x + 1;
    doubled := apply(21, x => x * 2);
    immediate := ((x: s64) #no_context => x + 10)(5);
    return sub(10, 3) + add(2, 4) + mul(3, 5) + inc(9) + doubled + immediate;
}
value :: #run compute();
#assert value == 95;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) compute(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn stock_quick_sort_accepts_quick_lambdas_and_named_comparators() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "quick-sort-lambda.jai",
        r#"
#import "Basic";
#import "Sort";
cmp_desc :: (a: s64, b: s64) -> s64 { return b - a; }
exercise :: () -> s64 {
    a := s64.[42, 3, 17, 9];
    quick_sort(a, (x, y) => x - y);
    b := s64.[42, 3, 17, 9];
    quick_sort(b, x => -x);
    c := s64.[42, 3, 17, 9];
    quick_sort(c, cmp_desc);
    if a[0] != 3 || a[3] != 42 return 1;
    if b[0] != 42 || b[3] != 3 return 2;
    if c[0] != 42 || c[3] != 3 return 3;
    return 100;
}
main :: () { if exercise() != 100 print("bad sort\n"); }
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn prefix_deref_body_using_this_and_procedure_name_work_in_ctfe_and_native() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "compat-features.jai",
        r#"
Color :: enum s64 { RED :: 10; GREEN :: 20; }
Pair :: struct { left: s64; right: s64; }
fact :: (n: s64) -> s64 #no_context {
    if n <= 1 return 1;
    return n * #this(n - 1);
}
exercise :: () -> s64 #no_context {
    using Color;
    p := Pair.{left = 3, right = 4};
    using p;
    ptr := *left;
    << ptr = 7;
    name := #procedure_name();
    return cast(s64) RED + cast(s64) GREEN + left + right + fact(5) + name.count;
}
value :: #run exercise();
#assert value == 169;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn promoted_template_callback_keeps_its_declaring_instance() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "callback.jai",
        r#"
Trait :: struct(Element: Type, cb: (*Element, int) -> int #no_context) {}
Record :: struct { using #as base: Trait(#this, add); value: int; }
add :: (r: *Record, n: int) -> int #no_context { r.value += n; return r.value; }
Wrapper :: struct { using record: Record; }
exercise :: () -> int #no_context {
    x: Wrapper;
    p := *x;
    a := p.cb(*x.record, 3);
    b := x.record.base.cb(*x.record, 4);
    return a + b;
}
#assert #run exercise() == 10;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn promoted_template_callback_competes_with_fields_and_other_parameters() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "ambiguous.jai",
        r#"
Trait :: struct(cb: (int) -> int) {}
identity :: (n: int) -> int { return n; }
Field :: struct { cb: (int) -> int = identity; }
Both :: struct { using a: Trait(identity); using b: Trait(identity); }
Mixed :: struct { using a: Field; using b: Trait(identity); }
one :: () { x: Both; n := x.cb(1); }
two :: () { x: Mixed; n := x.cb(1); }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert_eq!(
        rendered.matches("ambiguous promoted field").count(),
        2,
        "{rendered}"
    );
}

#[test]
fn promoted_initializers_preserve_nested_defaults_and_source_order() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "promoted.jai",
        r#"
Inner :: struct { left: s64 = 10; right: s64 = 20; remainder: s64 = 5; }
Middle :: struct { using inner: Inner = .{remainder = 9}; }
Outer :: struct { using #as middle: Middle; marker: s64 = 3; }
STATIC :: Outer.{right = 17, left = 2};
next :: (n: *s64) -> s64 #no_context { n.* += 1; return n.*; }
exercise :: () -> s64 #no_context {
    sequence: s64 = 40;
    val := Outer.{right = next(*sequence), left = next(*sequence)};
    if val.right != 41 || val.left != 42 return 1;
    if val.remainder != 9 || val.marker != 3 return 2;
    if STATIC.left != 2 || STATIC.right != 17 || STATIC.remainder != 9 return 3;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn named_literal_rejects_an_ambiguous_promoted_field_and_overlapping_initializers() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "invalid.jai",
        r#"
Inner :: struct { leaf: s64; }
Ambiguous :: struct { using a: Inner; using b: Inner; }
Owner :: struct { using a: Inner; }
ambiguous :: () { x := Ambiguous.{leaf = 1}; }
duplicate :: () { x := Owner.{leaf = 1, a = .{leaf = 2}}; }
qualified :: () { x := Owner.{a.leaf = 1, leaf = 2}; }
whole :: () { x := Owner.{a = .{}, a.leaf = 2}; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    for message in [
        "Error: ambiguous promoted field `leaf`",
        "Error: field `a` initialized twice",
        "Error: field `leaf` initialized twice",
        "Error: field initialized twice",
    ] {
        assert_eq!(rendered.matches(message).count(), 1, "{rendered}");
    }
    assert_eq!(
        rendered.matches("Note: first initialized here").count(),
        3,
        "{rendered}"
    );
}

#[test]
fn aggregate_views_exclude_names_across_projection_initialization_and_local_using() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "invalid.jai",
        r#"
Leaf :: struct { secret: int; kept: int; }
Data :: struct { leaf: Leaf; kept: int; }
FILTER :: string.["secret"];
View :: struct { data: Data; using,except FILTER data.leaf; }
missing :: () { v: View; n := v.secret; }
using_param :: (using v: *View) { n := secret; }
using_local :: () { v: Leaf; using,except FILTER v; secret = 5; }
literal :: () { v := View.{secret = 1}; }
Both :: struct { data: Data; using data.leaf; using data; }
ambiguous :: () { x: Both; y := x.kept; }
ambiguous_param :: (using v: *Both) { kept = 5; }
Bad :: struct { data: Data; using,only(missing) data.leaf; }
Invalid :: struct { data: Data; names :: int.[1]; using,except names data.leaf; }
bad :: () { x: Bad; }
wrong :: () { x: Invalid; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    for (message, count) in [
        ("unknown struct field secret", 1),
        ("undeclared name secret", 2),
        ("`View` has no field `secret`", 1),
        ("ambiguous promoted field", 2),
        ("unknown field in only filter: missing", 1),
        ("using filter requires a constant array of strings", 1),
    ] {
        assert_eq!(rendered.matches(message).count(), count, "{rendered}");
    }
}

#[test]
fn nested_type_projections_keep_their_concrete_namespace() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "nested-types.jai",
        r#"
Box :: struct(type: Type) {
    entry: Tagged;
    Tagged :: struct { value: type; }
}
get :: (using box: *Box) -> *box.Tagged #no_context {
    item: Tagged;
    item.value = entry.value;
    box.entry = item;
    return *entry;
}
identity :: (box: *Box) -> *Box(box.type) #no_context { return box; }
read :: (box: *Box) -> *box.type #no_context { return *identity(box).entry.value; }
exercise :: () -> bool #no_context {
    a: Box(s32); b: Box(u8);
    using,only(Tagged) a;
    item: Tagged; item.value = 555; a.entry = item;
    b.entry.value = 7;
    first: *a.Tagged = get(*a);
    second: *b.Tagged = get(*b);
    return read(*a).* == 555 && read(*b).* == 7 && first == *a.entry && second == *b.entry;
}
#assert #run exercise();
#program_export "main" main :: () -> s32 #c_call { return ifx exercise() then 0 else 1; }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn nested_type_projections_reject_unavailable_and_ambiguous_names() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "invalid.jai",
        r#"
Box :: struct(T: Type) { Tagged :: struct { value: T; } entry: Tagged; count :: 7; }
not_type :: (a: *Box) -> *a.count { return null; }
wrong_filter :: () { a: Box(s32); using,only(absent) a; }
hidden_value :: () { a: Box(s32); using,except(count) a; x := count; }
conflict :: (using a: *Box(s32), using b: *Box(u8)) { x := count; }
outer :: 42;
A :: struct { outer :: 7; }
B :: struct { outer :: 7; }
indirect :: (using a: A, using b: B) { f :: () -> int { return outer; } x := f(); }
Pair :: struct(Element: Type) {}
filtered_param :: () { a: Pair(s32); using,except(Element) a; y: Element; }
ambiguous :: (using a: *Box(s32), using b: *Box(u8)) { item: Tagged; }
hidden :: () { a: Box(s32); using,except(Tagged) a; item: Tagged; }
missing :: (a: *Box) -> *a.Missing { return null; }
field :: (a: *Box(s32)) -> *a.entry { return null; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    for message in [
        "ambiguous promoted type Tagged",
        "unknown type Element",
        "unknown type Tagged",
        "no member type Missing",
        "no member type count",
        "unknown field in only filter: absent",
        "undeclared name count",
        "ambiguous promoted declaration count",
        "ambiguous name `outer`",
        "field entry is not a type",
    ] {
        assert_eq!(rendered.matches(message).count(), 1, "{rendered}");
    }
}

#[test]
fn dependent_member_types_follow_using_after_specialization() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "dependent-member-types.jai",
        r#"
Exposed :: struct(Element: Type) {
    Record :: struct {
        payload: Element;
        Measure :: struct { result: Element; }
    }
    Counter :: 3;
}
Buffer :: struct(N: int, Storage: Type) {
    using #as exposed: Exposed(Storage);
    data: [N] Storage;
}
Outer :: struct(N: int, Storage: Type) {
    buffer: Buffer(N, Storage);
    using,except(Counter) buffer;
}
Selection :: struct(Enabled: bool) {
    #if Enabled { Chosen :: struct { answer: s32; } }
}
choose :: (selection: *Selection) -> selection.Chosen { return .{answer = 17}; }
write :: inline (buffer: *Buffer, i: int, element: buffer.Element) {
    buffer.data[i] = element;
}
read :: (buffer: Buffer, i: int) -> buffer.Element { return buffer.data[i]; }
direct :: (buffer: Buffer, i: int) -> Buffer.Storage { return buffer.data[i]; }
measure :: (outer: *Outer, item: outer.Record) -> item.Measure {
    return .{result = item.payload};
}
make :: (outer: *Outer, payload: outer.Record.payload) -> outer.Record {
    item: outer.Record;
    item.payload = payload;
    return item;
}
exercise :: () -> bool {
    a: Outer(1, s32);
    b: Outer(2, u8);
    write(*a.buffer, 0, 1000);
    write(*b.buffer, 1, 21);
    first: a.Record = make(*a, read(a.buffer, 0));
    second: b.Record = make(*b, read(b.buffer, 1));
    measured: a.Record.Measure = measure(*a, first);
    narrow: b.Record.Measure = measure(*b, second);
    selected: Selection(true);
    chosen: selected.Chosen = choose(*selected);
    return measured.result == direct(a.buffer, 0) && measured.result == 1000
        && narrow.result == direct(b.buffer, 1) && narrow.result == 21 && chosen.answer == 17;
}
#assert #run exercise();
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    assert!(checked.is_ok(), "{}", String::from_utf8_lossy(&rendered));
}

#[test]
fn dependent_member_types_reject_invalid_concrete_selections() {
    let scratch = Scratch::new();
    let declarations = r#"
Leaf :: struct(Element: Type) { payload: Element; Count :: 3; }
Hide :: struct(T: Type) { base: Leaf(T); using,except(Element) base; }
Choice :: struct(T: Type) { using left: Leaf(T); using right: Leaf(u8); }
Proxy :: struct(T: Type) { using base: Leaf(T); }
hidden :: (a: *Hide) -> a.Element { return 0; }
ambiguous :: (a: *Choice) -> a.Element { return 0; }
value :: (a: *Proxy) -> a.Count { return 0; }
field :: (a: *Proxy) -> a.payload { return 0; }
never_specialized :: (a: *Proxy) -> a.Unavailable { return 0; }
"#;
    for (name, body, message) in [
        (
            "hidden",
            "a: Hide(s32); n := hidden(*a);",
            "no member type Element",
        ),
        (
            "ambiguous",
            "a: Choice(s32); n := ambiguous(*a);",
            "ambiguous promoted field `Element`",
        ),
        (
            "value",
            "a: Proxy(s32); n := value(*a);",
            "declaration does not denote a type",
        ),
        (
            "field",
            "a: Proxy(s32); n := field(*a);",
            "field payload is not a type",
        ),
    ] {
        let source = scratch.file(
            &format!("{name}.jai"),
            &format!("{declarations}\nmain :: () {{ {body} }}\n"),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        let mut rendered = Vec::new();
        checked.write_diagnostics(&mut rendered).unwrap();
        let rendered = String::from_utf8(rendered).unwrap();
        assert!(rendered.contains(message), "{rendered}");
        assert!(
            !rendered.contains("no member type Unavailable"),
            "{rendered}"
        );
    }
}

#[test]
fn aggregate_this_and_using_parameters_preserve_storage_identity() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "using-params.jai",
        r#"
Node :: struct { next: *#this; value: s64; }
change :: (using node: *Node) -> s64 #no_context {
    next.value += value;
    return next.value;
}
copy_value :: (using node: Node) -> s64 #no_context { value += 3; return node.value; }
read_value :: (using node: *Node) -> s64 #expand #no_context { return value; }
exercise :: () -> s64 #no_context {
    a := Node.{value = 7};
    b := Node.{next = *a, value = 5};
    copied := copy_value(a);
    changed := change(*b);
    if copied == 10 && changed == 12 && read_value(*a) == 12 return 0;
    return 1;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn runtime_defaults_evaluate_in_definition_scope_with_active_context() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
#scope_file
bias :: 3;
#scope_export
#add_context field: s64;
value :: (x := context.field + bias) -> s64 { return x; }
"#,
    );
    let source = scratch.file(
        "defaults.jai",
        r#"
#import "Basic";
#import "Provider";
bias :: 100;
exercise :: () -> s64 {
    local_context := context;
    local_context.field = 7;
    push_context local_context {
        if value() != 10 || value(70) != 70 return 1;
        context.field = 11;
        if value() != 14 return 2;
    }
    return 0;
}
result :: #run exercise();
#assert result == 0;
main :: () { assert(exercise() == 0); }
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![
            scratch.path().to_owned(),
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
        ],
        ..SessionConfig::default()
    };
    let built = jai_session::build_native_program(&source, &config).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn a_runtime_default_without_context_is_callable_from_a_contextless_procedure() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "default-no-context.jai",
        r#"
seed :: () -> s64 #no_context { return 12; }
get :: (x := seed()) -> s64 #no_context { return x; }
answer :: #run get();
#assert answer == 12;
#program_export "main" main :: () -> s32 #c_call { return cast(s32)(get() - 12); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn module_parameters_common_enum_reaches_defaults_without_capturing_actuals() {
    let scratch = Scratch::new();
    scratch.file(
        "Log.jai",
        r#"
#module_parameters(LOG := Log_Mode.NONE) {
    Log_Mode :: enum { NONE; VERBOSE; }
    #if false { #assert false; }
    unused :: () { missing(); }
}
Ticket :: struct { n: int; }
read :: (mode := Log_Mode.VERBOSE) -> bool #no_context {
    return LOG == Log_Mode.NONE && mode == Log_Mode.VERBOSE;
}
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
Log_Mode :: enum { NONE; VERBOSE; }
A :: #import,file "Log.jai";
B :: #import,file "Log.jai"(LOG = .VERBOSE);
C :: #import,file "Log.jai"(A.Log_Mode.VERBOSE);
#assert A.LOG == A.Log_Mode.NONE;
#assert A.read();
#assert !B.read();
#assert B.LOG == A.Log_Mode.VERBOSE;
#assert B.Log_Mode == A.Log_Mode && B.Log_Mode != Log_Mode;
#assert B.Ticket == C.Ticket;
#assert A.Ticket != B.Ticket;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let wrong = scratch.file(
        "wrong.jai",
        r#"
Log_Mode :: enum { NONE; VERBOSE; }
Bad :: #import,file "Log.jai"(Log_Mode.VERBOSE);
"#,
    );
    let rejected = check_entry(&wrong, &SessionConfig::default()).unwrap();
    assert!(
        rejected
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("cannot convert")),
        "{:?}",
        rejected.diagnostics()
    );
}

#[test]
fn module_parameter_annotations_check_actuals_and_only_demanded_defaults() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"#module_parameters(A, B: u8 = 2, C: u8 = B, D: int = "bad");"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
M :: #import,file "P.jai"(B = 5);
#assert type_of(M.A) == u8 && type_of(M.B) == u8;
#assert M.A == 2 && M.B == 5 && M.C == 5;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    for rejected in [
        r#"M :: #import,file "P.jai"(B = "bad");"#,
        r#"M :: #import,file "P.jai"; #assert M.D == "bad";"#,
    ] {
        scratch.file("main.jai", rejected);
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("cannot convert `string`")),
            "{:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn module_parameter_types_use_earlier_selections_not_the_callers_scope() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"#module_parameters(T: Type = u8, N: int = 2, A: T = 5, B: [N] T = .[1, 2], UNUSED: int = missing);
Ticket :: struct { n: int; }"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
T :: string;
N :: 4;
value :: 7;
First :: #import,file "P.jai"(A = value);
Other :: #import,file "P.jai"(B = .[3,4,5], A = value, N = 3, T = u16);
Same :: #import,file "P.jai"(u16, 3, 7, .[3,4,5]);
Default :: #import,file "P.jai"(T = s32);
#assert type_of(First.A) == u8 && First.A == 7;
#assert type_of(Other.A) == u16 && type_of(Other.B[0]) == u16;
#assert Other.B[2] == 5 && First.B[1] == 2;
#assert type_of(Default.A) == s32 && Default.A == 5;
#assert Same.Ticket == Other.Ticket && First.Ticket != Other.Ticket;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn module_parameter_prefix_hands_off_demanded_defaults_without_replaying_them() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"
#module_parameters(N: int = #run next(), A: [N]u8, Mode: enum { N; OTHER; } = .N) {
    count: int;
    next :: () -> int #no_context { count += 1; return count; }
}
Ticket :: struct { n: int; }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
First :: #import,file "P.jai"(A = .[4]);
Again :: #import,file "P.jai"(A = .[4]);
Explicit :: #import,file "P.jai"(1, .[4], .OTHER);
#assert First.N == 1 && Again.N == 1;
#assert type_of(First.Mode) == type_of(Explicit.Mode);
#assert First.Ticket == Again.Ticket && First.Ticket != Explicit.Ticket;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 1);
}

#[test]
fn module_parameter_program_type_uses_the_previously_selected_setting() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(T: Type = u8, A: T = 5);");
    let source = scratch.file(
        "main.jai",
        r#"
First :: #import,file "P.jai"()(T = u16);
Other :: #import,file "P.jai"()(A = 7);
#assert type_of(Other.A) == u16 && First.A == 7;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn module_parameter_annotations_never_fall_back_to_the_actual_type() {
    let scratch = Scratch::new();
    for (formals, args, expected) in [
        ("A: [2]u8", r#"A = "bad""#, "cannot convert"),
        ("A: []u8", r#"A = "bad""#, "cannot convert"),
        ("T: Type = u8, A: T", r#"A = "bad""#, "cannot convert"),
        (
            r#"T: Type = string, A: T = "bad""#,
            "T = u16",
            "cannot convert",
        ),
        ("A: Undeclared", "A = 7", "Undeclared"),
        ("A: $I/interface Hooks", "A = 7", "cannot convert"),
    ] {
        scratch.file("P.jai", &format!("#module_parameters({formals});"));
        let source = scratch.file(
            "main.jai",
            &format!(r#"Undeclared :: u8; M :: #import,file "P.jai"({args}); used :: M.A;"#),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(expected)),
            "{formals}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn module_parameters_inside_common_code_do_not_expose_instance_formals() {
    let scratch = Scratch::new();
    scratch.file(
        "Dead.jai",
        r#"
#module_parameters(B: int = 3) {
    #if false { #module_parameters(A: int = 2); }
}
"#,
    );
    let dead_override = scratch.file(
        "dead_override.jai",
        r#"M :: #import,file "Dead.jai"(A = 9);"#,
    );
    let checked = check_entry(&dead_override, &SessionConfig::default()).unwrap();
    assert!(
        !checked.is_ok()
            && checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("unknown parameter `A`")),
        "{:?}",
        checked.diagnostics()
    );

    let dead_unused = scratch.file(
        "dead_unused.jai",
        r#"
M :: #import,file "Dead.jai";
#assert M.B == 3;
"#,
    );
    let checked = check_entry(&dead_unused, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    scratch.file(
        "Live.jai",
        r#"
#module_parameters(B: int = 3) {
    #module_parameters(A: int = 2);
}
"#,
    );
    let live = scratch.file("import_live.jai", r#"M :: #import,file "Live.jai";"#);
    let checked = check_entry(&live, &SessionConfig::default()).unwrap();
    assert!(
        !checked.is_ok()
            && checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("common-code block")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn guarded_module_parameters_validate_actuals_on_the_selected_instance() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"
#module_parameters(ON: bool = false);
#if ON {
    #if true { #module_parameters(A: int = 2); }
} else {
    #module_parameters(B: int = 3);
}
#if true { #module_parameters(C: int = 4); }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
M :: #import,file "P.jai"(A = 9, ON = true);
Both :: #import,file "P.jai"(A = 9, ON = true, C = 5);
N :: #import,file "P.jai"(true, 9);
Other :: #import,file "P.jai"(B = 8);
Again :: #import,file "P.jai";
#assert Both.A == 9 && Both.C == 5;
#assert M.A == 9 && N.A == 9 && Other.B == 8 && Again.B == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    for actual in ["A = 7", "7"] {
        let body = format!(
            r#"M :: #import,file "P.jai"(true, 9); N :: #import,file "P.jai"(false, {actual});"#
        );
        scratch.file("main.jai", &body);
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        let error = checked
            .diagnostics()
            .iter()
            .find(|d| d.message.contains("`A` is not active"))
            .unwrap_or_else(|| panic!("{:?}", checked.diagnostics()));
        let (file, range) = error.location.unwrap();
        assert_eq!(checked.source_path(file), Some(source.as_path()));
        assert_eq!(&body[range.start as usize..range.end as usize], actual);
    }
}

#[test]
fn guarded_module_parameters_do_not_consume_a_reused_instances_program_override() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"
#if false { #module_parameters()(A: Undeclared = missing); }
#module_parameters()(B: int = 3);
A :: 42;
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
M :: #import,file "P.jai"()(B = 8);
#if M.B == 8 { N :: #import,file "P.jai"()(A = 7); }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert_eq!(
        checked.diagnostics().len(),
        1,
        "{:?}",
        checked.diagnostics()
    );
    assert!(
        checked.diagnostics()[0]
            .message
            .contains("`A` is not active")
    );
}

#[test]
fn anonymous_module_parameter_defaults_and_actuals_share_the_authored_type() {
    let scratch = Scratch::new();
    scratch.file(
        "Search.jai",
        r#"
#module_parameters(COMPARE: enum { EXACT; IGNORE_CASE; } = .EXACT,
                   INDEX: enum { SIMPLE; FAST; } = .FAST,
                   UNUSED: enum { GOOD; } = .BAD);
#if COMPARE == .IGNORE_CASE { folded :: true; } else { folded :: false; }
Token :: struct { n: int; }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
B :: #import,file "Search.jai"(COMPARE = .IGNORE_CASE);
A :: #import,file "Search.jai";
C :: #import,file "Search.jai"(.IGNORE_CASE);
#assert A.COMPARE == .EXACT && !A.folded;
#assert B.COMPARE == .IGNORE_CASE && B.folded;
#assert B.INDEX == .FAST;
#assert type_of(B.COMPARE) == type_of(A.COMPARE);
#assert type_of(A.COMPARE) != type_of(A.INDEX);
#assert B.Token == C.Token && B.Token != A.Token;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn module_enum_flags_allow_a_second_instance_from_a_selected_branch() {
    let scratch = Scratch::new();
    scratch.file(
        "Trace.jai",
        r#"
#if false {
    #module_parameters()(UNUSED := missing) { leaked :: 42; #assert false; }
}
#module_parameters(MODE := Mode.READ | Mode.WRITE, SCALE := base) {
    #if true {
        Mode :: enum_flags u32 { READ; WRITE; }
    }
}
#scope_file
base :: 17;
#scope_export
#if MODE & .WRITE {
    Reader :: #import,file "Trace.jai"(MODE = .READ);
    selected :: Reader.MODE == Mode.READ && Reader.SCALE == 17;
}
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
Trace :: #import,file "Trace.jai";
#assert Trace.selected;
#assert !#exists(Trace.leaked);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn common_enum_default_can_guard_a_load() {
    let scratch = Scratch::new();
    scratch.file("payload.jai", "#scope_export\nweight :: 17;");
    let source = scratch.file(
        "main.jai",
        r#"
Pack :: #import,file "Pack.jai";
#assert Pack.weight == 17;
main :: () {}
"#,
    );
    // Both branches publish the same export, but only #load can introduce an
    // arbitrary name and make the lookup of Size provisionally absent.
    for contribution in [r#"#load "payload.jai";"#, "#scope_export weight :: 17;"] {
        scratch.file(
            "Pack.jai",
            &format!(
                r#"
#module_parameters(choice := Size.LARGE)() {{
    Size :: enum u32 {{ SMALL; LARGE; }}
}}
#scope_module
#if choice == .LARGE {{ {contribution} }}
"#,
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{contribution}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn module_enum_program_setting_uses_common_type_and_importer_cast_operand() {
    let scratch = Scratch::new();
    scratch.file(
        "Settings.jai",
        r#"
#module_parameters(N := 1)(API: Graphics_API = .OTHER) {
    #scope_module
    Graphics_API :: enum u8 { OTHER; VULKAN; }
}
active :: API == Graphics_API.VULKAN;
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
option :: 1;
A :: #import,file "Settings.jai"()(xx option);
B :: #import,file "Settings.jai"(2)(API = .VULKAN);
C :: #import,file "Settings.jai"(3);
#assert A.active && B.active && C.active;
#assert !#exists(A.Graphics_API) && !#exists(Graphics_API);
#assert type_of(A.Graphics_API.VULKAN) == B.Graphics_API;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn module_parameters_private_common_code_stays_in_its_provider() {
    let scratch = Scratch::new();
    let provider = r#"
#module_parameters()(LOG := Log_Mode.NONE) {
    #scope_file
    Log_Mode :: enum { NONE; VERBOSE; }
}
active :: LOG == Log_Mode.NONE;
"#;
    scratch.file("One.jai", provider);
    scratch.file("Two.jai", provider);
    let source = scratch.file(
        "main.jai",
        r#"
A :: #import,file "One.jai";
B :: #import,file "Two.jai";
#assert A.active && B.active;
#assert type_of(A.LOG) != type_of(B.LOG);
#assert !#exists(Log_Mode);
#assert !#exists(A.Log_Mode);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn active_source_admits_settings_before_ordinary_default_reads() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(X := 0, Y := 0);");
    scratch.file("settings.jai", r#"B :: #import,file "P.jai"()(Y = 7);"#);
    for selection in [
        r#"#load "settings.jai";"#,
        r#"#if A.X == 0 { B :: #import,file "P.jai"()(Y = 7); }"#,
    ] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
A :: #import,file "P.jai";
#assert A.Y == 7;
{selection}
#if A.X != 0 {{ C :: #import,file "missing.jai"()(Y = 8); }}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    }
}

#[test]
fn guarded_program_offers_precede_downstream_guards_in_either_order() {
    let scratch = Scratch::new();
    // Y is earlier than X, and X names two unrelated settings. Neither source
    // order nor matching argument spellings gives the required P.X -> P.Y -> Q.X.
    scratch.file(
        "P.jai",
        r#"#module_parameters()(Y: int = #run fallback(), X := 1, W := 4);
fallback :: () -> int #no_context { return 0; }
"#,
    );
    scratch.file("Q.jai", "#module_parameters()(X := 2);");
    scratch.file(
        "offer.jai",
        r#"A :: #import,file "P.jai"()(Y = #run supply(4));"#,
    );
    let reader = r#"P :: #import,file "P.jai";
Q :: #import,file "Q.jai";
permit :: (n: int) -> bool #no_context { return n > 0; }
supply :: (n: int) -> int #no_context { return n; }
observe :: (x: int, y: int) -> int #no_context { return x + y; }
value :: #run observe(P.Y, Q.X);
#assert value == 13 && P.X == 1;
"#;
    let downstream = r#"#if #run permit(P.Y) { B :: #import,file "Q.jai"()(X = #run supply(9)); }"#;
    let independent =
        r#"#if #run permit(P.W) { B :: #import,file "Q.jai"()(X = #run supply(9)); }"#;
    let upstream = r#"#if #run permit(P.X) { A :: #import,file "P.jai"()(Y = #run supply(4)); }"#;
    let shorthand = r#"#if #run permit(P.X) { A :: #import,file "P.jai"(Y = #run supply(4)); }"#;
    let positional = r#"#if #run permit(P.X) { A :: #import,file "P.jai"()(#run supply(4)); }"#;
    let load = r#"#if #run permit(P.X) { #load "offer.jai"; }"#;
    let insert = r#"#insert #run make(P.X);
make :: (n: int) -> string #no_context {
    if permit(n) return "A :: #import,file \"P.jai\"()(Y = #run supply(4));";
    return "";
}"#;
    for (first, second) in [
        (upstream, independent),
        (upstream, downstream),
        (downstream, upstream),
        (downstream, positional),
        (downstream, shorthand),
        (downstream, load),
        (downstream, insert),
    ] {
        let source = scratch.file("main.jai", &format!("{reader}{first}\n{second}\n"));
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.is_ok(),
            "{first}\n{second}\n{:?}",
            checked.diagnostics()
        );
        // Two admissions, both suppliers and one observer. No fallback or replay.
        assert_eq!(
            checked.counter(Counter::ComptimeRuns),
            5,
            "{first}\n{second}"
        );
    }
}

#[test]
fn guarded_program_actual_waits_for_its_provider_branch_before_downstream_guards() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"#module_parameters(N:=0)(X:=1);
#if N==0 { #module_parameters()(Y:=0); }
else { #if X==1 { #module_parameters()(Y:=0); } }"#,
    );
    scratch.file("Q.jai", "#module_parameters()(Z:=0);");
    let source = scratch.file(
        "main.jai",
        r#"A :: #import,file "P.jai";
B :: #import,file "P.jai"(1)(Y=4);
Q :: #import,file "Q.jai";
#if A.Y==4 { C :: #import,file "Q.jai"()(Z=9); }
#assert Q.Z==9 && A.Y==4;"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn possible_offer_cycle_does_not_release_its_consumer_first() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(Y:=0, X:=1, W:=0);");
    scratch.file("Q.jai", "#module_parameters()(Z:=0);");
    // X and W can each offer the other. Y is earlier but strictly downstream.
    let source = scratch.file(
        "main.jai",
        r#"P :: #import,file "P.jai";
Q :: #import,file "Q.jai";
#if P.Y==4 { B :: #import,file "Q.jai"()(Z=9); }
#if P.X==1 { A :: #import,file "P.jai"()(Y=4); }
else { C :: #import,file "P.jai"()(W=99); }
#if P.W==1 { E :: #import,file "P.jai"()(X=99); }
#assert Q.Z==9 && P.Y==4 && P.X==1;"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn supplying_a_nonpivot_member_can_split_a_possible_offer_cycle() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(Y:=0, X:=1, W:=1, U:=1);");
    // Y -> W -> X -> Y would start at Y. U supplies W, whose rejected
    // arm then leaves X strictly upstream of Y.
    let source = scratch.file(
        "main.jai",
        r#"P :: #import,file "P.jai";
#if P.Y==0 { B :: #import,file "P.jai"()(W=99); }
#if P.X==1 { A :: #import,file "P.jai"()(Y=4); }
#if P.W==1 { E :: #import,file "P.jai"()(X=99); }
#if P.U==1 { C :: #import,file "P.jai"()(W=0); }
#assert P.Y==4 && P.W==0 && P.X==1;"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn opaque_admission_prerequisites_precede_unrelated_guard_inputs() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(Y:=0, X:=0);");
    scratch.file("Q.jai", "#module_parameters()(Z:=0);");
    scratch.file("D.jai", "#module_parameters()(U:=1);");
    scratch.file("offer.jai", r#"A :: #import,file "P.jai"()(Y=4);"#);
    scratch.file(
        "L.jai",
        r#"#module_parameters(N:=0);
#if N==1 { J :: #import,file "P.jai"()(Y=4); }"#,
    );
    // D.U can offer P.X, which enables the only supplier of P.Y. The
    // wildcard is in another module so it does not serialize main's lookup.
    let source = scratch.file(
        "main.jai",
        r#"P :: #import,file "P.jai";
D :: #import,file "D.jai";
Q :: #import,file "Q.jai";
G :: #import,file "guard.jai";
#if P.Y==4 { B :: #import,file "Q.jai"()(Z=9); }
#if D.U==1 { C :: #import,file "P.jai"()(X=1); }
#assert Q.Z==9 && P.Y==4 && P.X==1;"#,
    );
    for guard in [
        r#"#if P.X==1 { #load "offer.jai"; }"#,
        r#"#insert #run make(P.X);
make :: (n:int) -> string #no_context {
    if n==1 return "A :: #import,file \"P.jai\"()(Y=4);";
    return "";
}"#,
        r#"L :: #import,file "L.jai";
#if P.X==1 { F :: #import,file "L.jai"(1); }"#,
    ] {
        scratch.file(
            "guard.jai",
            &format!("P :: #import,file \"P.jai\";\n{guard}"),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{guard}\n{:?}", checked.diagnostics());
    }
}

#[test]
fn a_second_unopened_load_does_not_preempt_a_known_offer_chain() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(Y:=0, X:=0);");
    scratch.file("D.jai", "#module_parameters()(U:=1);");
    scratch.file("offer.jai", r#"A :: #import,file "P.jai"()(Y=4);"#);
    scratch.file(
        "load.jai",
        r#"P :: #import,file "P.jai";
#if P.X==1 { #load "offer.jai"; }"#,
    );
    let imports = r#"P :: #import,file "P.jai";
D :: #import,file "D.jai";
L :: #import,file "load.jai";"#;
    let supply = r#"#if D.U==1 { B :: #import,file "P.jai"()(X=1); }"#;
    let reader = r#"#if P.Y==4 { #load "reader.jai"; }"#;
    for (first, second) in [(supply, reader), (reader, supply)] {
        scratch.file("reader.jai", "#assert P.Y==4;");
        let source = scratch.file(
            "main.jai",
            &format!("{imports}\n{first}\n{second}\n#assert P.Y==4;"),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        // A real conflicting request at that same site must not restart U.
        scratch.file("reader.jai", r#"C :: #import,file "D.jai"()(U=0);"#);
        let rejected = check_entry(&source, &SessionConfig::default()).unwrap();
        let mut rendered = Vec::new();
        rejected.write_diagnostics(&mut rendered).unwrap();
        let rendered = String::from_utf8(rendered).unwrap();
        assert!(
            rendered.contains("reader.jai:1,")
                && rendered.contains(
                    "program-wide module argument U was supplied after its default was used"
                ),
            "{rendered}"
        );
    }
}

#[test]
fn a_setting_guard_can_only_bootstrap_a_dependent_wildcard_lookup() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters()(X:=0);");
    scratch.file("D.jai", "#module_parameters()(U:=1);");
    let prelude = r#"P :: #import,file "P.jai";
D :: #import,file "D.jai";
permit :: (x: $T) -> bool #no_context { return true; }
#if #run permit(cast(int) 1) { A :: #import,file "P.jai"()(X=1); }"#;
    let exact = "permit :: (x: int) -> bool #no_context { return false; }";
    let main = |guard, assertion| {
        scratch.file(
            "main.jai",
            &format!("{prelude}\n#if {guard} {{ #load \"extra.jai\"; }}\n{assertion}"),
        )
    };
    let check = |path: PathBuf| check_entry(&path, &SessionConfig::default()).unwrap();
    // A genuinely independent producer can supply a better overload.
    scratch.file("extra.jai", &format!("LOADED :: true;\n{exact}"));
    let independent = check(main("D.U==1", "#assert LOADED && P.X==0;"));
    assert!(independent.is_ok(), "{:?}", independent.diagnostics());
    // Even a load guarded by P.X is independent of permit if another
    // supplier can establish X. Try the entire upstream chain first.
    let supplier = r#"#module_parameters()(U:=0);
#if U==1 { B :: #import,file "P.jai"()(X=1); }"#;
    scratch.file("D.jai", &supplier.replace("U:=0", "U:=1"));
    let supplied = check(main("P.X==1", "#assert LOADED && P.X==1;"));
    assert!(supplied.is_ok(), "{:?}", supplied.diagnostics());
    scratch.file(
        "D.jai",
        &format!("{supplier}\nE :: #import,file \"E.jai\";"),
    );
    scratch.file(
        "E.jai",
        r#"#module_parameters()(V:=1);
#if V==1 { D :: #import,file "D.jai"()(U=1); }"#,
    );
    let chained = check(main("P.X==1", "#assert LOADED && P.X==1;"));
    assert!(chained.is_ok(), "{:?}", chained.diagnostics());
    // The independent supplier declines. The load cannot change the call
    // that enabled it. A different name in the same file remains valid.
    scratch.file("D.jai", supplier);
    let changed = check(main("P.X==1", ""));
    let mut rendered = Vec::new();
    changed.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(
        rendered.contains("permit would change an earlier lookup"),
        "{rendered}"
    );
    scratch.file("extra.jai", "LOADED :: true;");
    let valid = check(main("P.X==1", "#assert LOADED && P.X==1;"));
    assert!(valid.is_ok(), "{:?}", valid.diagnostics());
}

#[test]
fn effectful_setting_guard_precedes_fallback_unless_it_consumes_that_fallback() {
    let scratch = Scratch::new();
    scratch.file(
        "Guarded.jai",
        r#"#module_parameters()(X := 0, Y: int = #run fallback());
fallback :: () -> int #no_context { return 0; }
"#,
    );
    let reader = r#"A :: #import,file "Guarded.jai";
value :: #run observe(A.Y);
observe :: (y: int) -> int #no_context { return y; }
allow :: (x: int) -> bool #no_context { return x == 0; }
supply :: () -> int #no_context { return 7; }
"#;
    for selection in [
        r#"#if #run allow(A.X) { B :: #import,file "Guarded.jai"()(Y = #run supply()); }
#assert value == 7;
"#,
        r#"#if !#run allow(A.X) { B :: #import,file "Guarded.jai"()(Y = #run supply()); }
#assert value == 0;
"#,
    ] {
        let source = scratch.file("main.jai", &format!("{reader}{selection}"));
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        // Guard, either supplier or fallback (never both), and observer.
        assert_eq!(checked.counter(Counter::ComptimeRuns), 3);
    }
    let late = r#"#insert #run generate(value);
generate :: (seen: int) -> string #no_context {
    if seen == 0 return "B :: #import,file \"Guarded.jai\"()(Y = 7);";
    return "";
}
"#;
    let source = scratch.file("late.jai", &format!("{reader}{late}"));
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(
        rendered.contains("program-wide module argument Y was supplied after its default was used"),
        "{rendered}"
    );
    assert!(rendered.contains("generated by #insert"), "{rendered}");
}

#[test]
fn independent_program_arguments_can_supply_each_other_before_instance_selection() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(N := 1)(X := 0, Y := 0);");
    let b = r#"B :: #import,file "P.jai"(A.X)(X = 7, Y = A.Y);"#;
    let c = r#"C :: #import,file "P.jai"(A.Y)(X = A.X, Y = 7);"#;
    for (first, second) in [(b, c), (c, b)] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
A :: #import,file "P.jai";
{first}
{second}
#assert A.X == 7 && A.Y == 7 && B.N == 7 && C.N == 7;
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    }
}

#[test]
fn a_setting_that_negates_its_own_selection_is_a_cycle() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"
#module_parameters(N := 1)(ENABLED := false);
#if ENABLED { answer :: N + 1; } else { answer :: N; }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
A :: #import,file "P.jai";
B :: #import,file "P.jai"()(ENABLED = A.answer == 1);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.code == "DEPENDENCY_CYCLE"),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn program_supplier_can_wait_for_external_source_across_quiescence() {
    use jai_engine::BuildOptions;
    use jai_session::MultiWorkspaceSession;
    let scratch = Scratch::new();
    let build = scratch.file("build.jai", "build :: () #no_context {};");
    scratch.file("P.jai", "#module_parameters()(X := 0);");
    let source = scratch.file(
        "child.jai",
        r#"
#placeholder LATE;
A :: #import,file "P.jai";
B :: #import,file "P.jai"()(X = A.X);
C :: #import,file "P.jai"()(X = LATE);
#assert B.X == 7;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) A.X; }
"#,
    );
    jai_base::run_on_compiler_stack(|| {
        let mut session = MultiWorkspaceSession::open(&build, &SessionConfig::default()).unwrap();
        let target = session.create_workspace(BuildOptions::default()).unwrap();
        session.begin_intercept(target, 1).unwrap();
        session.add_build_file(target, &source).unwrap();
        session.check_to_quiescence(target).unwrap();
        while session.next_message(target).is_some() {}
        assert!(!session.has_errors(target).unwrap());
        assert!(session.procedure_body(target, "main").is_none());
        session
            .add_build_string(target, b"LATE :: 7;".to_vec())
            .unwrap();
        session.check_to_quiescence(target).unwrap();
        assert!(session.procedure_body(target, "main").is_some());
        let native = session.prepare_native(target).unwrap();
        assert!(native.checked.is_ok(), "{:?}", native.checked.diagnostics());
    });
}

#[test]
fn program_actual_effects_run_once_and_only_for_active_formals() {
    let scratch = Scratch::new();
    scratch.file(
        "P.jai",
        r#"
#module_parameters(N := 1)(X := 0, Y := 0);
#if false { #module_parameters()(DEAD := 0); }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
sequence: int;
step :: (digit: int) -> int #no_context {
    sequence = 10*sequence + digit;
    return sequence;
}
A :: #import,file "P.jai";
B :: #import,file "P.jai"()(X = #run step(1), Y = #run step(Suffix));
Suffix :: 2;
#assert A.X == 1 && B.X == 1 && A.Y == 12 && B.Y == 12;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 2);
    let source = scratch.file(
        "inactive.jai",
        r#"
step :: () -> int #no_context { return 1; }
M :: #import,file "P.jai"()(DEAD = #run step());
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("`DEAD` is not active")),
        "{:?}",
        checked.diagnostics()
    );
    assert_eq!(checked.counter(Counter::ComptimeRuns), 0);
}

#[test]
fn program_defaults_keep_their_instance_inputs() {
    let scratch = Scratch::new();
    scratch.file("P.jai", "#module_parameters(N := 1)(X := N);");
    let source = scratch.file(
        "main.jai",
        r#"
A :: #import,file "P.jai";
B :: #import,file "P.jai"(2);
#assert A.X == 1 && B.X == 2;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn relative_imports_share_program_arguments_without_merging_instances() {
    let scratch = Scratch::new();
    fs::create_dir(scratch.path().join("project")).unwrap();
    fs::create_dir(scratch.path().join("project/support")).unwrap();
    scratch.file(
        "project/support/module.jai",
        r#"
#module_parameters(N := 1)(ENABLED := false);
#if ENABLED {
    answer :: () -> s64 #no_context { return N * 2; }
} else {
    answer :: () -> s64 #no_context { return N; }
}
"#,
    );
    let source = scratch.file(
        "project/main.jai",
        r#"
A :: #import,dir "./support"(N = 3)(ENABLED = true);
B :: #import,file "support/module.jai"(N = 5);
C :: #import,dir "./support"(N = 3)(true);
exercise :: () -> s64 #no_context { return A.answer() + B.answer() + C.answer(); }
result :: #run exercise();
#assert result == 22;
#program_export "main" main :: () -> s32 #c_call { return cast(s32) (exercise() - 22); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    let source = scratch.file(
        "project/conflict.jai",
        r#"
A :: #import,dir "./support"()(ENABLED = true);
B :: #import,file "support/module.jai"()(ENABLED = false);
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(
        rendered.contains("conflicting program-wide module argument ENABLED"),
        "{rendered}"
    );
}

#[test]
fn basic_compile_time_argv_uses_the_supplied_invocation() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "argv.jai",
        r##"
#import "Basic";
#import "Compiler";
#run {
    args := get_command_line_arguments();
    top := get_toplevel_command_line();
    user, system := compiler_get_command_line_arguments();
    assert(args.count == 4 && top.count == 4);
    assert(args[0] == "jai" && args[1] == "path with spaces.jai" && args[2] == "-");
    assert(args[3].count == 1 && args[3][0] == 255);
    assert(top[3] == args[3]);
    assert(user.count == 1 && user[0] == "user");
    assert(system.count == 1 && system[0] == "-quiet");
}
"##,
    );
    let mut config = stock_metaprogram_config();
    let arguments = std::sync::Arc::make_mut(&mut config.arguments);
    arguments.top_level = [
        b"jai".to_vec(),
        b"path with spaces.jai".to_vec(),
        b"-".to_vec(),
        vec![255],
    ]
    .into();
    arguments.set_build_arguments(vec![], vec![b"user".to_vec()]);
    arguments.system = vec![b"-quiet".to_vec()];
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn guest_typechecked_notes_generate_target_code_once() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "build.jai",
        r##"
#import "Compiler";
#import "Basic";
#run {
    w := compiler_create_workspace();
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_string(#string TARGET
Fruit :: struct { number: s32; } @fruit_struct
select :: () -> s32 #no_context { return 7; } @"pick me"
ordinary :: () -> s32 { return 13; }
#assert !#exists(wrapped_select);
apply :: (f: () -> s32 #no_context) -> s32 #no_context { return f(); }
consume :: () -> s32 #no_context { return apply(wrapped_select) + dispatch(); }
value: s32 = 3; @fruit_global
TARGET
    , w);
    headers, bodies, structs, globals, generated := 0, 0, 0, 0, false;
    selected: string;
    while true {
        message := compiler_wait_for_message();
        if !message { compiler_report("intercept closed early"); break; }
        if message.workspace != w compiler_report("wrong message workspace");
        if message.kind == {
            case .TYPECHECKED;
                tc := cast(*Message_Typechecked) message;
                for tc.procedure_headers {
                    header := it.expression;
                    if header.name != "select" || header.notes.count != 1 || header.notes[0].text != "pick me" compiler_report("wrong procedure note");
                    selected = header.name;
                    headers += 1;
                }
                bodies += tc.procedure_bodies.count;
                for tc.structs {
                    record := it.expression;
                    if !record.block || record.block.members.count != 1 || (cast(*Code_Declaration) record.block.members[0]).name != "number" compiler_report("missing issued struct member");
                    if record.name == "Fruit" && record.notes.count == 1 && record.notes[0].text == "fruit_struct" structs += 1;
                }
                for tc.declarations {
                    if it.expression.kind != .DECLARATION compiler_report("wrong declaration kind");
                    declaration: *Code_Declaration = it.expression;
                    if declaration.name == "value" && declaration.notes.count == 1 && declaration.notes[0].text == "fruit_global" {
                        base: *Code_Node = declaration;
                        if !tc.all || tc.all[0].expression != base compiler_report("lost declaration identity");
                        globals += 1;
                    }
                }
            case .PHASE;
                phase := cast(*Message_Phase) message;
                if phase.phase == .TYPECHECKED_ALL_WE_CAN && !generated {
                    if headers != 1 || bodies != 1 || structs != 1 || globals != 1 compiler_report("missing typechecked records before phase");
                    add_build_string(sprint("wrapped_% :: () -> s32 #no_context { return %(); }", selected, selected), w);
                    add_build_string("dispatch :: () -> s32 #no_context { return value; }", w);
                    add_build_string("#program_export \"main\" main :: () -> s32 #c_call { return consume(); }", w);
                    generated = true;
                }
            case .COMPLETE;
                if (cast(*Message_Complete) message).error_code != .NONE compiler_report("generated target failed");
                break;
        }
    }
    compiler_end_intercept(w);
    if !(generated && headers == 1 && bodies == 1 && structs == 1 && globals == 1) compiler_report("missing or replayed notes");
}
"##,
    );
    let mut count = 0;
    let built = jai_session::run_metaprogram(
        &source,
        &stock_metaprogram_config(),
        &mut |_, _: &_, target: jai_session::NativeBuildPlanOutput| {
            assert!(target.checked.is_ok());
            count += 1;
            Ok(staged_output(PathBuf::from("test-artifact")))
        },
    )
    .unwrap();
    assert!(built.is_ok());
    assert_eq!(count, 1);
}

#[test]
fn global_pointer_fields_alias_one_root_in_ctfe_and_native_data() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "global-address.jai",
        r#"
Root :: struct { x: s32; }
Child :: struct { using #as root: Root; }
Pair :: struct { explicit: *Root; implicit: *Root; }
child := Child.{root = .{x = 19}};
pair := Pair.{explicit = xx *child, implicit = *child};
probe :: () -> s32 #no_context {
    pair.explicit.x += 1;
    return pair.implicit.x;
}
seen :: #run probe();
#assert seen == 20;
#program_export "main" main :: () -> s32 #c_call { return probe(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    let data = built
        .certified
        .native_inputs()
        .unwrap()
        .data_image()
        .unwrap();
    let child = data
        .allocations
        .iter()
        .find(|allocation| {
            allocation.size == 4
                && data.bytes[allocation.offset as usize..][..4] == 19i32.to_le_bytes()
        })
        .expect("ordinary storage resets after #run");
    let target = jai_semantic_model::DataImageRelocationTarget::Allocation(child.symbol.clone());
    assert_eq!(
        data.relocations
            .iter()
            .filter(|r| r.target == target && r.addend == 0)
            .count(),
        2
    );
}

#[test]
fn named_global_offset_uses_the_stride_before_pointer_conversion() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "global-offset.jai",
        r#"
x: s32;
unused: *s32 = ifx true then null else *x + 2;
words: [2]s32 = .[3, 5];
SECOND :: cast(*u8) (cast(*s32) *words + 1);
alias: *s32 = cast(*s32) SECOND;
Pointer :: *s32;
placed: []Pointer = Pointer.[cast(Pointer) SECOND];
probe :: () -> s32 #no_context {
    if alias != *words[1] || alias != placed[0] return -1;
    return placed[0].*;
}
#assert #run probe() == 5;
#program_export "main" main :: () -> s32 #c_call { return probe(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    let data = built
        .certified
        .native_inputs()
        .unwrap()
        .data_image()
        .unwrap();
    // Follow the slice's data pointer to its one-element backing, then
    // follow the stored pointer there to the second word. The independent
    // alias also has addend four, so scanning all addends is insufficient.
    let root_with = |bytes: [u8; 8]| {
        data.roots
            .iter()
            .find(|r| {
                data.bytes
                    .get(r.offset as usize..)
                    .is_some_and(|tail| tail.starts_with(&bytes))
            })
            .unwrap()
            .offset
    };
    let words = root_with([3, 0, 0, 0, 5, 0, 0, 0]);
    let placed = root_with(1u64.to_le_bytes());
    let follow = |offset| {
        let relocation = data
            .relocations
            .iter()
            .find(|r| r.offset == offset)
            .unwrap();
        let jai_semantic_model::DataImageRelocationTarget::Allocation(symbol) = &relocation.target
        else {
            panic!("expected a data relocation at {offset}");
        };
        let allocation = data
            .allocations
            .iter()
            .find(|a| &a.symbol == symbol)
            .unwrap();
        let target = allocation
            .offset
            .checked_add_signed(relocation.addend)
            .unwrap();
        assert!((allocation.offset..allocation.offset + allocation.size).contains(&target));
        target
    };
    assert_eq!(follow(follow(placed + 8)), words + 4);
}

#[test]
fn a_global_relocation_has_no_compile_time_integer_bits() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "global-bits.jai",
        r#"
x: s32;
address := cast(u64) *x;
main :: () -> u64 { return address; }
"#,
    );
    let checked = jai_session::check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message == "expression is not a compile-time constant")
    );
}

#[test]
fn no_reset_uses_final_ctfe_storage_in_the_native_image() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "baked.jai",
        r#"
#no_reset retained: [2] s32;
ordinary: s32 = 5;
discarded: s32 = 1234567;
#no_reset alias: *s32;
#run { alias = *discarded; retained[0] = 17; ordinary += 1; }
#run { alias = *ordinary; retained[1] = ordinary + 1; }
#program_export "main" main :: () -> s32 #c_call { return retained[0] + retained[1] + alias.*; }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    let data = built
        .certified
        .native_inputs()
        .unwrap()
        .data_image()
        .unwrap();
    let bytes = data
        .roots
        .iter()
        .map(|root| {
            let allocation = data
                .allocations
                .iter()
                .find(|allocation| allocation.symbol == root.symbol)
                .unwrap();
            &data.bytes[root.offset as usize..(root.offset + allocation.size) as usize]
        })
        .collect::<Vec<_>>();
    assert!(bytes.contains(&&[17, 0, 0, 0, 7, 0, 0, 0][..]), "{bytes:?}");
    assert!(bytes.contains(&&5i32.to_le_bytes()[..]), "{bytes:?}");
    assert!(!bytes.contains(&&1234567i32.to_le_bytes()[..]), "{bytes:?}");
}

#[test]
fn global_relocations_are_not_static_arguments_or_projected_addresses() {
    // Inferred globals already reject these arguments during type inference.
    // Explicit types exercise the initializer itself, where relocations are allowed.
    let scratch = Scratch::new();
    for (program, cause) in [
        (
            r#"x: s32 = 3;
P :: *x;
read :: (p: *s32) -> s32 #no_context {return p.*;}
#assert read(P) == 3;"#,
            "expected a compile-time condition",
        ),
        (
            r#"x: s32;
P :: *x;
Pointer :: *s32;
count :: ($xs: ..Pointer) -> s32 #no_context { return cast(s32) xs.count; }
n: s32 = ifx true then 7 else count(..Pointer.[null, P]);
main :: () -> s32 { return n - 7; }
"#,
            "compile-time pack requires constant arguments",
        ),
        (
            r#"x: s32;
P :: *x;
Cell :: struct { p: *s32; }
choose :: ($$cell: Cell, $q: *s32 = cell.p) -> s32 #no_context { return 1; }
n: s32 = ifx true then 7 else choose(Cell.{P});
main :: () -> s32 { return n - 7; }
"#,
            "compile-time parameter requires a constant default",
        ),
        (
            r#"x: s32;
P :: *x;
Box :: struct($p: *s32) { y: s32; }
n: s64 = size_of(Box(P));
main :: () -> s32 { return cast(s32) n - 4; }
"#,
            "template argument is not constant",
        ),
        (
            r#"x: s32;
P :: *x;
bits: u64 = cast,force(u64) P;
main :: () -> u64 { return bits; }
"#,
            "expression is not a compile-time constant",
        ),
        (
            r#"x: s32;
P :: *x;
Q :: P + 2;
main :: () -> s32 { return Q.*; }
"#,
            "expression is not a compile-time constant",
        ),
        (
            "x: s32; p: *s32 = ifx false then null else *x + 2; main :: () {}",
            "expression is not a compile-time constant",
        ),
        (
            r#"x: s32;
P :: *x;
bits :: cast(u64) P;
main :: () -> u64 { return bits; }
"#,
            "expression is not a compile-time constant",
        ),
        (
            r#"x: s32;
Box :: struct($p: *s32) { y: s32; }
n: s64 = size_of(Box(*x));
main :: () -> s32 { return cast(s32) n - 4; }
"#,
            "template argument is not constant",
        ),
        (
            r#"x: s32;
get :: (p: *s32) -> s32 { return p.*; }
f: () -> s32 = #bake_arguments get(p = *x);
main :: () -> s32 { return f(); }
"#,
            "baked argument must be constant",
        ),
        (
            r#"x: s32;
get :: ($p: *s32) -> s32 { return p.*; }
n: s32 = get(*x);
main :: () -> s32 { return n; }
"#,
            "compile-time parameter requires a constant",
        ),
        (
            r#"Cell :: struct { payload: s32; }
Envelope :: struct { prefix: s32; using #as cell: Cell; }
box: Envelope = .{prefix = 22, cell = .{payload = 66}};
base: *Cell = *box;
main :: () -> s32 { return ifx base.payload == 66 then 0 else 52; }
"#,
            "expression is not a compile-time constant",
        ),
        (
            r#"Pair :: struct { first: s32; second: s32; }
pair: Pair = .{11, 77};
ptr: *s32 = *pair.second;
main :: () -> s32 { return ifx ptr.* == 77 then 0 else 51; }
"#,
            "expression is not a compile-time constant",
        ),
    ] {
        let source = scratch.file("static-address.jai", program);
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.diagnostics().iter().any(|d| d.message == cause),
            "{program}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn embedded_aggregates_promote_storage_defaults_and_tagged_reflection() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "embedded-aggregates.jai",
        r#"
Value :: struct {
    Kind :: enum u8 { WORD; NUMBER; }
    prefix: u8;
    union kind := Kind.NUMBER {
        .WORD,, text: string;
        Kind.NUMBER,, number: s64;
    };
    struct { tail: s32 = 3; };
}
Plain :: struct {
    union { low: u8; wide: u64; };
}
Integer_Tag :: union active: s8 = -12 {
    -12,, number: s32;
    13,, letter: u8;
}
ROOT :: Value.{kind = .WORD, text = "constant"};
read_number :: (using value: *Value) -> s64 #no_context { return number; }
exercise :: () -> s32 #no_context {
    a := Value.{kind = .WORD, text = ROOT.text};
    if a.text != "constant" then return 1;
    a.number = 55;
    b: Value;
    if b.kind != .NUMBER || a.kind != .WORD then return 2;
    if read_number(*a) != 55 || a.tail != 3 then return 3;
    p: Plain;
    p.wide = 77;
    if p.low != 77 then return 4;
    info := type_info(Value);
    if info.members.count != 4 || info.tagged_union_bindings.count != 0 then return 5;
    if info.members[0].name != "Kind" || !(info.members[0].flags & .CONSTANT) || info.members[0].type.type != .TYPE then return 14;
    if info.members[1].name != "prefix" || info.members[2].name != "" || info.members[3].name != "tail" then return 6;
    if info.members[2].offset_in_bytes != 8 || info.members[3].offset_in_bytes != 32 then return 7;
    child := cast(*Type_Info_Struct) info.members[2].type;
    if child.members.count != 3 || child.tagged_union_bindings.count != 2 then return 11;
    if child.members[0].name != "kind" || child.members[1].name != "text" || child.members[2].name != "number" then return 12;
    if child.members[0].offset_in_bytes != 0 || child.members[1].offset_in_bytes != 8 || child.members[2].offset_in_bytes != 8 then return 13;
    if child.tagged_union_bindings[0].member_index != 1 || child.tagged_union_bindings[1].member_index != 2 || child.tagged_union_bindings[1].constant_value != 1 then return 8;
    integer_tag: Integer_Tag;
    signed_info := type_info(Integer_Tag);
    if integer_tag.active != -12 || signed_info.tagged_union_bindings.count != 2 then return 9;
    if signed_info.tagged_union_bindings[0].member_index != 1 || signed_info.tagged_union_bindings[0].constant_value != 0xfffffffffffffff4 then return 10;
    return 0;
}
result :: #run exercise();
#assert result == 0;
main :: () -> s32 { return exercise(); }
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
        ..SessionConfig::default()
    };
    let built = jai_session::build_native_program(&source, &config).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn named_return_defaults_run_only_when_omitted_and_before_defer() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "named-results.jai",
        r#"
trace: s64;
record :: (digit: s64) -> s64 #no_context {
    trace = trace * 10 + digit;
    return digit;
}
choose :: (x: s64, explicit: bool) -> (val: s64 = record(x), ok: bool = record(2) == 2) #no_context {
    defer trace = trace * 10 + 3;
    if explicit return record(4);
    x += 1;
    { x := 9; return; }
}
no_default_demand :: () -> (n: s64 = never_checked, ok: bool) #no_context {
    return 17, true;
}
exercise :: () -> s32 #no_context {
    trace = 0;
    a, ok := choose(4, false);
    if a != 5 || !ok || trace != 523 then return 1;
    trace = 0;
    a, ok = choose(4, true);
    if a != 4 || !ok || trace != 423 then return 2;
    a, ok = no_default_demand();
    if a != 17 || !ok then return 3;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let config = SessionConfig::default();
    let built = jai_session::build_native_program(&source, &config).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    let missing = scratch.file("missing.jai", "f :: () -> (a: s64 = 3, bool) { return; }");
    let checked = check_entry(&missing, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diag| diag.message.contains("omits result 2")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn builtin_binary_numeric_promotion_does_not_change_assignment() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "mixed-arithmetic.jai",
        r#"
mixed :: (width: s32, offset: float32) -> s32 #no_context {
    remainder: float32 = (width % 7) * 1.0;
    inferred := 0.5 + width;
    widened: float64 = width + 0.125;
    if remainder != 3.0 || inferred != 10.5 || widened != 10.125 then return 1;
    if width - offset != 8.5 || width + offset / 2 != 10.75 || !(width > offset) then return 2;
    return 0;
}
result :: #run mixed(10, 1.5);
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return mixed(10, 1.5); }
"#,
    );
    let config = SessionConfig::default();
    let built = jai_session::build_native_program(&source, &config).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    let assignment = scratch.file("assignment.jai", "bad :: (i: s32) { f: float32 = i; }");
    let checked = check_entry(&assignment, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diag| diag.message.contains("cannot convert `s32` to `float32`")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn overlay_float32_globals_and_literals_certify_cleanly() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "overlay-f32.jai",
        r#"
Vec2 :: struct {
    x: float32;
    y: float32;
    #overlay(x) component: [2]float32 = ---;
}
offset: Vec2;
trail: [4]Vec2;
scale: float32 = 1.5;
weights: [2]float32 = .[0.25, 0.75];

exercise :: () -> s32 #no_context {
    if offset.x != 0.0 || offset.y != 0.0 then return 1;
    if scale != 1.5 || weights[0] != 0.25 || weights[1] != 0.75 then return 2;
    offset = Vec2.{ 3.0, 4.0 };
    trail[2] = Vec2.{ offset.x / 2, offset.y / 2 };
    if offset.component[0] != 3.0 || offset.component[1] != 4.0 then return 3;
    if trail[2].x != 1.5 || trail[2].y != 2.0 then return 4;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn local_types_keep_their_declaration_scope() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local-types.jai",
        r#"
exercise :: () -> s32 #no_context {
    Width :: 2;
    Element :: struct { number: s32 = 9; next: *Element; }
    Tags :: enum u8 { SMALL; LARGE; }
    Choice :: union tag: Tags = .SMALL {
        .SMALL,, small: [Width] Element;
        .LARGE,, large: s64;
    }
    read :: (element: *Element) -> s32 #no_context { return element.number; }
    item: Element;
    choice: Choice;
    p := cast(*Element) *item;
    {
        Element :: struct { number: s32 = 17; }
        inner: Element;
        if inner.number != 17 then return 1;
    }
    if item.next != null || read(p) != 9 || choice.tag != .SMALL then return 2;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn ifx_without_else_uses_the_typed_default_and_skips_effects() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "ifx-default.jai",
        r#"
Payload :: struct { count: s32 = 6; }
Mode :: enum { DECIMAL; SCIENTIFIC; }
calls: s32;
produce :: () -> Payload #no_context {
    calls += 1;
    return .{count = 8};
}
choose :: (condition: bool) -> Payload #no_context {
    return ifx condition then produce();
}
exercise :: () -> s32 #no_context {
    calls = 0;
    p := choose(false);
    if p.count != 6 || calls != 0 then return 1;
    p = choose(true);
    if p.count != 8 || calls != 1 then return 2;
    mode := Mode.DECIMAL;
    ifx calls == 1 then mode = .SCIENTIFIC;
    ifx calls == 0 then mode = .DECIMAL;
    if mode != .SCIENTIFIC then return 3;
    return 0;
}
zero :: ifx false then 5;
#assert zero == 0;
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn omitted_constant_parameters_select_the_default_specialization() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "constant-default.jai",
        r#"
ROOT :: true;
select :: (value: s32, $root := ROOT) -> s32 #no_context {
    #if root return value;
    else return value + 1;
}
exercise :: () -> s32 #no_context {
    ROOT :: false;
    if select(13) != 13 || select(13, false) != 14 then return 1;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn parenthesized_deref_writes_and_aggregate_pointer_arguments_read() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "pointer-value.jai",
        r#"
Payload :: struct { number: s32; }
read :: (p: Payload) -> s32 #no_context { return p.number; }
exercise :: () -> s32 #no_context {
    item: Payload;
    ptr := *item;
    (.*)(cast(*s32) ptr) = 23;
    if read(ptr) != 23 then return 1;
    if ((.*)ptr).number != 23 then return 2;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn local_expansion_reads_its_defining_runtime_frame() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local-expansion.jai",
        r#"
exercise :: (base: s32) -> s32 #no_context {
    plus :: inline (offset: s32) -> s32 #no_context #expand { return base + offset; }
    value := plus(7);
    if value != 19 then return 1;
    return 0;
}
result :: #run exercise(12);
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(12); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn reflected_pointer_constants_work_in_case_labels_and_any_literals() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "descriptor-constants.jai",
        r#"
Packet :: struct { number: s32 = 7; }
Alternate :: struct { number: s32; }
inspect :: (info: *Type_Info, packed: Any) -> s32 #no_context {
    if info != packed.type then return 1;
    if info == {
    case type_info(Packet); return (.*)(cast(*s32) packed.value_pointer) - 7;
    case type_info(Alternate); return 2;
    case; return 3;
    }
    return 4;
}
exercise :: () -> s32 #no_context {
    INFO :: type_info(Packet);
    value: Packet;
    return inspect(INFO, Any.{INFO, *value});
}
result :: #run exercise();
#assert result == 0;
main :: () -> s32 { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn nominal_inequality_falls_back_to_one_call_to_the_types_equality() {
    let scratch = Scratch::new();
    scratch.file(
        "Values.jai",
        r#"
Value :: struct { number: s32; }
checks: s32;
operator == :: (a: Value, b: Value) -> bool #no_context {
    checks += 1;
    return a.number == b.number;
}
"#,
    );
    let source = scratch.file(
        "comparison.jai",
        r#"
Values :: #import,file "Values.jai";
exercise :: () -> s32 #no_context {
    a := Values.Value.{number = 1};
    b := Values.Value.{number = 2};
    Values.checks = 0;
    if !(a != b) || !(a == a) || Values.checks != 2 then return 1;
    return 0;
}
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let built = jai_session::build_native_program(&source, &config).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn a_byte_case_label_does_not_change_string_overload_ranking() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "byte-label.jai",
        r#"
choose :: (value: string) -> s32 #no_context { return 1; }
choose :: (value: u8) -> s32 #no_context { return 2; }
classify :: (c: u8) -> s32 #no_context {
    if c == {
    case "\t"; return choose("x");
    case; return 3;
    }
}
exercise :: () -> s32 #no_context { return classify(cast(u8, "\t")) - 1; }
result :: #run exercise();
#assert result == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn compare_and_swap_runs_at_compile_time_and_certifies_native_code() {
    let scratch = Scratch::new();
    let source = scratch.file("cas.jai", include_str!("fixtures/atomic_cmpxchg.jai"));
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn compare_and_swap_rejects_non_atomic_operand_width() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "wide-cas.jai",
        "main :: () { x: u128; lock_cmpxchg(*x, 0, 1); }",
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|diag| diag.message.contains("atomic compare-and-swap requires")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn local_run_uses_constants_from_the_exact_lexical_site() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local-run.jai",
        r#"
calc :: (x: s32) -> s32 #no_context { return x * 2; }
exercise :: () -> s32 #no_context {
    input: s32 : 11;
    answer :: #run calc(input);
    {
        input: s32 : 19;
        answer :: #run calc(input);
        if answer != 38 return 1;
    }
    if answer != 22 return 2;
    return 0;
}
TEST :: #run exercise();
#assert TEST == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn local_distinct_and_isa_types_bind_with_nominal_identity() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "local-variants.jai",
        r#"
exercise :: () -> s32 #no_context {
    Units :: #type,distinct s32;
    Pixels :: #type,isa Units;
    #assert Units != Pixels;
    px: Pixels = 24;
    units: Units = px;
    return cast(s32) units - 24;
}
RESULT :: #run exercise();
#assert RESULT == 0;
#program_export "main" main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
}

#[test]
fn file_insert_admits_generated_declarations_before_releasing_lookup() {
    let scratch = Scratch::new();
    let source = scratch.file("insert.jai", r##"
main :: () -> s32 #no_context { return generated() + added; }
#insert "added :: 2;";
#insert #run make_source();
make_source :: () -> string #no_context { return "generated :: () -> s32 #no_context { return 40; }"; }
answer :: #run main();
#assert answer == 42;
"##);
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn named_extra_sources_share_the_program_but_not_file_private_names() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "entry.jai",
        "#assert answer == 42;\n#scope_file\nlocal :: 7;",
    );
    let options = SessionConfig {
        extra_sources: vec![(
            "<cli-add>".into(),
            "answer :: local;\n#scope_file\nlocal :: 42;".into(),
        )],
        timing_mode: jai_session::TimingMode::Trace,
        stack_trace: false,
        ..Default::default()
    };
    let session = jai_session::MultiWorkspaceSession::open(&source, &options).unwrap();
    assert!(
        !session
            .build_options(jai_session::WorkspaceId::BUILD)
            .unwrap()
            .commonly_propagated
            .stack_trace
    );
    let checked = check_entry(&source, &options).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert!(checked.trace_epoch.is_some());
    let file = (0..5)
        .map(jai_base::FileId)
        .find(|&file| checked.source_path(file) == Some(Path::new("<cli-add>")))
        .unwrap();
    assert_eq!(
        checked.source_bytes(file),
        Some(options.extra_sources[0].1.as_bytes())
    );
}

#[test]
fn slice_results_copy_bytes_and_nested_strings_into_consumer_constants() {
    let scratch = Scratch::new();
    let source = scratch.file("slices.jai", r##"
bytes: [3]u8 = .[3,7,9];
texts: [2]string = .["alpha","beta"];
get_bytes :: () -> []u8 #no_context { return bytes; }
get_texts :: () -> []string #no_context { return texts; }
b :: #run get_bytes();
s :: #run get_texts();
probe :: () -> bool #no_context { return b.count == 3 && b[1] == 7 && s.count == 2 && s[1] == "beta"; }
#assert #run probe();
"##);
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn poke_publishes_to_target_private_scope_before_its_readers_run() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        "read :: () -> s32 #no_context { return supplied(); }",
    );
    let source = scratch.file(
        "entry.jai",
        r##"
P :: #import "Provider";
#scope_file
supplied :: () -> s32 #no_context { return 42; }
#poke_name P, supplied;
answer :: #run P.read();
#assert answer == 42;
"##,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn poke_publishes_a_file_private_operator_to_its_target_module() {
    let scratch = Scratch::new();
    scratch.file(
        "provider.jai",
        "Box :: struct { n: int; } same :: (a: Box, b: Box) -> bool { return a == b; }",
    );
    let source = scratch.file(
        "entry.jai",
        r#"
Provider :: #import,file "provider.jai";
#scope_file
operator == :: (a: Provider.Box, b: Provider.Box) -> bool {
    return a.n % 10 == b.n % 10;
}
#poke_name Provider operator==;
exercise :: () -> bool {
    a := Provider.Box.{10};
    return Provider.same(a, Provider.Box.{20}) && !Provider.same(a, Provider.Box.{21});
}
#assert #run exercise();
main :: () { exercise(); }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn guest_workspace_status_is_reversible_until_completion() {
    let scratch = Scratch::new();
    for (reset, success) in [("", false), ("compiler_set_workspace_status(.OK);", true)] {
        let source = scratch.file(
            "entry.jai",
            &format!(
                "#import \"Compiler\";\n#run {{ compiler_set_workspace_status(.FAILED); {reset} }}"
            ),
        );
        let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
        assert_eq!(checked.is_ok(), success, "{:?}", checked.diagnostics());
        if !success {
            let report = checked.diagnostic_report().unwrap();
            let status = report
                .groups()
                .iter()
                .map(|group| &group.primary)
                .find(|record| {
                    record.diagnostic.message
                        == "workspace marked failed by compiler_set_workspace_status"
                })
                .unwrap_or_else(|| panic!("{:?}", checked.diagnostics()));
            assert_eq!(status.diagnostic.file(), None);
            assert_eq!(status.source, None);
        }
    }
}

#[test]
fn a_preload_without_type_info_keeps_its_context_defaults_after_sealing() {
    let scratch = Scratch::new();
    scratch.file(
        "Preload.jai",
        r#"
Services :: struct(n: int) {
    context_info: *void;
    callback: (value: int = n) -> int;
}
Context_Base :: Services(7);
Context :: struct { using #as services: Context_Base; }
"#,
    );
    let source = scratch.file(
        "entry.jai",
        r#"
identity :: (x: int = 99) -> int { return x; }
probe :: () -> bool {
    context.callback = identity;
    return size_of(#Context) == size_of(Context_Base) && context.context_info == null
        && context.services.callback() == 7 && context.callback() == 7;
}
#assert #run probe();
"#,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn inserted_context_field_is_visible_to_a_contextual_call() {
    let scratch = Scratch::new();
    scratch.file("Preload.jai", "Context_Base :: struct { base_code:s32; }\nContext :: struct { using #as base:Context_Base; }");
    let source = scratch.file(
        "entry.jai",
        r##"
#insert "#add_context additional_code:s32 = 41;";
read_context :: () -> s32 { return context.additional_code + 1; }
answer :: #run read_context();
#assert answer == 42;
"##,
    );
    let checked = check_entry(&source, &SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..Default::default()
    })
    .unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn guest_library_search_paths_reach_the_native_plan_in_order() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "entry.jai",
        r##"
#import "Compiler";
linked :: #library,system,link_always "test_search_directory";
#run {
    compiler_add_library_search_directory("z");
    compiler_add_library_search_directory("a");
    compiler_add_library_search_directory("z");
}
main :: () -> s32 #no_context {return 0;}
"##,
    );
    let built = jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    assert!(built.libraries.iter().any(|r| {
        r.spec
            .as_ref()
            .is_some_and(|s| s.name == "test_search_directory" && s.link_always())
    }));
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(built.search_paths, [cwd.join("z"), cwd.join("a")]);
}

#[test]
fn aggregate_bakes_preserve_the_original_instance_and_default_prefix() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "grid.jai",
        r#"
Grid :: struct(T: Type, M: int, N: int, Pitch: int = M + N) {
    cells: [M][N] T;
}
Rows :: #bake_arguments Grid(M = 5);
Ints :: #bake_arguments Rows(T = s32);
Bytes :: #bake_arguments Grid(M = 5, u8);
grid: Ints(N = 2);
#assert type_of(grid) == Grid(T = s32, 5, 2, 7);
#assert type_of(grid.cells) == [5][2] s32;
#assert grid.M == 5 && grid.N == 2 && grid.Pitch == 7;
#assert Ints(2) == Rows(N = 2, s32);
#assert Bytes(2) != Ints(2);
#assert Bytes(2, 0) == Grid(u8, 5, 2, 0);
match_local :: () -> bool {
    N :: 2;
    Local :: #bake_arguments Rows(T = s32, N = N);
    a: Local;
    return Local == type_of(grid) && type_of(a) == Grid(s32, 5, 2);
}
#assert #run match_local();
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn aggregate_bakes_reject_rebinding_and_incomplete_applications() {
    let scratch = Scratch::new();
    for (statement, cause) in [
        ("g: Row(M = 3, 2)", "duplicate template argument M"),
        ("g: Row(N = 2, N = 3)", "duplicate template argument N"),
        ("g: Row(2, 3)", "too many template arguments"),
        ("g: Row(K = 2)", "unknown template argument K"),
        ("g: Row()", "missing template argument N"),
        (
            "n := 2; Bad :: #bake_arguments Grid(N = n)",
            "template argument is not constant",
        ),
        (
            "bad := #bake_arguments Grid(N = 3)",
            "bind the baked aggregate template with `::` before applying it",
        ),
    ] {
        let source = scratch.file(
            "invalid-grid.jai",
            &format!(
                "Grid :: struct(M: s64, N: s64) {{ cells: [M][N]s32; }}\n\
                 Row :: #bake_arguments Grid(5);\n\
                 main :: () #no_context {{ {statement}; }}"
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked.diagnostics().iter().any(|d| d.message == cause),
            "{statement}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn bake_infers_flag_masks_from_other_supplied_constants() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "masks.jai",
        r#"
Flags :: enum_flags u32 { A; B; C; }
choose :: (x: $T, y: T, first: bool) -> T { return ifx first then x else y; }
left :: #bake_arguments choose(~(.A | .C), Flags.B);
right :: #bake_arguments choose(y = .B, x = Flags.A);
verify :: () -> bool {
    mask := left(true);
    return type_of(mask) == Flags && cast(u32)mask == 4294967290 &&
        cast(u32)left(false) == 2 && cast(u32)right(false) == 2 && cast(u32)right(true) == 1;
}
#assert #run verify();
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn bake_does_not_infer_mask_type_from_a_remaining_parameter_default() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "missing.jai",
        r#"
Flags :: enum_flags u32 { A; B; }
choose :: (x: $T, y: T = Flags.B) -> T { return x; }
mask :: #bake_arguments choose(~.A);
main :: () { x := mask(); }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("expected type")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn bake_preserves_remaining_parameters_and_specializes_detached_arrows() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "bake.jai",
        r#"
add :: (a,b) => a+b;
add10 :: #bake_arguments add(a=10);
same :: (value:$T) -> T { return value; }
same32 :: #bake_constants same(T=s32);
combine :: (x:s32, y:s32, z:s32=7) -> s32 { return x+y+z; }
fixed :: #bake_arguments combine(y=3);
test :: () -> s32 { cb:(s32)->s32 = same32; return cb(fixed(z=5,x=2)) + xx add10(22); }
#assert #run test() == 42;
main :: () -> s32 { return test(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn code_return_quotes_the_null_literal_but_preserves_null_values() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "return-null.jai",
        r#"
#import "Compiler";
quoted :: () -> Code #compile_time { return null; }
absent :: () -> Code #compile_time { c: Code = null; return c; }
pointer :: () -> *int #compile_time { return null; }
syntax :: #run quoted();
missing :: #run absent();
probe :: () -> bool #compile_time {
    p: *int = #insert syntax;
    return p == null && pointer() == null
        && compiler_get_nodes(syntax) != null && compiler_get_nodes(missing) == null;
}
#assert #run probe();
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn run_publishes_null_code_without_a_capture_and_retains_real_quotes() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "publish.jai",
        r#"
#import "Compiler";
make :: (empty: bool) -> Code #compile_time {
    if empty { c: Code = null; return c; }
    return #code 42;
}
missing :: #run make(true);
present :: #run make(false);
probe :: () -> bool #compile_time {
    return compiler_get_nodes(missing) == null && (#insert present) == 42;
}
#assert #run probe();
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn typed_run_block_and_source_metadata_are_constants_in_declarations() {
    let scratch = Scratch::new();
    let source = scratch.file("locations.jai", "L :: #location();\nDIR :: #filepath;\nFILE :: #file;\nLINE :: #line;\n#assert L.line_number == 1 && L.character_number == 6;\n#assert DIR.count > 0 && FILE == L.fully_pathed_filename && LINE == 4;\nTEXT :: #run -> string { return \"hello\"; };\n#assert TEXT == \"hello\"; main :: () {}\n");
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn code_overload_forwards_absent_fields_without_requoting_or_boxing() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "dispatch.jai",
        r#"
#import "Compiler";
Rule :: struct { c: Code; }
select :: ($q: Code) -> int #expand { if compiler_get_nodes(q) == null return 1; return 2; }
select :: (a: Any) -> int #compile_time {
    if a.type != type_info(Code) return 0;
    p := cast(*Code) a.value_pointer;
    c := p.*;
    if compiler_get_nodes(c) == null return 3;
    return 4;
}
visit :: ($T: Type, $r: T) -> int #compile_time {
    a: Any = r.c;
    if type_of(r.c) != Code return 0;
    return select(r.c) * 10 + select(a);
}
#assert #run select(null) == 2;
#assert #run visit(Rule, {#code null}) == 24;
#assert #run visit(Rule, {null}) == 13;
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn run_forwards_known_code_values_without_executing_quoted_calls() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "run-code.jai",
        r#"
#import "Compiler";
Rule :: struct { payload: Code; }
category :: (q: Code) -> int #compile_time {
    root := compiler_get_nodes(q);
    if root == null return 1;
    if root.kind == .LITERAL return 2;
    if root.kind == .PROCEDURE_HEADER return 3;
    if root.kind == .DIRECTIVE_RUN return 4;
    return 0;
}
pass :: ($arg: Code) -> int #expand { return #run category(arg); }
read :: ($item: Rule) -> int #expand { return pass(#run item.payload); }
collect :: ($batch: ..Rule) -> int #compile_time {
    return 100 * read(batch[0]) + 10 * read(batch[1]) + read(batch[2]);
}
#assert #run collect({#code,null}, {#code null}, {x => x + 7}) == 123;
absent :: #code,null;
#assert #run pass(#run absent) == 1;
#assert #run pass(#run #code null) == 2;
#assert #run pass(#code #run absent) == 4;
#assert #run pass(#run missing()) == 4;
calls: int;
tick :: () -> int { calls += 1; return 3; }
make :: () -> Code { calls += 1; return #code 42; }
#assert #run pass(#run tick()) == 4;
#assert #run pass(#run make()) == 4;
#assert #run calls == 0;
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn null_code_is_a_value_but_a_quoted_null_literal_is_insertable() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "accept.jai",
        r#"
#import "Compiler";
none :: #code, /* no tree */ null;
#assert type_of(none) == Code;
Rule :: struct { capture: Code; }
probe :: ($c: Code, $r: Rule, extra := #code,null, last := none) -> bool #compile_time {
    local :: #code,null;
    quoted :: #code /*,*/ null;
    p: *int = #insert quoted;
    member: Code = r.capture;
    syntax :: #code r.capture;
    return p == null && compiler_get_nodes(quoted) != null
        && compiler_get_nodes(r.capture) == null && compiler_get_nodes(syntax) != null
        && compiler_get_nodes(local) == null && compiler_get_nodes(c) == null
        && compiler_get_nodes(member) == null && compiler_get_nodes(extra) == null
        && compiler_get_nodes(last) == null;
}
#assert #run probe(#code,null, {#code,null});
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn a_quoted_null_code_directive_has_no_expression_child() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "introspection.jai",
        r#"
#import "Compiler";
probe :: () -> bool #compile_time {
    n := cast(*Code_Directive_Code) compiler_get_nodes(#code #code,null);
    q := cast(*Code_Directive_Code) compiler_get_nodes(#code #code null);
    return n.code_flags & .NULL && n.expression == null && !(q.code_flags & .NULL) && q.expression != null;
}
#assert #run probe();
main :: () {}
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn insertion_rebinds_only_at_an_explicit_scope_modifier() {
    let scratch = Scratch::new();
    let body = "apply :: (f:Code) #expand { a:s32=22; #insert,scope() f; }\nf :: () -> s32 { first:s32=20; apply(#code {first += a;}); return first; }\n#assert #run f() == 42; main :: () {}";
    let source = scratch.file("insert.jai", body);
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    let source = scratch.file("anchored.jai", &body.replace(",scope()", ""));
    assert!(
        check_entry(&source, &stock_metaprogram_config())
            .unwrap()
            .diagnostics()
            .iter()
            .any(|d| d.message == "undeclared name a")
    );
}

#[test]
fn absent_insertion_target_uses_only_the_operands_lexical_scope() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "absent.jai",
        r#"
resolve :: ($target: Code, $operand: Code) -> int #expand {
    n: int = 3;
    return (#insert,scope(target) operand) * 10 + (#insert,scope() operand);
}
probe :: () -> bool {
    n: int = 1;
    source :: #code n;
    {
        n: int = 2;
        return resolve(#code,null, source) == 13 && resolve(#code null, source) == 23;
    }
}
#assert #run probe();
main :: () -> s32 { if !probe() return 1; return 0; }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
    let source = scratch.file(
        "hidden.jai",
        r#"
source :: #code secret;
main :: () -> s32 {
    secret: s32 = 7;
    return #insert,scope(#code,null) source;
}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message == "undeclared name secret")
    );
}

#[test]
fn insertion_rebinds_free_names_to_the_target_not_the_macro_or_operand() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "target.jai",
        r#"
Box :: struct { n: s32; }
n :: 7;
file :: #code 0;
resolve :: (destination: Code, value: Code) -> s32 #expand {
    n: s32 = 3;
    return (#insert value)*100 + (#insert,scope(destination) value)*10 + (#insert,scope() value);
}
apply :: (code: Code) #expand {
    n: s32 = 100;
    #insert,scope(code) code;
}
add :: (call := #caller_code) #expand {
    n: s32 = 200;
    #insert,scope(call) -> string { return "n += 2;"; }
}
probe :: () -> s32 {
    n: s32 = 1;
    q :: #code n;
    {
        n: s32 = 2;
        t :: #code 0;
        alias :: t;
        if resolve(alias,q) != 123 return 1;
        if (#insert,scope(file) q) != 7 return 2;
        {
            n: s32 = 4;
            (#insert,scope(alias) q) += 1;
            #insert,scope(alias) -> Code { return #code {
                b: Box;
                { n: s32 = 5; b.n = n; }
                n += b.n;
            }; }
            if n != 4 return 3;
        }
        apply(#code { n += 1; });
        add();
        if n != 11 return 4;
    }
    return n - 1;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn insertion_preserves_quoted_places_when_an_outer_constant_moves_ahead_of_the_block() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "replay.jai",
        r#"
ordinary :: () -> s32 {
    {
        x: s32 = 1;
        q :: #code x;
        y: s32 = K;
        return (#insert q) + y;
    }
    K :: 41;
}
#assert #run ordinary() == 42;

target :: () -> s32 {
    {
        x: s32 = 1;
        {
            x: s32 = 2;
            q :: #code 0;
            // On replay K takes slot zero, and the old slot of the quoted x
            // belongs to the outer x. The nearest x at insertion is wrong too.
            y :: #run K;
            {
                x: s32 = 100;
                (#insert,scope(q) #code x) += y;
                if x != 100 return 0;
            }
            return x;
        }
    }
    K :: 40;
}
#assert #run target() == 42;

Box :: struct { n: s32; }
pair :: () -> (s32,s32) { return 1,2; }
iteration :: () -> s32 {
    {
        a, b := pair();
        using box := Box.{3};
        for i : 4..4 {
            q :: #code a + b + n + cast(s32)i;
            y: s32 = K;
            return (#insert q) + y;
        }
    }
    K :: 32;
    return 0;
}
#assert #run iteration() == 42;

spliced :: () -> s32 {
    {
        make :: "x: s32 = 1; q :: #code x;";
        #insert make;
        first :: q;
        {
            #insert make;
            y: s32 = K;
            (#insert first) += y;
            if (#insert q) != 1 return 0;
        }
        return x;
    }
    K :: 41;
}
#assert #run spliced() == 42;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn insertion_scope_does_not_resurrect_a_local_or_fall_back_to_the_insertion() {
    let scratch = Scratch::new();
    for (target, message) in [
        ("dead", "captured local `n` is no longer in scope"),
        ("before", "undeclared name n"),
        ("42", "#insert scope target must be a constant Code value"),
        ("null", "#insert scope target must be a constant Code value"),
        (
            "cast(*int) null",
            "#insert scope target must be a constant Code value",
        ),
        ("live", "#insert scope target must be a constant Code value"),
        (
            "before, dead",
            "expected one #insert scope modifier: scope() or scope(code)",
        ),
    ] {
        let source = scratch.file(
            "bad-target.jai",
            &format!(
                r#"
make :: () -> Code {{ n: s32 = 9; return #code 0; }}
dead :: #run make();
main :: () -> s32 {{
    before :: #code 0;
    n: s32 = 2;
    live: Code = before;
    return #insert,scope({target}) #code n;
}}
"#
            ),
        );
        let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
        assert!(
            checked.diagnostics().iter().any(|d| d.message == message),
            "{target}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn insertion_loop_target_preserves_iteration_aliases_in_nested_quotes() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "target.jai",
        r#"
#import "Basic";
Series :: struct { last: int; }
for_expansion :: (s: *Series, body: Code, flags: For_Flags) #expand {
    for value: 1..s.last {
        `it := value;
        `it_index := value - 1;
        #insert,scope(body) body;
    }
}
probe :: () -> int {
    elem: int = 100;
    score: int = 0;
    for elem: Series.{2} {
        q :: #code elem;
        score += (#insert q);
    }
    return score;
}
#assert #run probe() == 3;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn insertion_distinguishes_quoted_and_current_local_imports() {
    let scratch = Scratch::new();
    scratch.file("one.jai", "get :: () -> int { return 2; }");
    scratch.file("two.jai", "get :: () -> int { return 5; }");
    let source = scratch.file(
        "edited.jai",
        r#"
#import "Compiler";
edit :: (q: Code) -> Code {
    root := cast(*Code_Binary_Operator) compiler_get_nodes(q);
    lit := cast(*Code_Literal) root.right;
    lit._s64 = 9;
    return compiler_get_code(cast(*Code_Node) root);
}
probe :: () -> s32 {
    #import,file "one.jai";
    q :: #code get() + 4;
    nested :: #code (#run get());
    changed :: #run edit(q);
    {
        #import,file "two.jai";
        if (#insert q) != 6 return 1;
        if (#insert changed) != 11 return 2;
        if (#insert,scope(changed) #code get()) != 2 return 3;
        if (#insert,scope() q) != 9 return 4;
        if (#insert nested) != 2 return 5;
        if (#insert,scope() nested) != 5 return 6;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();

    // Different import views of the same caller cannot make a macro's
    // local variable visible to an ordinary anchored insertion.
    let source = scratch.file(
        "caller.jai",
        r#"
apply :: (f:Code) #expand { a:s32=22; #insert f; }
f :: () -> s32 {
    #import,file "one.jai";
    first:s32=20;
    q :: #code {first += a;};
    { #import,file "two.jai"; apply(q); }
    return first;
}
#assert #run f() == 42;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message == "undeclared name a"),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn insertion_edited_code_can_supply_either_the_target_or_the_operand() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "target.jai",
        r#"
#import "Compiler";
edit :: (q: Code) -> Code {
    root := cast(*Code_Binary_Operator) compiler_get_nodes(q);
    lit := cast(*Code_Literal) root.right;
    lit._s64 = 9;
    return compiler_get_code(cast(*Code_Node) root);
}
probe :: () -> s32 {
    n: s32 = 1;
    q :: #code n + 4;
    edited :: #run edit(q);
    {
        n: s32 = 2;
        local :: #code 0;
        if (#insert,scope(local) edited) != 11 return 1;
        if (#insert,scope(edited) #code n) != 1 return 2;
        if (#insert edited) != 10 return 3;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn insertion_target_keeps_forward_constants_after_the_quoting_frame_exits() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "target.jai",
        r#"
make :: () -> Code {
    t :: #code 0;
    n :: 21;
    return t;
}
outer :: #run make();
probe :: () -> s32 {
    target :: #code 0;
    {
        n: s32 = 1;
        return (#insert,scope(target) #code n) + (#insert,scope(outer) #code n);
    }
    n :: 21;
}
#assert #run probe() == 42;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn insertion_in_an_initializer_uses_the_previous_binding_only_for_that_quote() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "target.jai",
        r#"
rollback :: () -> s32 {
    n: s32 = 1;
    {
        // Demand a sibling while the first initializer is temporarily hiding n.
        n :: ifx is_constant(#code 0) then sibling else #code 1;
        sibling :: #code true;
        if type_of(#insert,scope(sibling) #code n) != Code return 5;
    }
    return 0;
}
#assert #run rollback() == 0;
n :: 4;
probe :: () -> s32 {
    earlier :: #code 0;
    n :: #code 0;
    later :: #code 0;
    if (#insert,scope(n) #code n) != 4 return 1;
    if (#insert,scope(earlier) #code n).type != s64 return 2;
    if (#insert,scope(later) #code n).type != s64 return 3;
    {
        t :: #code 0;
        n :: #code true;
        if (#insert,scope(n) #code n).type != s64 return 4;
    }
    return 0;
}
#assert #run probe() == 0;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn direct_build_publishes_watched_library_before_planning_its_unwatched_consumer() {
    let scratch = Scratch::new();
    let library = scratch.file(
        "shared.jai",
        "#program_export answer :: () -> s32 #no_context { return 42; }",
    );
    let program = scratch.file("use.jai", "lib :: #library,no_static_library \"shared\"; answer :: () -> s32 #no_context #elsewhere lib; main :: () -> s32 { return answer(); }");
    let source = scratch.file("build.jai", &r#"
#import "Compiler";
#run {
    lib := compiler_create_workspace(); o := get_build_options(lib);
    o.output_type = .DYNAMIC_LIBRARY; o.output_executable_name = "shared"; set_build_options(o,lib);
    compiler_begin_intercept(lib); add_build_file("LIB",lib);
    while true { m := compiler_wait_for_message(); if !m break;
        if m.kind == .COMPLETE { if (cast(*Message_Complete) m).error_code != .NONE compiler_report("library failed"); break; }
    }
    compiler_end_intercept(lib);
    app := compiler_create_workspace(); add_build_file("APP", app);
    set_build_options_dc(.{do_output=false});
}
"#.replace("\"LIB\"", &jai_path_literal(&library))
    .replace("\"APP\"", &jai_path_literal(&program)));
    let mut publication = Vec::new();
    let checked = jai_session::plan_native_program_with_publisher(
        &source,
        stock_metaprogram_config(),
        &mut |_, opts: &jai_session::BuildOptions, product: jai_session::NativeBuildPlanOutput| {
            publication.push(opts.output_type);
            if opts.output_type == jai_session::OutputType::EXECUTABLE {
                use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest};
                let identity = ResolvedLibraryRequest::External(if cfg!(windows) {
                    LinkerLibraryIdentity::ImportLibrary(scratch.path().join("shared"))
                } else {
                    LinkerLibraryIdentity::Path(scratch.path().join(if cfg!(target_os = "macos") {
                        "shared.dylib"
                    } else {
                        "shared.so"
                    }))
                });
                assert!(product.libraries.iter().any(|lib| lib.identity == identity
                    && lib.symbols.keys().map(AsRef::as_ref).eq(["answer"])));
            }
            Ok(staged_output(scratch.path().join("output")))
        },
    );
    match checked {
        Ok(jai_session::NativeBuildOutcome::NoOutput(_)) => {},
        Err(e) => panic!("{e:?}"),
        _ => panic!("unexpected root artifact"),
    }
    assert_eq!(publication, [
        jai_session::OutputType::DYNAMIC_LIBRARY,
        jai_session::OutputType::EXECUTABLE
    ]);
}

#[test]
fn embedded_and_indirect_base_conversions_preserve_null_and_member_identity() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "upcast.jai",
        r#"
Base :: struct { n: s64; }
Inline :: struct { padding: s64; using #as base: Base; }
Indirect :: struct { padding: s64; using base: *Base; }
inline_base :: (p: *Inline) -> *Base #no_context { return p; }
indirect_base :: (p: *Indirect) -> *Base #no_context { return p; }
exercise :: () -> s32 #no_context {
    a: Inline; b: Indirect; b.base = *a.base;
    if inline_base(*a) != *a.base || indirect_base(*b) != b.base return 1;
    if inline_base(null) != null || indirect_base(null) != null return 2;
    b.base = null; if indirect_base(*b) != null return 3;
    return 0;
}
#assert #run exercise() == 0;
#program_export main :: () -> s32 #c_call { return exercise(); }
"#,
    );
    jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
}

#[test]
fn hosted_context_base_and_extensions_share_the_nested_array_stride() {
    let scratch = Scratch::new();
    let source = scratch.file("contexts.jai",r#"
#add_context tag: s64 = 17;
Wrapper :: struct { first: s64; contexts: [2]Context; last: s64 = 42; }
exercise :: () -> s32 {
    direct: Context; nested: Wrapper;
    nested.contexts[1].base.thread_index = 7;
    if nested.contexts[1].thread_index != 7 || nested.contexts[0].thread_index != 0 return 1;
    if direct.base.allocator.proc == null || nested.contexts[1].tag != 17 || nested.last != 42 return 2;
    return 0;
}
#assert #run exercise() == 0;
main :: () -> s32 { return exercise(); }
"#);
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn mixed_overload_aliases_keep_candidate_identity_names_and_type_inference() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "mixed.jai",
        r#"
assign :: (p: *$B, key: $F, value: s64) #modify { F = B; return true; } { p.* = key; }
Mode :: enum u32 { code :: 2; other :: 1; }
set :: assign;
set :: (word: *u32, value: u32) { word.* = value; }
put :: set;
read :: (v: int) -> int { return v; }
get :: read;
get :: read;
get :: (v: int, n: int) -> int { return v + n; }
exercise :: () -> bool {
    mode: Mode; word: u32;
    put(*mode, .code, 0);
    set(*word, value = 7);
    selected: (int) -> int = get;
    return mode == .code && word == 7 && selected(3) == 3 && get(v = 8) == get(6, 2);
}
#assert #run exercise();
main :: () { exercise(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn callable_aliases_extend_imported_overloads_across_loaded_files() {
    let scratch = Scratch::new();
    scratch.file(
        "provider.jai",
        r#"
pick :: (v: int) -> int { return v + 1; }
helper :: (v: string) -> int { return v.count; }
keep :: 8;
#scope_module;
pick :: () -> int { return 7; }
"#,
    );
    scratch.file(
        "more.jai",
        r#"
pick :: (v: bool) -> int { return 7; }
exercise :: () -> bool {
    return pick(3) == 4 && pick("xx") == 2 && pick(1, 2) == 3 && pick(true) == 7 && keep(3) == 4;
}
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
#import,file "provider.jai";
P :: #import,file "provider.jai";
using,only(pick) P;
pick :: helper;
pick :: P.helper;
pick :: (v: int, n: int) -> int { return v + n; }
keep :: (n: int) -> int { return n + 1; }
#load "more.jai";
#assert #run exercise();
main :: () { exercise(); }
"#,
    );
    let config = stock_metaprogram_config();
    jai_session::build_native_program(&source, &config).unwrap();

    scratch.file("other.jai", "pick :: (n: int) -> int { return n + 2; }");
    for (bindings, call, diagnostic) in [
        ("pick :: 8;", "pick(1)", "callee is not a procedure"),
        ("pick :: helper;", "pick()", "no overload accepts"),
        (
            r#"pick :: helper; #import,file "other.jai";"#,
            "pick(1)",
            "call is ambiguous between",
        ),
    ] {
        let source = scratch.file(
            "bad.jai",
            &format!(r#"#import,file "provider.jai"; {bindings} main :: () {{ {call}; }}"#),
        );
        let checked = check_entry(&source, &config).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(diagnostic)),
            "{:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn mixed_overloads_do_not_drop_a_conflicting_declaration() {
    let scratch = Scratch::new();
    for (other, diagnostic) in [
        ("alias :: 17;", "ambiguous callee"),
        ("alias :: original;", "call is ambiguous between"),
    ] {
        let source = scratch.file("ambiguous.jai", &format!(
            "original :: (v: int) {{}} {other} alias :: (v: int) {{}} main :: () {{ alias(3); }}"
        ));
        let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(diagnostic)),
            "{:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn overload_alias_selects_public_and_poked_candidates_in_its_own_scope() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "alias.jai",
        r#"
Math :: #import "Math";
Vector2 :: struct { n: float; }
dot_product :: (a: Vector2, b: Vector2) -> float { return a.n + b.n; }
#poke_name Math dot_product;
apply :: Math.dot;
exercise :: () -> bool {
    a := Math.Vector2.{2, 3};
    b := Vector2.{4};
    selected: (Vector2, Vector2) -> float = Math.dot;
    return Math.dot(a, a) == 13 && apply(b, b) == 8 && selected(b, b) == 8;
}
#assert #run exercise();
main :: () { exercise(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn expected_procedure_signature_selects_qualified_overload() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "srgb.jai",
        r#"
#import "Srgb";
exercise :: () -> bool {
    fn32: (float32) -> float32 = Srgb.srgb_to_linear;
    fn64: (float64) -> float64 = Srgb.srgb_to_linear;
    return fn32(1) == 1 && fn64(1) == 1;
}
#assert #run exercise();
main :: () { exercise(); }
"#,
    );
    jai_session::build_native_program(&source, &stock_metaprogram_config()).unwrap();
}

#[test]
fn addressable_temporaries_and_constant_array_extent_reach_real_calls() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "temporaries.jai",
        r#"
Item :: struct { n: s64; }
make :: (n: s64) -> Item #no_context { return .{n}; }
read :: (p: *Item) -> s64 #no_context { return p.n; }
count :: (n: u32) -> s64 #no_context { return n; }
exercise :: () -> s64 #no_context {
    buffer: [42]u8;
    a := *Item.{3};
    return read(*make(a.n)) + count(buffer.count - 1);
}
#assert #run exercise() == 44;
#program_export main :: () -> s32 #c_call { return cast(s32)exercise(); }
"#,
    );
    jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
}

#[test]
fn labeled_return_operands_run_in_source_order_and_bind_signature_positions() {
    let scratch = Scratch::new();
    let source = scratch.file("results.jai", r#"
next :: (p: *s64) -> s64 #no_context { p.* += 1; return p.*; }
ordered :: () -> a:s64, b:s64 = 20, c:s64 #no_context {
    n:s64;
    return c=next(*n), a=next(*n);
}
exercise :: () -> s32 #no_context { a,b,c := ordered(); if a != 2 || b != 20 || c != 1 return 1; return 0; }
#assert #run exercise() == 0;
#program_export main :: () -> s32 #c_call { return exercise(); }
"#);
    jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
}

#[test]
fn grouped_shared_literals_have_one_identity_and_one_body() {
    let scratch = Scratch::new();
    let source = scratch.file("shared.jai", r#"
        #no_reset count: int;
        next :: () -> int #no_context { count += 1; return count; }
        A, B :: struct { x: int; n :: #run next(); };
        f, g :: () -> int #no_context { return #run next(); };
        Holder :: struct {
            C, D :: struct { x: int; n :: #run next(); };
            h, i :: () -> int #no_context { return #run next(); };
        }
        #assert A == B && Holder.C == Holder.D;
        #assert #run (f == g && Holder.h == Holder.i);
        test :: () -> int #no_context {
            X, Y :: struct { x: int; };
            x: X; y: Y; x = y;
            j, k :: () -> int #no_context { return 1; };
            return A.n + B.n + f() + g() + Holder.C.n + Holder.D.n + Holder.h() + Holder.i() + j() + k();
        }
        #assert #run test() == 22;
    "#);
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 6);
}

#[test]
fn grouped_file_discards_do_not_bind_or_convert() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "discard.jai",
        r#"
        pair :: () -> string, s64 #no_context { return "ignored", 42; }
        _, b : s64 = #run pair();
        #program_export _, c := #run pair();
        #assert !#exists(_);
        #assert #run (b + c) == 84;
        #program_export main :: () -> s32 #c_call { return cast(s32) c; }
    "#,
    );
    let built = jai_session::build_native_program(&source, &SessionConfig::default()).unwrap();
    let exports = built.certified.native_inputs().unwrap().global_exports();
    assert_eq!(exports.len(), 1);
    assert_eq!(exports[0].exported_symbol, "c");
}

#[test]
fn grouped_discard_type_splices_are_checked_without_conversion() {
    let scratch = Scratch::new();
    let pair = r#"pair :: () -> string, s64 #no_context { return "ignored", 42; }"#;
    for (file, declaration) in [
        ("single.jai", r#"_ : (#insert "MissingType") = 1;"#),
        (
            "shared.jai",
            r#"_, _ : (#insert "MissingType") = #run pair();"#,
        ),
        (
            "inline.jai",
            r#"_ : (#insert "MissingType"), b : s64 = #run pair();"#,
        ),
    ] {
        let source = scratch.file(file, &format!("{pair} {declaration}"));
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert_eq!(
            checked
                .diagnostics()
                .iter()
                .filter(|d| d.message.contains("MissingType"))
                .count(),
            1,
            "{file}: {:?}",
            checked.diagnostics()
        );
    }
    let source = scratch.file(
        "valid.jai",
        &format!(
            r#"{pair}
        _ : (#insert "s64") = "ignored";
        _, _ : (#insert "s64") = #run pair();
    "#
        ),
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn grouped_file_discards_preserve_result_arity() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "discard.jai",
        "one :: () -> int #no_context { return 1; } _, _ := #run one();",
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked.diagnostics().iter().any(|d| d
            .message
            .contains("more assignment targets than #run results")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn grouped_excess_types_are_rejected() {
    let scratch = Scratch::new();
    let source = scratch.file("types.jai", "a, b: int, s64, MissingType;");
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("more types than declaration targets")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn grouped_file_effects_walk_operands_not_quoted_code() {
    for (source, runs) in [
        ("a, b: (x: [#run 1]int) -> [#run 2]int;", 2),
        ("#align (#run 8) x, y: int;", 1),
        ("x :: #bytes (#run 1);", 1),
        ("x :: #bake_arguments f(#run 1);", 1),
        ("x :: #bake_constants f(#run 1);", 1),
        // The parser represents bare `inline` as a directive.
        ("x :: inline f(#run 1);", 1),
        ("x :: (#run 1).#insert (#run 2);", 2),
        ("x :: #code (#run 1); y :: #procedure_of_call f(#run 2);", 0),
    ] {
        let file = jai_ir::IrFile::parse(jai_base::FileId(0), source.as_bytes().into());
        assert_eq!(
            file.diagnostics().count(),
            0,
            "{source}: {:?}",
            file.diagnostics().collect::<Vec<_>>()
        );
        assert_eq!(
            file.outline()
                .roots()
                .iter()
                .filter(|root| matches!(root.kind, jai_ir::MandatoryKind::Run(_)))
                .count(),
            runs,
            "{source}"
        );
    }
}

#[test]
fn grouped_splice_discard_and_parenthesized_alias_keep_their_own_demand() {
    let file = jai_ir::IrFile::parse(
        jai_base::FileId(0),
        (&br#"_, b := #insert "1", 2; A :: (#type int);"#[..]).into(),
    );
    let mut decls = file.outline().declarations().map(|(_, row)| row);
    let b = decls.next().unwrap();
    assert_eq!(b.name.as_str(), "b");
    assert_eq!(b.target, 1);
    assert_eq!(b.splice, None);
    assert_eq!(decls.next().unwrap().kind, jai_ir::DeclKind::Alias);
    assert!(decls.next().is_none());
    let scratch = Scratch::new();
    scratch.file("Provider.jai", r#"_, b := #insert "missing_name", 2;"#);
    let source = scratch.file(
        "main.jai",
        r#"M :: #import "Provider"; #assert !#exists(M._);"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("missing_name")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn grouped_invalid_imports_are_diagnosed_on_active_branches_only() {
    let scratch = Scratch::new();
    for (decl, message) in [
        (
            r#"x :: (#import "Absent").member;"#,
            "#import must stand alone",
        ),
        (r#"x := #import "Absent";"#, "a module alias requires"),
        (
            r#"x, y, z :: #import "Absent", 1;"#,
            "one shared initializer",
        ),
    ] {
        let source = scratch.file(
            "imports.jai",
            &format!("#if false {{ {decl} }} #if true {{ {decl} }}"),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        let diagnostics = checked.diagnostics();
        assert_eq!(
            diagnostics
                .iter()
                .filter(|d| d.message.contains(message))
                .count(),
            1,
            "{diagnostics:?}"
        );
    }
}

#[test]
fn grouped_discarded_import_loads_without_an_alias_or_view() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "seen :: 1; probe :: #run 2;");
    let source = scratch.file(
        "main.jai",
        r#"_, b :: #import "Provider", 2; #assert !#exists(_) && !#exists(seen) && b == 2;"#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    assert_eq!(checked.counter(Counter::ComptimeRuns), 1);
}

#[test]
fn enum_padding_reset_and_nested_local_run_survive_shape_settlement() {
    let scratch = Scratch::new();
    let padding_priority = scratch.file(
        "padding_priority.jai",
        r#"
        slow :: () -> int #no_context { return 10; }
        E :: enum {
            _ :: #run slow();
            A;
            C :: A + 1;
            get :: () -> int #no_context { return C; }
        }
        #assert #run E.get() == 12;
        #assert cast(int) E.C == 12;
        "#,
    );
    let padding_escape = scratch.file(
        "padding_escape.jai",
        r#"
        #no_reset f: #type () -> int #no_context;
        set :: (g: #type () -> int #no_context) -> int #no_context { f = g; return 10; }
        A :: 99;
        E :: enum {
            _ :: 1;
            Start :: 2;
            First;
            A;
            _ :: #run set(() -> int #no_context { return A; });
            B;
            #if C == 12 { OK; }
            C :: B + 1;
        }
        #assert #run f() == 4;
        #assert cast(int) E.OK == 12;
        #assert cast(int) E.C == 12;
        "#,
    );
    let nested_local = scratch.file(
        "nested_local.jai",
        r#"
        K :: 10;
        OpaqueLocal :: enum {
            B;
            P :: #run (() -> int #no_context {
                Y :: 1;
                return #run (B + Y + K);
            })();
            #if P == 11 { #insert "OK;"; }
        }
        #assert cast(int) OpaqueLocal.OK == 12;
        "#,
    );
    for jobs in [1u8, 4] {
        let config = SessionConfig {
            jobs: std::num::NonZeroU8::new(jobs).unwrap(),
            ..SessionConfig::default()
        };
        for path in [&padding_priority, &padding_escape, &nested_local] {
            let checked = check_entry(path, &config).unwrap();
            assert!(
                checked.is_ok(),
                "{path:?} -j {jobs}: {:?}",
                checked.diagnostics()
            );
        }
    }
}

#[test]
fn enum_automatic_variant_shadows_bare_imported_module_on_early_read() {
    let scratch = Scratch::new();
    scratch.file("Foo.jai", "X :: 1;");
    let source = scratch.file(
        "main.jai",
        r#"
        #import "Foo";
        E :: enum {
            Foo;
            #if C == 1 { OK; }
            C :: Foo.X;
        }
        "#,
    );
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let checked = check_entry(&source, &config).unwrap();
    assert!(
        !checked.is_ok(),
        "automatic variant Foo must shadow bare import Foo"
    );
}

#[test]
fn publication_protects_loaded_unicode_sources_and_unopened_operand_aliases() {
    let scratch = Scratch::new();
    let entry = scratch.file("主 🐈.jai", "#load \"déf.jai\"; main :: () { f(); }");
    let loaded = scratch.file("déf.jai", "f :: () {}");
    let extra = scratch.file("other.jai", "");
    let protected = jai_session::InvocationSources::new(std::iter::once(extra.clone()));
    let config = SessionConfig {
        protected_sources: Some(protected.clone()),
        ..SessionConfig::default()
    };
    let checked = check_entry(&entry, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    let loaded_alias = scratch.path().join("output");
    let operand_alias = scratch.path().join("extra-output");
    assert!(!protected.protects(&loaded_alias).unwrap());
    fs::hard_link(loaded, &loaded_alias).unwrap();
    fs::hard_link(extra, &operand_alias).unwrap();
    assert!(protected.protects(&loaded_alias).unwrap());
    assert!(protected.protects(&operand_alias).unwrap());
    assert!(!protected.protects(&scratch.file("unrelated", "")).unwrap());
}

#[test]
fn program_module_qualifier_reaches_module_declarations_without_an_import() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r#"
Root :: #this;
main :: () -> s32 #no_context { return Root.answer() - 42; }
#assert #run main() == 0;
#scope_module
answer :: () -> s32 #no_context { return 42; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn named_type_paths_cross_aggregate_and_module_namespaces() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
#module_parameters(n: int);
Self_Module :: #this;
count :: () -> int #no_context { return size_of(Self_Module.Item); }
#scope_module
Item :: struct { payload: [n] u8; }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
First :: #import,file "Provider.jai"(2);
Second :: #import,file "Provider.jai"(3);
Holder :: struct { Units :: Second; }
main :: () -> s32 #no_context {
    direct: First.Item;
    wrapped: Holder.Units.Item;
    return cast(s32) (size_of(type_of(direct)) + size_of(type_of(wrapped)) - 5);
}
#assert #run First.count() == 2;
#assert #run Second.count() == 3;
#assert #run main() == 0;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn named_type_paths_reject_a_terminal_module() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "Item :: s32;");
    let source = scratch.file(
        "main.jai",
        r#"
Provider :: #import,file "Provider.jai";
Holder :: struct { Units :: Provider; }
main :: () { value: Holder.Units; }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let diagnostics = checked.diagnostics();
    assert!(!checked.is_ok(), "{diagnostics:?}");
    assert!(
        diagnostics
            .iter()
            .any(|diag| diag.message.contains("expected a named type in module")),
        "{diagnostics:?}"
    );
}

#[test]
fn dependent_member_types_cross_module_instances() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
#module_parameters(n: int);
Self_Module :: #this;
#scope_module
Item :: struct { payload: [n] u8; }
"#,
    );
    let source = scratch.file(
        "main.jai",
        r#"
First :: #import,file "Provider.jai"(2);
Second :: #import,file "Provider.jai"(3);
A :: struct { Units :: First; }
B :: struct { Units :: Second; }
item :: (using $Scope: Type) -> Scope.Units.Self_Module.Item #no_context {
    result: Scope.Units.Self_Module.Item;
    return result;
}
#assert size_of(type_of(item(A))) == 2;
#assert size_of(type_of(item(B))) == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn dependent_member_types_reject_a_module_in_a_type_slot() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "Item :: s32;");
    let source = scratch.file(
        "main.jai",
        r#"
Provider :: #import,file "Provider.jai";
Holder :: struct { Units :: Provider; }
item :: ($Scope: Type) -> *Scope.Units { return null; }
main :: () { value := item(Holder); }
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    let mut rendered = Vec::new();
    checked.write_diagnostics(&mut rendered).unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(
        rendered.contains("expected a named type in module"),
        "{rendered}"
    );
}

#[test]
fn dependent_member_types_protect_a_provisional_named_module_read() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        r#"
Item :: s32;
#scope_file
P :: #import "Provider";
Holder :: struct { Units :: P; }
answer :: ($Scope: Type) -> Scope.Units.Item #no_context { return 7; }
#if size_of(type_of(answer(Holder))) == 4 #load "Extra.jai";
"#,
    );
    let source = scratch.file("main.jai", r#"P :: #import "Provider"; #assert P.loaded;"#);
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    for (scope, conflict) in [("#scope_module", true), ("#scope_file", false)] {
        scratch.file(
            "Extra.jai",
            &format!("#module_parameters(N := 1) {{ {scope} Item :: s64; }}\nloaded :: true;"),
        );
        let checked = check_entry(&source, &config).unwrap();
        if conflict {
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.code == "SCOPE_MUTATION" && d.message.contains("Item")),
                "{:?}",
                checked.diagnostics()
            );
        } else {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        }
    }
}
