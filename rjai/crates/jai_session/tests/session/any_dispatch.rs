//! Check runtime reachability at the certified program boundary. Merely running
//! the examples can't distinguish pruning from emitting the generic dispatcher.

use jai_semantic_model::Target;

use super::{Scratch, SessionConfig, stock_metaprogram_config};

const VISITOR: &str = r#"
integer_handler :: () -> s32 { return 1; }
text_handler :: () -> s32 { return 2; }
other_handler :: () -> s32 { return 4; }
visit :: (value: Any) -> s32 {
    info := value.type;
    if !info return 8;
    if info.type == {
        case .INTEGER;
            #through;
        case .BOOL;
            return integer_handler();
        case .STRING;
            return text_handler();
        case;
            return other_handler();
    }
    return 32;
}
"#;

fn emitted(source: &str, target: Target, stack_trace: bool) -> Vec<String> {
    let scratch = Scratch::new();
    let file = scratch.file("dispatch.jai", source);
    let config = SessionConfig {
        target,
        native_debug: true,
        stack_trace,
        ..stock_metaprogram_config()
    };
    let built = jai_session::build_native_program(&file, &config).unwrap();
    assert!(built.checked.is_ok(), "{:?}", built.checked.diagnostics());
    built
        .certified
        .graph()
        .functions()
        .filter_map(|(_, f)| f.debug_name.as_deref().map(str::to_owned))
        .collect()
}

#[test]
fn a_later_caller_adds_a_case_without_reaching_the_default() {
    let source = format!(
        "{VISITOR}{}",
        r#"
forward :: (args: ..Any) -> s32 { return visit(args[0]); }
later :: () -> s32 { return forward("late"); }
main :: () -> s32 { return visit(42) + later(); }
"#
    );
    for target in [Target::LinuxX64, Target::Wasm64] {
        let names = emitted(&source, target, false);
        let has = |name| names.iter().any(|n| n == name);
        assert!(
            has("integer_handler") && has("text_handler") && !has("other_handler"),
            "{names:?}"
        );
        // A stack trace publishes the procedure address, not just its name.
        let traced = emitted(&source, target, true);
        assert!(traced.iter().any(|n| n == "other_handler"), "{traced:?}");
    }
}

#[test]
fn mutable_and_escaped_inputs_keep_the_generic_dispatcher() {
    for caller in [
        r#"
change :: (args: []Any) { args[0].type = type_info(string); }
inspect :: (args: ..Any) -> s32 {
    first := visit(args[0]);
    change(args);
    return first + visit(args[0]);
}
main :: () -> s32 { return inspect(42); }"#,
        r#"
inspect :: (args: ..Any) -> s32 {
    copy := args;
    for *arg: copy arg.type = type_info(string);
    return visit(args[0]);
}
main :: () -> s32 { return inspect(42); }"#,
        r#"
change :: (args: []Any, item: Any) { args[0] = item; }
inspect :: (args: ..Any) -> s32 {
    copy := args;
    change(copy, "changed");
    return visit(args[0]);
}
main :: () -> s32 { return inspect(42); }"#,
        // The helper first sees only integers. The string case mutates
        // the borrowed pack and must invalidate both forwarding callers
        // once a deeper caller supplies the new tag.
        r#"
change :: (args: []Any) {
    if args[0].type.type == {
        case .STRING; args[0].type = type_info(int);
    }
}
relay :: (args: []Any) { change(args); }
inspect :: (args: ..Any) -> s32 { relay(args); return visit(args[0]); }
late :: () -> s32 { return inspect("late"); }
later :: () -> s32 { return late(); }
latest :: () -> s32 { return later(); }
main :: () -> s32 { return inspect(42) + latest(); }"#,
        r#"
main :: () -> s32 {
    a: Any;
    record: Type_Info;
    a.type = *record;
    first := visit(42) + visit(a);
    record.type = xx 123;
    return first + visit(a);
}"#,
        r#"
callback := visit;
main :: () -> s32 { return visit(42) + callback("test"); }"#,
    ] {
        let names = emitted(&format!("{VISITOR}{caller}"), Target::LinuxX64, false);
        assert!(
            names.iter().any(|n| n == "other_handler"),
            "{caller} {names:?}"
        );
    }
}

#[test]
fn a_shared_pack_forwards_writes_but_not_other_callers_tags() {
    let source = r#"
relay :: (args: []Any) { helper(args); }
inspect :: (args: ..Any) -> s32 {
    relay(args);
    return visit(args[0]);
}
main :: () -> s32 {
    dynamic: []Any;
    helper(dynamic);
    return inspect(42);
}"#;
    for (body, writes) in [
        ("n := args.count;", false),
        ("if args.count args.data[0].type = type_info(string);", true),
    ] {
        let program = format!("{VISITOR}helper :: (args: []Any) {{ {body} }}{source}");
        let names = emitted(&program, Target::Wasm64, false);
        assert!(names.iter().any(|n| n == "integer_handler"));
        assert_eq!(
            names.iter().any(|n| n == "text_handler"),
            writes,
            "{names:?}"
        );
    }
}

#[test]
fn a_late_unmatched_input_restores_the_implicit_fallthrough() {
    let visitor = r#"
fallback :: () -> s32 { return 7; }
visit :: (x: Any) -> s32 {
    if x.type.type == { case .INTEGER; return 3; }
    return fallback();
}
late :: () -> s32 { return visit("other"); }
"#;
    for (extra, fallback) in [("", false), (" + late()", true)] {
        let source = format!("{visitor}main :: () -> s32 {{ return visit(42){extra}; }}");
        let names = emitted(&source, Target::LinuxX64, false);
        assert_eq!(names.iter().any(|n| n == "fallback"), fallback, "{names:?}");
    }
}

#[test]
fn formatted_text_skips_recursive_formatters() {
    let source = r#"#import "Basic";
main :: () { who := "Sailor"; print("Hello, %!\n", who); }"#;
    let names = emitted(source, Target::Wasm64, false);
    assert!(names.iter().any(|n| n == "print_value"));
    assert!(
        !names.iter().any(|n| matches!(
            n.as_str(),
            "print_float_value" | "print_struct" | "print_array"
        )),
        "{names:?}"
    );
}

#[test]
fn a_later_iteration_can_change_the_tag() {
    let source = r#"
second :: () -> s32 { return 2; }
visit :: (value: Any) -> s32 {
    for 0..1 {
        if value.type.type == {
            case .STRING; return second();
            case .INTEGER; value.type = type_info(string);
        }
    }
    return 32;
}
main :: () -> s32 { return visit(42); }
"#;
    let names = emitted(source, Target::LinuxX64, false);
    assert!(names.iter().any(|n| n == "second"), "{names:?}");
}

#[test]
fn a_read_only_loop_keeps_the_pack_tags() {
    let source = format!(
        "{VISITOR}{}",
        r#"
visit_all :: (args: ..Any) -> s32 {
    sum: s32;
    for arg: args sum += visit(arg);
    return sum;
}
main :: () -> s32 { return visit_all(42, "message"); }
"#
    );
    let names = emitted(&source, Target::LinuxX64, false);
    let has = |name| names.iter().any(|n| n == name);
    assert!(
        has("integer_handler") && has("text_handler") && !has("other_handler"),
        "{names:?}"
    );
}
