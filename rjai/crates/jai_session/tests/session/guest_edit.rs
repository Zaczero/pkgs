use super::*;

#[test]
fn arrows_and_generated_declarations_bind_their_own_occurrences() {
    let scratch = Scratch::new();
    let path = scratch.file(
        "arrows.jai",
        r##"
apply :: (f: (s64) -> s64 #no_context) -> s64 #no_context { return f(7); }
#insert "prefix :: 43;";
left :: 7;
right :: 19;
compute :: () -> s64 #no_context {
    value := 100;
    from_lambda := apply((value) => value * 2);
    return #insert -> string {
        generated := #run -> s64 { return 7; };
        copy := generated;
        if copy == 7 return "value + from_lambda + left * 100 + right";
        return "0";
    };
}
#assert #run compute() == 833;
"##,
    );
    let checked = check_entry(&path, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn compiler_report_uses_an_issued_child_node_without_admitting_its_source() {
    let scratch = Scratch::new();
    let child = "main :: () {\n  token := 1;\n}\n";
    let target = scratch.file("child.jai", child);
    let parent = r##"#import "Compiler";
#run {
    w := compiler_create_workspace();
    set_build_options_dc(.{do_output=false}, w);
    compiler_begin_intercept(w);
    add_build_file("TARGET", w);
    site := #location();
    while true {
        m := compiler_wait_for_message();
        if !m || m.kind == .COMPLETE break;
        if m.kind != .TYPECHECKED continue;
        code := cast(*Message_Typechecked) m;
        for code.all {
            if it.expression.kind != .DECLARATION continue;
            d := cast(*Code_Declaration) it.expression;
            if d.name == "token" site = make_location(d);
        }
    }
    compiler_report("observed", site, .WARNING);
    ACTION
    compiler_report("stop", site);
}
"##;
    for action in [
        "",
        "site.character_number += 1;",
        "compiler_end_intercept(w);",
    ] {
        let path = scratch.file(
            "build.jai",
            &parent
                .replace("ACTION", action)
                .replace("\"TARGET\"", &jai_path_literal(&target)),
        );
        let checked = check_entry(&path, &stock_metaprogram_config()).unwrap();
        assert!(!checked.is_ok());
        let diagnostics = checked.diagnostics();
        assert_eq!(diagnostics.len(), 2, "{diagnostics:?}");
        let observed = diagnostics
            .iter()
            .find(|diag| diag.message == "observed")
            .unwrap();
        let error = diagnostics
            .iter()
            .find(|diag| diag.severity == jai_core::DiagSeverity::Error)
            .unwrap();
        let offset = child.find("token").unwrap();
        assert_eq!(observed.severity, jai_core::DiagSeverity::Warning);
        let (file, range) = observed.location.unwrap();
        assert_eq!(checked.source_path(file), Some(target.as_path()));
        assert_eq!(checked.source_bytes(file), Some(child.as_bytes()));
        assert_eq!(range, jai_base::TextRange::new(offset, offset));
        if action.is_empty() {
            assert_eq!(error.code, "COMPILER_REPORT");
            assert_eq!(error.message, "stop");
            assert_eq!(error.location, observed.location);
        } else {
            assert!(error.message.contains("active intercept"), "{error:?}");
            assert_eq!(
                checked.source_path(error.location.unwrap().0),
                Some(path.as_path())
            );
        }
    }
}

#[test]
fn successive_runs_share_the_editable_nodes_of_one_code_revision() {
    let scratch = Scratch::new();
    let path = scratch.file(
        "shared-nodes.jai",
        r#"
#import "Compiler";
call :: #code foo(7);
mark :: (c: Code, prior: int) -> int {
    root := cast(*Code_Procedure_Call) compiler_get_nodes(c);
    lit := cast(*Code_Literal) root.arguments_unsorted[0].expression;
    if lit._s64 != prior return -1;
    lit._s64 += 1;
    return lit._s64;
}
a :: #run mark(call, 7);
b :: #run mark(call, a);
#assert a == 8 && b == 9;
main :: () {}
"#,
    );
    let checked = check_entry(&path, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}
