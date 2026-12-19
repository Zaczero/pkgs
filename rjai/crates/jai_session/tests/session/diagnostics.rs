//! Check the diagnostic contract from source admission, not hand-built errors.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use jai_core::{DiagNoteKind, DiagSeverity};
use jai_session::{CheckResult, SessionConfig, check_entry};

struct Fixture(PathBuf, jai_session::Target);
impl Fixture {
    fn new() -> Self {
        Self::for_target(jai_session::Target::HOST)
    }

    fn for_target(target: jai_session::Target) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "jai-diagnostics-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path, target)
    }

    fn write(&self, name: &str, text: &str) {
        fs::write(self.0.join(name), text).unwrap();
    }

    fn check_with_preload(&self, source: &str) -> CheckResult {
        self.write("main.jai", source);
        check_entry(&self.0.join("main.jai"), &super::stock_metaprogram_config()).unwrap()
    }

    fn check(&self, source: &str) -> CheckResult {
        self.write("main.jai", source);
        check_entry(&self.0.join("main.jai"), &SessionConfig {
            module_dirs: vec![self.0.clone()],
            target: self.1,
            ..SessionConfig::default()
        })
        .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn unclosed_bodies_report_only_the_syntax_error() {
    let fixture = Fixture::new();
    for source in ["U :: union { a: int;", "main :: () {\n a := 1;\n b := a;"] {
        let checked = fixture.check(source);
        let [error] = checked.diagnostics() else {
            panic!("{checked:?}")
        };
        assert!(error.message.contains("missing `}`"), "{error:?}");
    }
}

#[test]
fn a_recovered_binding_reports_its_parser_error_without_executing_its_operands() {
    let fixture = Fixture::new();
    let broken = "f :: (x: int): int { return x; } main :: () #no_context { n := f(3); }";
    let checked = fixture.check(broken);
    let [error] = checked.diagnostics() else {
        panic!("{checked:?}")
    };
    assert!(error.message.contains("expected `->` instead of `:`"));
    assert_eq!(
        error.location.unwrap().1.start as usize,
        broken.find("): int").unwrap() + 1
    );
    assert!(
        fixture
            .check(&broken.replace("): int", ") -> int #no_context"))
            .is_ok()
    );

    // Observe real CTFE effects, not just missing-name diagnostics. The
    // independent root must still run, and restoring the binding runs both.
    let setup = r#"#import "Compiler";
report :: (message: string) -> int {
    compiler_report(message, #caller_location, .WARNING);
    return 123;
}"#;
    for (binding, message) in [
        (r#"a, b :: #run report("inside"), 1;"#, None),
        (
            r#"a, b :: #run report("inside"), 1 + .;"#,
            Some("expected a member"),
        ),
        (r#"a. :: #run report("inside");"#, Some("expected a member")),
        (
            "a, b :: #run report(\"inside\"), \u{200b};",
            Some("unexpected zero-width space"),
        ),
        (
            r#"using, only("bad\q") a :: #run report("inside");"#,
            Some("unsupported escape"),
        ),
    ] {
        let checked = fixture.check_with_preload(&format!(
            r#"{setup} {binding} #run report("outside"); main :: () {{ value := a; }}"#
        ));
        let [first, second] = checked.diagnostics() else {
            panic!("{binding}: {checked:?}")
        };
        if let Some(message) = message {
            assert_eq!(first.message, "outside", "{binding}: {checked:?}");
            assert!(
                second.message.starts_with(message),
                "{binding}: {checked:?}"
            );
        } else {
            assert_eq!(first.message, "inside");
            assert_eq!(second.message, "outside");
        }
    }

    // Inside a replay the same boundary applies again. An unused nested
    // procedure's bad token cannot prevent the outer procedure from running.
    for (body, runs) in [
        (
            r#"unused :: () { n := "bad\q"; } return report("inside");"#,
            true,
        ),
        (
            r#"a := #run report("inside"); n := "bad\q"; return a;"#,
            false,
        ),
    ] {
        let checked = fixture.check_with_preload(&format!(
            "{setup} probe :: () -> int {{ {body} }} #run probe(); main :: () {{}}"
        ));
        assert_eq!(
            checked.diagnostics().len(),
            if runs { 2 } else { 1 },
            "{checked:?}"
        );
        assert!(
            checked
                .diagnostics()
                .last()
                .unwrap()
                .message
                .starts_with("unsupported escape")
        );
        assert_eq!(
            checked.diagnostics()[0].message == "inside",
            runs,
            "{checked:?}"
        );
    }
}

#[test]
fn malformed_bodies_report_only_the_syntax_error() {
    let fixture = Fixture::new();
    for (source, message) in [
        ("U :: union { a: int;", "missing `}`"),
        ("main :: () {\n a := 1;\n b := a;", "missing `}`"),
        (
            "main :: () {\n // preface\n /* no end",
            "unterminated block comment",
        ),
        ("main :: () {\u{200b} x := 1; }", "U+200B"),
        ("main :: proc() {}", "remove `proc`"),
    ] {
        let checked = fixture.check(source);
        let [error] = checked.diagnostics() else {
            panic!("{checked:?}")
        };
        assert!(error.message.contains(message), "{error:?}");
    }
}

fn assert_help(fixture: &Fixture, source: &str, message: &str, help: &str) {
    let checked = fixture.check(source);
    let diagnostic = checked
        .diagnostics()
        .iter()
        .find(|diag| diag.message.contains(message))
        .unwrap_or_else(|| panic!("expected {message:?}: {checked:?}"));
    assert!(
        diagnostic
            .notes
            .iter()
            .any(|note| note.kind == DiagNoteKind::Help && note.message.contains(help)),
        "{diagnostic:?}"
    );
    let report = checked.diagnostic_report().unwrap();
    let group = report
        .groups()
        .iter()
        .find(|group| group.primary.diagnostic.message == diagnostic.message)
        .unwrap();
    assert!(
        group
            .related
            .iter()
            .any(|record| record.diagnostic.is_help && record.diagnostic.message.contains(help)),
        "{group:?}"
    );
}

#[test]
fn suggestions_follow_local_file_import_and_module_namespaces() {
    let fixture = Fixture::new();
    fixture.write(
        "Widgets.jai",
        "draw_widget :: () #no_context {}\n#scope_file\ndraw_widgte_private :: () #no_context {}",
    );
    assert_help(
        &fixture,
        "main :: () #no_context { length := 12; n := lenght; }",
        "undeclared name lenght",
        "did you mean `length`?",
    );
    assert_help(
        &fixture,
        "configure :: () #no_context {}\nmain :: () #no_context { configrue(); }",
        "undeclared name configrue",
        "did you mean `configure`?",
    );
    assert_help(
        &fixture,
        "Counter :: struct { total: int; }\nmain :: () #no_context { c: Counetr; }",
        "unknown type Counetr",
        "did you mean `Counter`?",
    );
    assert_help(
        &fixture,
        "#import \"Widgets\";\nmain :: () #no_context { draw_widgte(); }",
        "undeclared name draw_widgte",
        "did you mean `draw_widget`?",
    );
    assert_help(
        &fixture,
        "W :: #import \"Widgets\";\nmain :: () #no_context { W.draw_widgte(); }",
        "module member draw_widgte",
        "did you mean `draw_widget`?",
    );
    assert_help(
        &fixture,
        "#import \"Widgtes\";",
        "module `Widgtes` not found",
        "did you mean `#import \"Widgets\"`?",
    );
    assert_help(
        &fixture,
        "#import \"Widgets\";\nmain :: () #no_context { Widgets.draw_widgte(); }",
        "module member draw_widgte",
        "did you mean `draw_widget`?",
    );
    fixture.write("Basic.jai", "print :: (message: string) #no_context {}");
    assert_help(
        &fixture,
        "main :: () #no_context { print(\"hello\"); }",
        "undeclared name print",
        "add `#import \"Basic\";`",
    );
    assert_help(
        &fixture,
        "point :: () #no_context {}\nmain :: () #no_context { print(\"hello\"); }",
        "undeclared name print",
        "add `#import \"Basic\";`",
    );
    assert_help(
        &fixture,
        "point :: (s: string) #no_context {}\nmain :: () #no_context { print(\"hello\"); }",
        "undeclared name print",
        "add `#import \"Basic\";`",
    );
}

#[test]
fn authored_literal_value_suggestions_do_not_depend_on_header_demand() {
    let fixture = Fixture::new();
    let candidate = r#"count_row :: "many";"#;
    for warm in ["", "used: string = count_row;"] {
        let typo = format!("main :: () #no_context {{ {warm} result: int = count_roe; }}");
        let impossible = fixture.check(&format!("{candidate} {typo}"));
        let [error] = impossible.diagnostics() else {
            panic!("{impossible:?}");
        };
        assert_eq!(error.message, "undeclared name count_roe");
        assert!(error.notes.is_empty(), "{error:?}");

        let alternatives = format!("{candidate} count_rows := 4;");
        assert_help(
            &fixture,
            &format!("{alternatives} {typo}"),
            "undeclared name count_roe",
            "did you mean `count_rows`?",
        );
        let repaired = typo.replace("count_roe", "count_rows");
        let result = fixture.check(&format!("{alternatives} {repaired}"));
        assert!(result.is_ok(), "{result:?}");
    }
}

#[test]
fn a_path_import_alias_is_not_a_value_correction() {
    let fixture = Fixture::new();
    fixture.write("Widgets.jai", "amount :: 7;");
    for warm in ["", "used := Widget_Config.amount;"] {
        let result = fixture.check(&format!(
            r#"Widget_Config :: #import,file "Widgets.jai";
            main :: () #no_context {{ {warm} result := Widget_Conifg; }}"#,
        ));
        let [error] = result.diagnostics() else {
            panic!("{result:?}");
        };
        assert_eq!(error.message, "undeclared name Widget_Conifg");
        assert!(error.notes.is_empty(), "{error:?}");
    }
}

#[test]
fn a_correction_must_fit_the_use_without_demanding_the_candidate() {
    let fixture = Fixture::new();
    for (setup, body, message, suggestion) in [
        (
            "",
            "max_health := 10; x := MaxHealth;",
            "undeclared name MaxHealth",
            "max_health",
        ),
        ("", "x: flaot32;", "unknown type flaot32", "float32"),
        (
            "sine :: (x: float32) -> float32 {return x;}",
            r#"SNIe := "text"; n: (float32) -> float32 = snie;"#,
            "undeclared name snie",
            "sine",
        ),
        (
            "marker :: () #no_context #no_call {}",
            "markre();",
            "undeclared name markre",
            "marker",
        ),
        (
            "Ledger_Row :: 7; Ledger_Rows :: struct {}",
            "x: Ledger_Roe;",
            "unknown type Ledger_Roe",
            "Ledger_Rows",
        ),
        (
            "count_row :: () -> int #no_context { return 1; } count_rows :: 1;",
            "x: int = count_roe;",
            "undeclared name count_roe",
            "count_rows",
        ),
        (
            "combine :: (x, y: int) #no_context {} combined :: (x: int, y: int = 0) #no_context {}",
            "combin(3);",
            "undeclared name combin",
            "combined",
        ),
        (
            "rectify :: (x: int) #no_context {} rectified :: (x: string) #no_context {}",
            "rectifi(\"hello\");",
            "undeclared name rectifi",
            "rectified",
        ),
    ] {
        let source = format!("{setup} main :: () #no_context {{ {body} }}");
        assert_help(
            &fixture,
            &source,
            message,
            &format!("did you mean `{suggestion}`?"),
        );
        let corrected = body.replace(message.split_whitespace().last().unwrap(), suggestion);
        let result = fixture.check(&format!("{setup} main :: () #no_context {{ {corrected} }}"));
        assert!(result.is_ok(), "{result:?}");
    }
    for (body, name) in [
        ("tile := 1; time := 2; x := tine;", "tine"),
        ("progress := 1; progres(23);", "progres"),
        ("Headers := 1; x: Header;", "Header"),
        ("configure := 1; configrue();", "configrue"),
        ("x: i32;", "i32"),
        (
            "callback := (x:int) #no_context {}; callbak(1,2);",
            "callbak",
        ),
        (
            r#"callback := (x:int) #no_context {}; callbak("hello");"#,
            "callbak",
        ),
        (
            r#"callback :: (x:int) #no_context {} callbak("hello");"#,
            "callbak",
        ),
    ] {
        let result = fixture.check(&format!(
            "configure :: () #no_context {{}} main :: () #no_context {{ {body} }}"
        ));
        let [error] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert!(
            error.message.ends_with(name) && error.notes.is_empty(),
            "{error:?}"
        );
    }
}

#[test]
fn a_name_correction_respects_fixed_call_shapes_and_overload_ties() {
    let fixture = Fixture::new();
    let pair = "read_code :: (left: int) #no_context {} read_code :: (right: int) #no_context {}";
    for body in [
        format!("{pair} read_cod(7);"),
        format!("read_cod(7); {pair}"),
    ] {
        let result = fixture.check(&format!("main :: () #no_context {{ {body} }}"));
        let [error] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert_eq!(error.message, "undeclared name read_cod");
        assert!(error.notes.is_empty(), "{error:?}");
    }
    fixture.write(
        "Reader.jai",
        r#"read_code :: (left: int) #no_context {} #load "other.inc";"#,
    );
    fixture.write("other.inc", "read_code :: (right: int) #no_context {}");
    for (imports, call) in [
        ("", "read_code(7)"),
        (r#"R :: #import "Reader";"#, "R.read_cod(7)"),
        (r#"#import "Reader";"#, "read_cod(7)"),
    ] {
        let result = fixture.check(&format!("{imports} main :: () #no_context {{ {call}; }}"));
        let [error] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert!(
            error.message.contains("read_cod") && error.notes.is_empty(),
            "{error:?}"
        );
    }
    fixture.write(
        "other.inc",
        "read_code :: (right: int, n: int = 0) #no_context {}",
    );
    assert_help(
        &fixture,
        r#"R :: #import "Reader"; main :: () #no_context { R.read_cod(7); }"#,
        "module member read_cod",
        "did you mean `read_code`?",
    );
    assert!(
        fixture
            .check(r#"R :: #import "Reader"; main :: () #no_context { R.read_code(7); }"#)
            .is_ok()
    );
}

#[test]
fn overloaded_values_need_a_destination_before_suggesting_an_import() {
    let fixture = Fixture::new();
    fixture.write(
        "Trig.jai",
        "sine :: (x: float32) -> float32 {return x;} sine :: (x: float64) -> float64 {return x;}",
    );
    for (imports, help) in [
        ("", r#"add `#import "Trig";`"#),
        (r#"M :: #import "Trig";"#, "use `M.sine`"),
    ] {
        let inferred = fixture.check(&format!(
            "{imports} main :: () #no_context {{ n := sine; }}"
        ));
        let [error] = inferred.diagnostics() else {
            panic!("{inferred:?}")
        };
        assert_eq!(error.message, "undeclared name sine");
        assert!(error.notes.is_empty(), "{error:?}");
        assert_help(
            &fixture,
            &format!("{imports} main :: () #no_context {{ n: (float32) -> float32 = sine; }}"),
            "undeclared name sine",
            help,
        );
    }
    let fixed = fixture.check(
        r#"M :: #import "Trig"; main :: () #no_context { n: (float32) -> float32 = M.sine; }"#,
    );
    assert!(fixed.is_ok(), "{fixed:?}");
}

#[test]
fn qualifier_help_checks_the_visible_import_and_member() {
    let fixture = Fixture::new();
    fixture.write(
        "Widgets.jai",
        "cost :: 7;\nquote :: (x: int) #no_context {}\nquote :: (x: string) #no_context {}\nItem :: struct { amount: int; }\n#scope_module\nsecret :: 19;",
    );
    fixture.write("Unrelated.jai", "Widgets :: 4;");
    for (source, message, help) in [
        (
            r#"main :: () #no_context { W :: #import "Widgets"; n := Widgets.cost; }"#,
            "undeclared name Widgets",
            "use `W.cost`",
        ),
        (
            "W :: #import \"Widgets\"; main :: () #no_context { n := Widgets.cost; }",
            "undeclared name Widgets",
            "use `W.cost`",
        ),
        (
            "#import \"Widgets\"; main :: () #no_context { n := Widgtes.cost; }",
            "undeclared name Widgtes",
            "use `Widgets.cost`",
        ),
        (
            "main :: () #no_context { #import \"Widgets\"; n := Widgtes.cost; }",
            "undeclared name Widgtes",
            "use `Widgets.cost`",
        ),
        (
            "W :: #import \"Widgets\"; main :: () #no_context { n: Widgets.Item; }",
            "unknown type Widgets",
            "use `W.Item`",
        ),
        (
            r#"W :: #import "Widgets"; main :: () #no_context { Widgets.quote(1); }"#,
            "undeclared name Widgets",
            "use `W.quote`",
        ),
        (
            r#"Widget :: #import "Widgets"; main :: () #no_context { n := Widgetx.cost; }"#,
            "undeclared name Widgetx",
            "use `Widget.cost`",
        ),
        (
            r#"main :: () #no_context { Widgets := 10; { #import "Widgets"; n := Widgtes.cost; } }"#,
            "undeclared name Widgtes",
            "use `Widgets.cost`",
        ),
    ] {
        assert_help(&fixture, source, message, help);
        let checked = fixture.check(source);
        let error = checked
            .diagnostics()
            .iter()
            .find(|diag| diag.message == message)
            .unwrap();
        let range = error.location.unwrap().1;
        assert_eq!(
            &source[range.start as usize..range.end as usize],
            message.split_whitespace().last().unwrap()
        );
    }
    for source in [
        r#"main :: () #no_context { W :: #import "Widgets"; n := Widgets.secret; }"#,
        r#"main :: () #no_context { W :: #import "Widgets"; Q :: #import "Widgets"; n := Widgets.cost; }"#,
        r#"W :: #import "Widgets"; main :: () #no_context { Widgets.cost(); }"#,
        r#"W :: #import "Widgets"; main :: () #no_context { Widgets.quote(1,2); }"#,
        // Missing member; importing Unrelated cannot repair the qualifier.
        "W :: #import \"Widgets\"; main :: () #no_context { n := Widgets.missing; }",
        // A visible alias no longer denotes that module here.
        "W :: #import \"Widgets\"; main :: () #no_context { W := 4; n := Widgets.cost; }",
        // The typo cannot identify one of two aliases to the same module.
        "W :: #import \"Widgets\"; Q :: #import \"Widgets\"; main :: () #no_context { n := Widgets.cost; }",
        // Explicit aliases can access private declarations, but advice must not expose them.
        "W :: #import \"Widgets\"; main :: () #no_context { n := Widgets.secret; }",
        r#"W :: #import "Widgets"; main :: () #no_context { text: string = Widgets.cost; }"#,
        // A value is not a valid correction to an annotation.
        "W :: #import \"Widgets\"; main :: () #no_context { n: Widgets.cost; }",
        // Neither the module declaration nor its import was needed in this block.
        "main :: () #no_context { { #import \"Widgets\"; } n := Widgtes.cost; }",
    ] {
        let checked = fixture.check(source);
        let [error] = checked.diagnostics() else {
            panic!("{source}: {checked:?}")
        };
        assert!(
            error.message.starts_with("undeclared name ")
                || error.message.starts_with("unknown type "),
            "{source}: {error:?}"
        );
        assert!(error.notes.is_empty(), "{source}: {error:?}");
    }
    let private =
        fixture.check(r#"W :: #import "Widgets"; main :: () #no_context { n := W.secert; }"#);
    let [error] = private.diagnostics() else {
        panic!("{private:?}")
    };
    assert!(
        error.message.contains("unknown module member secert") && error.notes.is_empty(),
        "{error:?}"
    );
    let fixed = fixture.check(
        "W :: #import \"Widgets\"; main :: () #no_context { n: W.Item; x := W.cost; W.quote(1); }",
    );
    assert!(fixed.is_ok(), "{:?}", fixed.diagnostics());
}

#[test]
fn qualified_alias_help_uses_live_inline_and_explicit_file_imports() {
    let fixture = Fixture::new();
    fixture.write("answers.jai", "answer :: 42;");
    for import in [
        r#"Tools :: #import,string "answer :: 42;";"#,
        r#"Tools :: #import,file "answers.jai";"#,
    ] {
        for source in [
            format!("{import} main :: () #no_context {{ n := Tolos.answer; }}"),
            format!("main :: () #no_context {{ {import} n := Tolos.answer; }}"),
        ] {
            assert_help(
                &fixture,
                &source,
                "undeclared name Tolos",
                "use `Tools.answer`",
            );
            let fixed = fixture.check(&source.replace("Tolos", "Tools"));
            assert!(fixed.is_ok(), "{fixed:?}");
        }
    }
}

#[test]
fn qualified_alias_help_requires_a_unique_live_alias_and_public_member() {
    let fixture = Fixture::new();
    fixture.write("Tolos", "answer :: 42;");
    for source in [
        // A file operand is not an alternate spelling for its alias.
        r#"Answers :: #import,file "Tolos";
            main :: () #no_context { n := Tolos.answer; }"#,
        // Both admitted aliases are one edit away.
        r#"Tools :: #import,string "answer :: 42;";
            Tolosx :: #import,string "answer :: 7;";
            main :: () #no_context { n := Tolos.answer; }"#,
        // An unselected import does not introduce an alias.
        r#"#if false { Tools :: #import,string "answer :: 42;"; }
            main :: () #no_context { n := Tolos.answer; }"#,
        r##"Tools :: #import,string "#scope_module\nanswer :: 42;";
            main :: () #no_context { n := Tolos.answer; }"##,
    ] {
        let checked = fixture.check(source);
        let [error] = checked.diagnostics() else {
            panic!("{source}: {checked:?}");
        };
        assert_eq!(error.message, "undeclared name Tolos", "{source}");
        assert!(error.notes.is_empty(), "{source}: {error:?}");
    }
}

#[test]
fn aggregate_member_guidance_lists_only_small_member_sets() {
    let fixture = Fixture::new();
    let promotion = "Sample :: struct { label: int; } Middle :: struct { sample: Sample; }
        Wrap :: struct { m: Middle; using m.smaple; }
        main :: () #no_context { v: Wrap; }";
    assert_help(
        &fixture,
        promotion,
        "unknown struct field smaple",
        "did you mean `sample`?",
    );
    assert!(
        fixture
            .check(&promotion.replace("smaple", "sample"))
            .is_ok()
    );
    assert_help(
        &fixture,
        "Point :: struct { height, width: int; }\nmain :: (p: *Point) #no_context { n := p.heigth; }",
        "unknown struct field heigth",
        "did you mean `height`?",
    );
    assert_help(
        &fixture,
        "Point :: struct { height, width: int; }\nmain :: () #no_context { p: Point; n := p.xyz; }",
        "unknown struct field xyz",
        "available struct fields: `height`, `width`",
    );
    assert_help(
        &fixture,
        "Color :: enum { RED; GREEN; BLUE; }\nmain :: () #no_context { c: Color = .GEREN; }",
        "unknown enum member GEREN",
        "did you mean `GREEN`?",
    );
    assert_help(
        &fixture,
        "Color :: enum { RED; GREEN; BLUE; }\nmain :: () #no_context { c := Color.PINK; }",
        "unknown enum member PINK",
        "available enum members: `RED`, `GREEN`, `BLUE`",
    );
}

#[test]
fn member_selector_help_applies_only_to_a_supported_read() {
    let fixture = Fixture::new();
    for (statement, typo, correction) in [
        (
            "names: [] string; p := *names; n := p.length;",
            "length",
            Some("count"),
        ),
        (
            "names: [] string; p := *names; pp := *p; n := pp.length;",
            "length",
            None,
        ),
        (r#"s := "earth"; count: string = s.length;"#, "length", None),
        (
            r#"s := "earth"; count := s.length;"#,
            "length",
            Some("count"),
        ),
        ("data: [2] int; data.length = 1;", "length", None),
        ("xs: [4] int; n := xs.coutn;", "coutn", Some("count")),
        ("xs: [] int; n := xs.coutn;", "coutn", Some("count")),
        ("xs: [] int; n := xs.allocatd;", "allocatd", None),
        (
            "xs: [..] int; n := xs.allocatd;",
            "allocatd",
            Some("allocated"),
        ),
    ] {
        let mut source = format!("main :: () #no_context {{ {statement} }}");
        let checked = fixture.check(&source);
        let [diagnostic] = checked.diagnostics() else {
            panic!("{checked:?}")
        };
        assert_eq!(diagnostic.message, format!("unknown member {typo}"));
        let (_, range) = diagnostic.location.unwrap();
        let range = range.start as usize..range.end as usize;
        assert_eq!(&source[range.clone()], typo);
        let help = diagnostic
            .notes
            .iter()
            .find(|note| note.kind == DiagNoteKind::Help);
        if let Some(correction) = correction {
            let expected = if typo == "length" {
                "use `.count`".to_owned()
            } else {
                format!("did you mean `{correction}`?")
            };
            assert!(
                help.is_some_and(|note| note.message.starts_with(&expected)),
                "{diagnostic:?}"
            );
            source.replace_range(range, correction);
            let checked = fixture.check(&source);
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(help.is_none(), "{diagnostic:?}");
        }
    }
}

#[test]
fn initializer_spelling_reserves_storage_and_targets_the_label() {
    let fixture = Fixture::new();
    let fields = "Sample :: struct { label, count: int; }";
    let embedded = "Sample :: struct { label: int; }\nWrap :: struct { using sample: Sample; }";
    let ambiguous = "Sample :: struct { label: int; }\nPair :: struct { using left: Sample; using right: Sample; }";
    for (header, literal, token, correction) in [
        (
            fields,
            "Sample.{lable = 1, count = 2}",
            "lable",
            Some("label"),
        ),
        (fields, "Sample.{lable = 1, label = 2}", "lable", None),
        (embedded, "Wrap.{label = 1, smaple = .{}}", "smaple", None),
        (embedded, "Wrap.{sample.lable = 1}", "lable", None),
        (ambiguous, "Pair.{label = other + label}", "label", None),
    ] {
        let source = format!("{header}\nmain :: () #no_context {{ value := {literal}; }}");
        let checked = fixture.check(&source);
        let [diagnostic] = checked.diagnostics() else {
            panic!("{checked:?}")
        };
        let (_, range) = diagnostic.location.unwrap();
        let range = range.start as usize..range.end as usize;
        // The ambiguous initializer repeats `label` at the end of its RHS.
        assert_eq!(
            range.start,
            header.len() + 1 + source[header.len() + 1..].find(token).unwrap()
        );
        assert_eq!(&source[range.clone()], token);
        let help = diagnostic
            .notes
            .iter()
            .find(|note| note.message.contains("did you mean"));
        if let Some(correction) = correction {
            assert!(
                help.is_some_and(|note| note.message.contains(correction)),
                "{diagnostic:?}"
            );
            let mut fixed = source.clone();
            fixed.replace_range(range, correction);
            let checked = fixture.check(&fixed);
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(help.is_none(), "{diagnostic:?}");
        }
    }
}

#[test]
fn migration_and_cast_guidance_does_not_change_valid_binary_signs() {
    let fixture = Fixture::new();
    assert_help(
        &fixture,
        "main :: () #no_context { a := 1; a++; }",
        "no postfix `++` operator",
        "`a += 1`",
    );
    assert_help(
        &fixture,
        "main :: () #no_context { a := 1; a--; }",
        "no postfix `--` operator",
        "`a -= 1`",
    );
    assert_help(
        &fixture,
        "main :: () #no_context { ptr := *23; }",
        "cannot take the address",
        "postfix `x.*`",
    );
    assert_help(
        &fixture,
        "f :: (n: s32) #no_context { x: float32 = n; }",
        "cannot convert `s32` to `float32`",
        "`cast(float32) value`",
    );
    assert_help(
        &fixture,
        "f :: (n: s64) #no_context { x: u8 = n; }",
        "cannot convert `s64` to `u8`",
        "`cast(u8) value`",
    );
    let checked =
        fixture.check("main :: () #no_context { a := 1; b := 2; c := a - -b; d := a + +b; }");
    assert!(checked.is_ok(), "{checked:?}");
}

#[test]
fn no_call_is_a_nullary_definition_policy_not_a_signature_flag() {
    let fixture = Fixture::new();
    for (source, headline) in [
        ("f :: (x: int) #no_call {}", "cannot declare parameters"),
        (
            "f :: (args: ..int) #no_call {}",
            "cannot declare parameters",
        ),
        (
            "f :: () -> int #no_call { return 1; }",
            "cannot return a value",
        ),
        (
            "f :: () -> result: void #no_call {}",
            "cannot declare result slots",
        ),
        ("f :: () #no_call => 1;", "braced body"),
        ("F :: #type () #no_call;", "requires a procedure definition"),
        (
            "f :: (cb: () #no_call) {}",
            "requires a procedure definition",
        ),
        ("f :: inline () #no_call {}", "cannot inline"),
        (
            "f :: () #expand #no_call {}",
            "cannot combine #no_call with `#expand`",
        ),
        (
            "f :: () #no_call #foreign lib;",
            "cannot combine #no_call with `#foreign`",
        ),
        (
            "f :: () #no_call #intrinsic;",
            "cannot combine #no_call with `#intrinsic`",
        ),
        (
            "main :: () { f := (x: int) #no_call {}; }",
            "cannot declare parameters",
        ),
    ] {
        let checked = fixture.check(source);
        let error = checked
            .diagnostics()
            .iter()
            .find(|diag| diag.message.contains(headline) && diag.message.contains("#no_call"))
            .unwrap_or_else(|| panic!("{source}: {checked:?}"));
        let range = error.location.unwrap().1;
        assert_eq!(
            &source[range.start as usize..range.end as usize],
            "#no_call"
        );
    }
    let checked = fixture.check(
        "f :: () #no_call {} g :: () -> void #no_context #no_call {} h :: () #c_call #no_call {}",
    );
    assert!(checked.is_ok(), "{checked:?}");
}

#[test]
fn declaration_modifiers_do_not_disappear_from_anonymous_callables() {
    let fixture = Fixture::new();
    for (source, modifier) in [
        ("f :: (n: s64) #expand => n;", "#expand"),
        (
            "main :: () { f := (n: s64) -> s64 #modify { return false; } => n; }",
            "#modify",
        ),
        ("f :: () -> s32 #entry_point => 0;", "#entry_point"),
        ("f :: () -> s64 #program_export => 1;", "#program_export"),
        (
            "main :: () { #insert () -> string #expand { return \"\"; } }",
            "#expand",
        ),
        (
            "use_cb :: (cb: (s64) -> s64) -> s64 { return cb(1); } \
             main :: () { _ := false && type_of(#run use_cb((n: s64) -> s64 #expand => n)) == s64; }",
            "#expand",
        ),
    ] {
        let checked = fixture.check(source);
        let message = format!("`{modifier}` requires a declared procedure");
        let error = checked
            .diagnostics()
            .iter()
            .find(|diag| diag.message.contains(&message))
            .unwrap_or_else(|| panic!("{source}: {checked:?}"));
        let range = error.location.unwrap().1;
        assert_eq!(&source[range.start as usize..range.end as usize], modifier);
    }
}

#[test]
fn anonymous_callables_keep_abi_policy_and_body_modifiers() {
    let fixture = Fixture::new();
    let checked = fixture.check(
        r#"
expand_value :: (n: s32) -> s32 #expand { return n; }
main :: () {
    f: (s32) -> s32 #c_call = (n: s32) -> s32 #c_call => n;
    g := (n: s32) -> s32 #no_context #no_abc #no_aoc #no_debug => n;
    Policy :: type_of(() -> void #no_call {});
    x: s32 = #insert () -> string #no_context { return "2;"; };
    _ := f(g(expand_value(x)));
}
"#,
    );
    assert!(checked.is_ok(), "{checked:?}");
}

#[test]
fn a_known_callback_cannot_inline_a_no_call_definition() {
    let fixture = Fixture::new();
    for source in [
        "g :: () #no_call { #bytes .[0]; } main :: () { inline (g)(); }",
        "g :: () #no_call { #bytes .[0]; } main :: () { inline (g()); }",
        "main :: () { inline (() #no_call { #bytes .[0]; })(); }",
        "main :: () { x :: (() #no_call { #bytes .[0]; }); inline x(); }",
        "F :: #type (); f :: () #no_call { #bytes .[0]; } g : F : f; main :: () { inline g(); }",
        "g :: ($p: () -> void) { inline p(); } f :: () #no_call { #bytes .[0]; } main :: () { g(f); }",
    ] {
        let checked = fixture.check(source);
        let error = checked
            .diagnostics()
            .iter()
            .find(|diag| diag.message.contains("cannot inline a #no_call procedure"))
            .unwrap_or_else(|| panic!("{source}: {checked:?}"));
        let range = error.location.unwrap().1;
        assert!(
            source[range.start as usize..].starts_with("inline "),
            "{error:?}"
        );
    }
}

#[test]
fn explicit_constant_and_direct_call_cite_the_declaration() {
    let fixture = Fixture::new();
    for (source, headline, previous) in [
        (
            "main :: () #no_context { limit :: 4; limit = 5; }",
            "assignment to constant",
            "limit :: 4",
        ),
        (
            "limit :: 4;\nmain :: () #no_context { limit = 5; }",
            "assignment to constant",
            "limit :: 4",
        ),
        (
            "raw :: () #c_call #no_call {}\nmain :: () #no_context { inline raw(); }",
            "cannot inline a #no_call procedure",
            "raw :: ()",
        ),
        (
            "one :: (a: int) #no_context {}\nmain :: () #no_context { one(1, 2); }",
            "too many arguments",
            "one :: (a: int)",
        ),
        (
            "one :: (a: int) #no_context {}\nmain :: () #no_context { one(); }",
            "missing argument 1",
            "a: int",
        ),
    ] {
        let checked = fixture.check(source);
        let diag = checked
            .diagnostics()
            .iter()
            .find(|d| d.message.contains(headline))
            .unwrap_or_else(|| panic!("{checked:?}"));
        let (_, range) = diag.notes.iter().find_map(|note| note.location).unwrap();
        assert!(
            source[range.start as usize..range.end as usize].starts_with(previous),
            "{diag:?}"
        );
    }

    let declaration = "one :: (a: int) #no_context {}\n";
    fixture.write("unused.jai", "unrelated :: 1;\n");
    fixture.write("declaration.jai", declaration);
    let checked = fixture.check(
        "#load \"unused.jai\";\n#load \"declaration.jai\";\nmain :: () #no_context { one(); }",
    );
    assert_eq!(checked.counter(jai_core::Counter::FilesParsed), 3);
    let report = checked.diagnostic_report().unwrap();
    let group = report
        .groups()
        .iter()
        .find(|group| {
            group
                .primary
                .diagnostic
                .message
                .contains("missing argument 1")
        })
        .unwrap();
    assert_eq!(report.sources.len(), 2, "unrelated source is not indexed");
    let primary = report.sources.get(group.primary.source.unwrap()).unwrap();
    assert_eq!(Some(primary.file), group.primary.diagnostic.file());
    assert!(primary.path.ends_with("main.jai"));
    let note = group
        .related
        .iter()
        .find(|note| note.source.is_some())
        .unwrap();
    let cited = report.sources.get(note.source.unwrap()).unwrap();
    assert_eq!(Some(cited.file), note.diagnostic.file());
    assert!(cited.path.ends_with("declaration.jai"));
    assert_eq!(&*cited.bytes, declaration.as_bytes());

    let mut plain = Vec::new();
    checked.write_diagnostics_styled(&mut plain, false).unwrap();
    let plain = String::from_utf8(plain).unwrap();
    assert!(!plain.contains('\x1b'));
    assert!(plain.contains("declaration.jai:1,9"), "{plain}");
    let mut styled = Vec::new();
    checked.write_diagnostics_styled(&mut styled, true).unwrap();
    let styled = String::from_utf8(styled).unwrap();
    assert!(styled.contains("\x1b[31mError:"), "{styled}");
    assert!(styled.contains("\x1b[36mNote:\x1b[0m "), "{styled}");
    assert!(styled.contains("\x1b[34m1 |\x1b[0m "), "{styled}");
}

#[test]
fn nested_calls_keep_the_inner_diagnostic() {
    let fixture = Fixture::new();
    let source = r#"#import "Basic";
f :: (s: string) -> int { return s.count; }
main :: () { print("%\n", f(42)); }"#;
    let checked = fixture.check_with_preload(source);
    let error = &checked.diagnostics()[0];
    let span = error.location.unwrap().1;
    assert_eq!(&source[span.start as usize..span.end as usize], "42");
    assert!(error.message.contains("argument 1 cannot convert"));
    assert_eq!(error.notes.len(), 1);
    assert_eq!(error.notes[0].message, "parameter `s` declared here");
    let param = error.notes[0].location.unwrap().1;
    assert_eq!(
        &source[param.start as usize..param.end as usize],
        "s: string"
    );

    let source = r#"f :: (s: string) -> int #no_context { return s.count; }
f :: (s: bool) -> int #no_context { return 1; }
show :: (prefix: string, value: int) #no_context {}
show :: (prefix: int, value: float) #no_context {}
main :: () #no_context { show(value = f(s = 42), prefix = "test"); }"#;
    let checked = fixture.check(source);
    let error = &checked.diagnostics()[0];
    let span = error.location.unwrap().1;
    assert_eq!(&source[span.start as usize..span.end as usize], "f(s = 42)");
    assert_eq!(error.notes.len(), 2);
    for note in &error.notes {
        let declaration = note.location.unwrap().1;
        assert!(source[declaration.start as usize..].starts_with("f ::"));
        assert!(note.message.contains("argument `s` cannot convert"));
    }
}

#[test]
fn nested_calls_distinguish_invocation_from_result_conversion() {
    let fixture = Fixture::new();
    // The int overload checks f(42); the Code overload quotes it instead.
    let checked = fixture.check_with_preload(
        r#"#import "Basic";
f :: (s: string) -> int { return s.count; }
show :: (x: int) {}
show :: (x: Code) {}
main :: () { show(f(42)); }"#,
    );
    assert!(checked.is_ok(), "{checked:?}");

    // A valid invocation can still return the wrong type for every outer formal.
    let source = r#"f :: () -> int #no_context { return 42; }
show :: (value: string) #no_context {}
show :: (value: bool) #no_context {}
main :: () #no_context { show(value = f()); }"#;
    let checked = fixture.check(source);
    let error = &checked.diagnostics()[0];
    let span = error.location.unwrap().1;
    let site = &source[span.start as usize..span.end as usize];
    assert_eq!(site, "show(value = f())");
    assert_eq!(error.notes.len(), 2);
    for note in &error.notes {
        assert!(note.message.contains("argument `value` cannot convert"));
    }
}

#[test]
fn overload_failures_record_bounded_candidate_reasons_and_ambiguity() {
    let fixture = Fixture::new();
    let checked = fixture.check("pick :: (n: int) #no_context {}\npick :: (n: string, count: int) #no_context {}\nmain :: () #no_context { pick(\"bad\"); }");
    let diag = checked
        .diagnostics()
        .iter()
        .find(|d| d.message == "no overload accepts the arguments")
        .unwrap_or_else(|| panic!("{checked:?}"));
    assert_eq!(diag.notes.len(), 2);
    assert!(diag.notes.iter().all(|note| note.location.is_some()));
    assert!(
        diag.notes
            .iter()
            .any(|n| n.message.contains("argument 1 cannot convert"))
    );
    assert!(
        diag.notes
            .iter()
            .any(|n| n.message.contains("missing argument 2"))
    );
    let checked = fixture.check("pick :: (a: s32, b: s64) #no_context {}\npick :: (a: s64, b: s32) #no_context {}\nmain :: (n: s32) #no_context { pick(n, n); }");
    let diag = checked
        .diagnostics()
        .iter()
        .find(|d| d.message.contains("call is ambiguous"))
        .unwrap_or_else(|| panic!("{checked:?}"));
    assert_eq!(diag.notes.len(), 2);
    assert!(
        diag.notes
            .iter()
            .all(|n| n.location.is_some() && n.message.contains("`pick("))
    );
    let checked = fixture.check("f :: (a: s8) #no_context {}\nf :: (a: s16) #no_context {}\nf :: (a: s32) #no_context {}\nf :: (a: u32) #no_context {}\nf :: (a: string) #no_context {}\nmain :: () #no_context { f(true); }");
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("no overload")
                && d.notes.iter().filter(|n| n.location.is_some()).count() == 4
                && d.notes
                    .iter()
                    .any(|n| n.message == "1 more candidate omitted")),
        "{checked:?}"
    );
}

#[test]
fn definite_invalid_operations_are_rejected_only_in_checked_code() {
    let fixture = Fixture::new();
    for (body, message) in [
        (
            "a: [4]int; n := a[5];",
            "array index 5 is out of bounds for a fixed array of length 4",
        ),
        (
            "a: [4]int; BELOW :: -1; n := a[BELOW];",
            "array index -1 is out of bounds for a fixed array of length 4",
        ),
        (
            "x := n / (2 - 2);",
            "integer division by a compile-time constant zero",
        ),
        (
            "x := n % 0;",
            "integer modulo by a compile-time constant zero",
        ),
        (
            "x := n; x /= 0;",
            "integer division by a compile-time constant zero",
        ),
    ] {
        let checked = fixture.check(&format!("work :: (n: int) #no_context {{ {body} }}"));
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|diag| diag.message == message),
            "{checked:?}"
        );
    }
    let checked = fixture.check("work :: (n: int) #no_context { a: [4]int; x := a[n]; #if false { b := a[-1]; c := n / 0; } #if true {} else { d := n % 0; } }");
    assert!(checked.is_ok(), "{checked:?}");
}

#[test]
fn duplicate_definitions_and_cases_cite_the_first_occurrence() {
    let fixture = Fixture::new();
    for (source, message, original) in [
        (
            "P :: struct { x: int;\nx: s32; }\nmain :: () #no_context { p: P; }",
            "duplicate struct field",
            "x: int",
        ),
        (
            "E :: enum { RED;\nRED; }\nmain :: () #no_context { e: E; }",
            "duplicate enum member",
            "RED",
        ),
        (
            "choose :: (x: int) #no_context { if x == { case 1;\ncase 2 - 1; } }",
            "duplicate switch case value",
            "1",
        ),
    ] {
        let checked = fixture.check(source);
        let diag = checked
            .diagnostics()
            .iter()
            .find(|diag| diag.message.contains(message))
            .unwrap_or_else(|| panic!("{checked:?}"));
        let (file, first) = diag.notes[0].location.unwrap();
        let (primary_file, range) = diag.location.unwrap();
        assert_eq!(file, primary_file);
        assert!(first.start < range.start);
        assert!(source[first.start as usize..first.end as usize].starts_with(original));
    }
}

#[test]
fn complete_switch_reports_exact_missing_values_not_aliases() {
    let fixture = Fixture::new();
    let checked = fixture.check("Color :: enum { RED; GREEN; BLUE; }\nsee :: (c: Color) #no_context { if #complete c == { case .RED; } }");
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.severity == DiagSeverity::Error
                && d.message.ends_with("missing cases: .GREEN, .BLUE")),
        "{checked:?}"
    );
    let checked = fixture.check("Color :: enum { RED :: 1; ALSO_RED :: 1; BLUE :: 2; }\nsee :: (c: Color) #no_context { if #complete c == { case .RED; case .BLUE; } }");
    assert!(checked.is_ok(), "{checked:?}");
}

#[test]
fn independent_errors_in_a_loop_body_survive_a_later_wait() {
    // The particle initialization in Lava Fountain without the Math import.
    let source = "main :: () #no_context {
        particles: [120] struct { vx, vy: float; };
        for *p, i: particles {
            p.vx = 0.85 * sin(cast(float) (i * 37));
            p.vy = 1.0 + 0.25 * cos(cast(float) i);
        }
        later := #run 42;
    }";
    let result = Fixture::new().check(source);
    let [sine, cosine] = result.diagnostics() else {
        panic!("{result:?}")
    };
    assert_eq!(sine.message, "undeclared name sin");
    assert_eq!(cosine.message, "undeclared name cos");
    assert_eq!(result.diagnostic_report().unwrap().groups().len(), 2);
}

#[test]
fn failed_declarations_poison_dependent_bindings_but_not_sibling_scopes() {
    let source = "main :: () #no_context {
        {
            broken := absent;
            dependent := broken.field;
            dependent();
            other: u8 = 256;
            derived := other + 1;
        }
        broken: u8 = -1;
    }";
    let result = Fixture::new().check(source);
    let [missing, too_large, negative] = result.diagnostics() else {
        panic!("{result:?}")
    };
    assert_eq!(missing.message, "undeclared name absent");
    assert!(
        too_large
            .message
            .contains("`256` is outside the range of `u8`")
    );
    assert!(
        negative
            .message
            .contains("`-1` is outside the range of `u8`")
    );
}

#[test]
fn failed_forward_constant_costs_one_error_regardless_of_reader_count() {
    let readers: String = (0..16).map(|i| format!("x{i} := BAD;\n")).collect();
    for (definitions, message) in [
        ("BAD :: absent;", "undeclared name absent"),
        (
            "BAD :: OTHER; OTHER :: BAD;",
            "cyclic local constant initializer",
        ),
    ] {
        let result = Fixture::new().check(&format!(
            "main :: () #no_context {{ {readers} {definitions} last := unrelated; }}"
        ));
        let [initializer, later] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert!(initializer.message.starts_with(message), "{initializer:?}");
        assert_eq!(later.message, "undeclared name unrelated");
        assert!(
            !result
                .diagnostics()
                .iter()
                .flat_map(|d| &d.notes)
                .any(|n| n.message.contains("limit of 16 errors"))
        );
    }
}

#[test]
fn ancestor_initializer_and_replayed_child_keep_their_own_errors() {
    // Each successful ancestor demand rewinds the child to its first statement.
    // Rechecking that statement must not exhaust the budget before BAD is read.
    for count in [0, 16] {
        let reads: String = (0..count).map(|i| format!("x{i} := GOOD_{i};\n")).collect();
        let constants: String = (0..count).map(|i| format!("GOOD_{i} :: {i};\n")).collect();
        let result = Fixture::new().check(&format!(
            "main :: () #no_context {{ {{ a := absent; {reads} b := BAD; }} {constants} BAD :: other_missing; }}"
        ));
        let [child, ancestor] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert_eq!(child.message, "undeclared name absent");
        assert_eq!(ancestor.message, "undeclared name other_missing");
    }
}

#[test]
fn independent_errors_in_one_body_share_the_workspace_limit() {
    let body: String = (0..20).map(|i| format!("x{i} := missing_{i};\n")).collect();
    let result = Fixture::new().check(&format!(
        "main :: () #no_context {{ for 0..1 {{ {body} }} later := missing_later; }}"
    ));
    assert_eq!(result.diagnostics().len(), 16, "{result:?}");
    let last = result.diagnostics().last().unwrap();
    assert_eq!(last.message, "undeclared name missing_15");
    assert!(
        last.notes
            .iter()
            .any(|note| note.message.contains("limit of 16 errors"))
    );
}

#[test]
fn independent_error_storm_is_bounded() {
    let source: String = (0..40)
        .map(|i| format!("p{i} :: () #no_context {{ x := missing_{i}; }}\n"))
        .collect();
    let result = Fixture::new().check(&source);
    assert_eq!(
        result
            .diagnostics()
            .iter()
            .filter(|d| d.severity == DiagSeverity::Error)
            .count(),
        16
    );
}

#[test]
fn unclosed_body_reports_the_parser_cause_not_failed_lowering() {
    let checked = Fixture::new().check("main :: () {\n width := 7;\n");
    assert_eq!(checked.diagnostics().len(), 1, "{checked:?}");
    assert_eq!(checked.diagnostics()[0].code, "EXPECTED");
}

#[test]
fn late_context_addition_cites_the_use_that_fixed_the_layout() {
    let fixture = Fixture::new();
    fixture.write(
        "main.jai",
        r##"generate :: () -> string {
    if (cast(*Type_Info_Struct) type_info(#Context)).members.count == 1 {
        return "#add_context added: s64 = 99;";
    }
    return "#assert false;";
}
#insert #run generate();"##,
    );
    let checked = check_entry(
        &fixture.0.join("main.jai"),
        &super::stock_metaprogram_config(),
    )
    .unwrap();
    let [diag] = checked.diagnostics() else {
        panic!("{checked:?}")
    };
    assert_eq!(diag.code, "CONTEXT");
    assert_eq!(
        diag.message,
        "late #add_context: the Context layout is already fixed"
    );
    let (file, _) = diag.notes[0].location.unwrap();
    assert_ne!(file, diag.location.unwrap().0);
    assert!(
        diag.notes
            .iter()
            .any(|note| note.kind == DiagNoteKind::Help && note.message.contains("#add_context"))
    );
    let mut output = Vec::new();
    checked.write_diagnostics(&mut output).unwrap();
    let output = String::from_utf8(output).unwrap();
    assert!(
        output.contains("first_thread_context: Context;"),
        "{output}"
    );
    assert!(output.contains("#insert #run generate();"), "{output}");
}

#[test]
fn duplicate_context_member_is_not_a_late_addition() {
    let fixture = Fixture::new();
    fixture.write("Preload.jai", "Context_Base :: struct { base_code:s32; }\nContext :: struct { using #as base:Context_Base; }");
    let checked = fixture.check("#add_context base_code: s64 = 42;");
    let [diag] = checked.diagnostics() else {
        panic!("{checked:?}")
    };
    assert_eq!(diag.code, "CONTEXT");
    assert_eq!(diag.message, "duplicate Context member `base_code`");
    assert!(diag.notes.is_empty());
}

#[test]
fn sibling_assignment_cites_the_constants_own_source() {
    let fixture = Fixture::new();
    for declaration in ["k :: 42;", r#"#insert "k :: 42;";"#] {
        let source = format!(
            "read :: () {{ {declaration} left :: () {{}} right :: () {{ k = 13; }} right(); }} main :: () {{ read(); }}"
        );
        let result = fixture.check(&source);
        let diag = result
            .diagnostics()
            .iter()
            .find(|d| d.message.contains("assignment to constant"))
            .unwrap_or_else(|| panic!("{result:?}"));
        let (file, range) = diag.notes.iter().find_map(|note| note.location).unwrap();
        let text = result.source_bytes(file).unwrap();
        assert_eq!(&text[range.start as usize..range.end as usize], b"k :: 42;");
    }
}

#[test]
fn specialization_names_include_type_and_value_arguments() {
    let checked = Fixture::new().check("Buf :: struct(T: Type, N: int) { data: [N] T; } main :: () { a: Buf(int, 3); b: Buf(string, 4); a = b; }");
    let error = &checked.diagnostics()[0];
    for name in ["Buf(s64, 3)", "Buf(string, 4)"] {
        assert!(error.message.contains(name), "{error:?}");
        assert!(error.label.as_ref().unwrap().contains(name), "{error:?}");
    }
}

#[test]
fn specialization_demand_is_bounded_and_keeps_the_first_caller() {
    let fixture = Fixture::new();
    for body in ["go(n);", "#if n < 20 go(n+1);"] {
        let checked = fixture.check(&format!(
            "go :: ($n: int) {{ {body} }} main :: () {{ go(1); }}"
        ));
        assert!(checked.is_ok(), "{:?}", checked.diagnostics());
    }
    let source = "go :: ($n: int) { go(n+1); } main :: () { go(1); }";
    let checked = fixture.check(source);
    let error = &checked.diagnostics()[0];
    assert!(error.message.contains("specialization depth"), "{error:?}");
    assert_eq!(
        error.location.unwrap().1.start as usize,
        source.find("go(n").unwrap()
    );
    assert!(error.notes.len() <= 5 && error.notes.last().unwrap().message.contains("$n = 1`"));
}

#[test]
fn specialization_body_failures_show_the_demand_chain() {
    let checked = Fixture::new().check("read :: (x: $T) -> int { return x.count; } wrap :: (y: $U) -> int { return read(y); } main :: () { z: int; a := wrap(z); }");
    let notes = &checked.diagnostics()[0].notes;
    for (note, expected) in notes.iter().rev().take(2).zip(["$U = s64", "$T = s64"]) {
        assert!(
            note.location.is_some() && note.message.contains(expected),
            "{notes:?}"
        );
    }
    assert!(notes.len() >= 2);
    let checked = Fixture::new().check("Box :: struct(T: Type, N: int) { value: [N] T; } main :: () { b: Box(int, -1); n := b.value.count; }");
    assert!(
        checked.diagnostics()[0]
            .notes
            .iter()
            .any(|note| note.message.contains("Box(s64, -1)"))
    );
}

#[test]
fn specialization_insert_syntax_owns_the_failure() {
    let fixture = Fixture::new();
    for (body, expected) in [
        (r#"#insert "x := ;";"#, "expected an initializer after `:=`"),
        (r#"x := #insert "1 +";"#, "missing operand after `+`"),
    ] {
        let checked = fixture.check(&format!(
            "f :: (x: $T) {{ {body} }} main :: () {{ f(true); }}"
        ));
        let [error] = checked.diagnostics() else {
            panic!("{:?}", checked.diagnostics())
        };
        assert_eq!(error.message, expected, "{error:?}");
        assert!(
            error
                .notes
                .iter()
                .any(|note| note.message.contains("$T = bool"))
        );
    }
}

#[test]
fn specialization_macro_guidance_uses_caller_locals_and_folds_recursion() {
    let fixture = Fixture::new();
    let source = "tick :: () #expand { `ticks += 1; } main :: () { tick(); }";
    let checked = fixture.check(source);
    let error = &checked.diagnostics()[0];
    assert!(
        error.message.contains("caller")
            && !error
                .notes
                .iter()
                .any(|note| note.kind == DiagNoteKind::Help)
    );
    assert_help(
        &fixture,
        &source.replace("tick();", "tocks := 0; tick();"),
        "caller",
        "`tocks`",
    );
    let checked = fixture.check("go :: () #expand { go(); } main :: () { go(); }");
    let error = &checked.diagnostics()[0];
    assert!(
        error.notes.len() <= 2 && error.notes.last().unwrap().location.unwrap().1.start > 30,
        "{error:?}"
    );
}

#[test]
fn specialization_inference_identifies_argument_and_binder() {
    let fixture = Fixture::new();
    for (source, arg, pattern) in [
        (
            "head :: (xs: []$T) {} main :: () { head(true); }",
            "true",
            "[]$T",
        ),
        ("id :: (x: $T) {} main :: () { id(.FOO); }", ".FOO", "$T"),
    ] {
        let checked = fixture.check(source);
        let error = &checked.diagnostics()[0];
        assert_eq!(
            error.location.unwrap().1.start as usize,
            source.find(arg).unwrap()
        );
        assert!(error.message.contains(pattern), "{error:?}");
    }
    for (signature, reason) in [
        ("(v: V, body: Code) #expand", "third parameter"),
        ("(v: V, body: Code, flags: For_Flags)", "#expand"),
    ] {
        let checked = fixture.check_with_preload(&format!(
            "V :: struct {{}} for_expansion :: {signature} {{}} main :: () {{ v: V; for v {{}} }}"
        ));
        let error = &checked.diagnostics()[0];
        assert!(
            error
                .notes
                .iter()
                .any(|note| note.location.is_some() && note.message.contains(reason)),
            "{error:?}"
        );
    }
}

#[test]
fn specialization_bake_errors_point_at_the_argument_name() {
    let fixture = Fixture::new();
    for (param, directive, args, expected) in [
        ("n", "#bake_arguments", "m", "unknown argument `m`"),
        (
            "$n",
            "#bake_constants",
            "m",
            "unknown compile-time parameter `m`",
        ),
        (
            "n",
            "#bake_arguments",
            "n = 1, n",
            "argument `n` supplied twice",
        ),
    ] {
        let source = format!(
            "scale :: (x: int, {param}: int) -> int {{ return x*n; }} double :: {directive} scale({args} /* choice */ = 2); main :: () {{ y := double(1); }}"
        );
        let checked = fixture.check(&source);
        let error = &checked.diagnostics()[0];
        let span = error.location.unwrap().1;
        let end = source.find(" /* choice").unwrap();
        assert_eq!(error.message, expected, "{error:?}");
        assert_eq!((span.start as usize, span.end as usize), (end - 1, end));
    }
}

#[test]
fn specialization_overload_notes_identify_ties_and_rejections() {
    let fixture = Fixture::new();
    let checked = fixture.check("pick :: (x: *int) {} pick :: (x: *bool) {} pick :: (x: *string) {} pick :: (x: *float) {} pick :: (x: *u8) {} main :: () { pick(null); }");
    let error = &checked.diagnostics()[0];
    assert!(
        error.message.contains("5 overloads")
            && error.notes[4].message == "1 more overload omitted",
        "{error:?}"
    );
    let checked = fixture.check("f :: (n: int, x: int) {} f :: (n: bool, x: bool) {} g :: #bake_arguments f(n = 1); main :: () { g(1); }");
    let error = &checked.diagnostics()[0];
    assert_eq!(
        error.notes.iter().filter(|n| n.location.is_some()).count(),
        2,
        "{error:?}"
    );
    let checked = fixture.check_with_preload(
        "f :: (x: $T) #modify { return T == int; } {} f :: (x: bool) {} main :: () { f(\"x\"); }",
    );
    assert!(
        checked.diagnostics()[0]
            .notes
            .iter()
            .any(|note| note.message.contains("$T = string"))
    );
}

#[test]
fn specialization_ambiguity_names_both_embedded_paths() {
    for (mode, body, paths) in [
        ("#as", "f(*d);", ["`a.base`", "`b.base`"]),
        ("using", "x := d.i;", ["`a.base.i`", "`b.base.i`"]),
    ] {
        let checked = Fixture::new().check(&format!("Base :: struct {{ i: int; }} Layer :: struct {{ {mode} base: Base; }} Derived :: struct {{ {mode} a: Layer; {mode} b: Layer; }} f :: (b: *Base) {{}} main :: () {{ d: Derived; {body} }}"));
        let error = &checked.diagnostics()[0];
        assert!(
            paths.iter().all(|path| error.message.contains(path)),
            "{error:?}"
        );
    }
}

#[test]
fn specialization_operator_diagnostics_include_relevant_declarations() {
    let fixture = Fixture::new();
    for (argument, count) in [("null", 2), ("true", 2)] {
        let checked = fixture.check(&format!("V :: struct {{ x: int; }} operator+ :: (v: V, n: *int) -> V {{ return v; }} operator+ :: (v: V, n: *bool) -> V {{ return v; }} main :: () {{ v: V; x := v + {argument}; }}"));
        let error = &checked.diagnostics()[0];
        assert!(
            error.message.contains("operator+")
                && error.notes.iter().filter(|n| n.location.is_some()).count() == count,
            "{error:?}"
        );
    }
}

#[test]
fn missing_module_reports_roots_but_load_reports_the_resolved_file() {
    let fixture = Fixture::new();
    let checked = fixture.check(r#"#import "Absent";"#);
    let diag = &checked.diagnostics()[0];
    assert!(diag.notes[0].message.contains(fixture.0.to_str().unwrap()));
    let directory = PathBuf::from("Absent").join("module.jai");
    assert!(diag.notes[1].message.contains(directory.to_str().unwrap()));
    let checked = fixture.check(r#"#load "α β.jai";"#);
    let diag = &checked.diagnostics()[0];
    assert!(
        diag.message
            .contains(fixture.0.join("α β.jai").to_str().unwrap())
    );
    assert!(diag.notes[0].message.contains("relative `#load`"));
}

#[test]
fn missing_path_import_names_the_directive_without_exposing_its_resolved_base() {
    let fixture = Fixture::new();
    fixture.write("leaf.jai", "VALUE :: 1;");
    fs::create_dir(fixture.0.join("package")).unwrap();
    fixture.write("package/module.jai", "VALUE :: 2;");
    for (form, good, missing, reason) in [
        ("file", "leaf.jai", "missing.jai", "file not found"),
        ("dir", "package", "missing", "`module.jai` not found"),
    ] {
        let source = |path| format!("M :: #import,{form} \"{path}\";");
        let checked = fixture.check(&source(missing));
        let [error] = checked.diagnostics() else {
            panic!("{checked:?}")
        };
        assert_eq!(error.code, "MISSING_SOURCE");
        assert!(error.location.is_some());
        assert_eq!(
            error.message,
            format!("cannot resolve `#import,{form}` for `{missing}`: {reason}")
        );
        assert_eq!(
            error.notes[0].message,
            format!("relative `#import,{form}` paths start in the directory of the source file")
        );
        assert!(fixture.check(&source(good)).is_ok());
    }
}

#[test]
fn bare_import_name_suggests_a_quoted_path() {
    let fixture = Fixture::new();
    assert_help(
        &fixture,
        "#import Basic;",
        "expected a quoted module name",
        r#"write `#import "Basic";`"#,
    );
    let checked = fixture.check("#load ;");
    assert!(
        checked.diagnostics()[0]
            .message
            .contains("quoted file path")
    );
}

#[test]
fn bad_module_arguments_point_at_the_first_invalid_operand() {
    let fixture = Fixture::new();
    fixture.write("Thing.jai", "#module_parameters(size: int);");
    for (args, bad, message) in [
        ("szie = 5", "szie", "unknown parameter"),
        ("size = 3, size = 5", "size", "supplied twice"),
        ("3, 5", "5", "at most 1 argument"),
    ] {
        let source = format!(r#"#import "Thing"({args});"#);
        let checked = fixture.check(&source);
        let diag = &checked.diagnostics()[0];
        assert_eq!(diag.code, "MODULE_ARGUMENT");
        assert!(diag.message.contains(message), "{diag:?}");
        let span = diag.location.unwrap().1;
        assert_eq!(span.start as usize, source.rfind(bad).unwrap());
        assert_eq!(span.len(), bad.len());
    }
}

#[test]
fn failing_module_points_back_through_imports_to_program() {
    let fixture = Fixture::new();
    fixture.write("Outer.jai", r#"#import "Inner";"#);
    fixture.write("Inner.jai", "#assert false;");
    let checked = fixture.check(r#"#import "Outer";"#);
    let diag = &checked.diagnostics()[0];
    let sites: Vec<_> = diag
        .notes
        .iter()
        .filter(|note| note.message.starts_with("imported here"))
        .map(|note| note.location.unwrap().0)
        .collect();
    assert_eq!(sites.len(), 2, "{diag:?}");
    assert_ne!(sites[0], sites[1]);
}

#[test]
fn required_results_apply_to_the_consumed_prefix() {
    let fixture = Fixture::new();
    for (body, fails) in [
        ("n := read();", true),
        ("f := read; n, ok := f();", true),
        ("n, _, _ := read();", false),
        ("#discard read();", false),
        ("n := #run read();", true),
        ("n, _ := #run read();", true),
        ("n, _, _ := #run read();", false),
        ("#discard #run read();", false),
        ("_ := false && type_of(#run read()) == int;", false),
        ("_ := false && type_of((#run read()) + 1) == int;", true),
    ] {
        let result = fixture.check(&format!("read :: () -> int, bool, int #must #no_context {{ return 1, true, 3; }} main :: () #no_context {{ {body} }}"));
        if fails {
            assert!(
                result
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains("result 3 is marked")),
                "{result:?}"
            );
        } else {
            assert!(result.diagnostics().is_empty(), "{result:?}");
        }
    }
}

#[test]
fn required_results_precede_execution_even_for_unread_file_bindings() {
    let fixture = Fixture::new();
    let preamble = "read :: () -> int, bool #must #no_context { return 7, true; }";
    for tail in [
        "#run read();",
        "n :: #run read();",
        "n :: (#run read()) + 1;",
    ] {
        let result = fixture.check(&format!("{preamble} {tail}"));
        assert!(
            result
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("marked") && d.message.contains("#must")),
            "{tail}: {:?}",
            result.diagnostics()
        );
        assert_eq!(result.counter(jai_core::Counter::ComptimeRuns), 0, "{tail}");
    }
    for tail in ["_, _ :: #run read();", "#discard #run read();"] {
        let result = fixture.check(&format!("{preamble} {tail}"));
        assert!(result.is_ok(), "{tail}: {:?}", result.diagnostics());
        assert_eq!(result.counter(jai_core::Counter::ComptimeRuns), 1, "{tail}");
    }
    for tail in ["#run notify();", "#run { notify(); }"] {
        let result = fixture.check(&format!("notify :: () #must #no_context {{}} {tail}"));
        assert!(
            result
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("marked #must")),
            "{tail}: {:?}",
            result.diagnostics()
        );
        assert_eq!(result.counter(jai_core::Counter::ComptimeRuns), 0, "{tail}");
    }
}

#[test]
fn file_discard_admits_only_an_explicit_run_operand() {
    let fixture = Fixture::new();
    let preamble = "read :: (x: int = 0) -> int, bool #no_context { return x, true; }";
    for tail in ["#discard #run read();", "#discard (#run read());"] {
        let result = fixture.check(&format!("{preamble} {tail}"));
        assert!(result.is_ok(), "{tail}: {:?}", result.diagnostics());
        assert_eq!(result.counter(jai_core::Counter::ComptimeRuns), 1, "{tail}");
    }
    for (tail, message) in [
        ("#discard read();", "cannot call a procedure at file scope"),
        (
            "#discard read(#run 1);",
            "cannot call a procedure at file scope",
        ),
        (
            "#discard (#run 1) + 1;",
            "expected a declaration or directive at file scope",
        ),
    ] {
        let result = fixture.check(&format!("{preamble} {tail}"));
        assert!(
            result
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(message)),
            "{tail}: {:?}",
            result.diagnostics(),
        );
        assert_eq!(result.counter(jai_core::Counter::ComptimeRuns), 0, "{tail}");
    }
}

#[test]
fn missing_return_at_a_reachable_closing_brace() {
    let fixture = Fixture::new();
    for (tail, fails) in [
        ("", true),
        ("if ok return 2;", true),
        ("if ok return 2; else return 1;", false),
        ("while true {}", false),
        ("if true return 2;", false),
    ] {
        let result = fixture.check(&format!(
            "read :: (ok: bool) -> int #no_context {{ {tail} }}"
        ));
        if fails {
            assert!(
                result
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains("can reach the end without returning")),
                "{result:?}"
            );
        } else {
            assert!(result.diagnostics().is_empty(), "{result:?}");
        }
    }
}

#[test]
fn invalid_operations_select_the_offending_operand_or_token() {
    let fixture = Fixture::new();
    for (body, token, message) in [
        ("x:=1; p:=&x;", "&", "prefix `&`"),
        ("x:=1 === 2;", "===", "unexpected `===`"),
        ("case 1;", "case", "`case` outside"),
        (
            "a:[2]int; x:=a[0..1];",
            "0..1",
            "array index must be an integer",
        ),
        (
            "s:string; x:=s[0..1];",
            "0..1",
            "string index must be an integer",
        ),
        ("s:string; x:=s[\"a\"];", "\"a\"", "found `string`"),
        ("n:=1; n();", "n", "found `s64`"),
        ("n:=1; x:=n.*;", "n", "dereference `s64`"),
    ] {
        let source = format!("main :: () #no_context {{ {body} }}");
        let result = fixture.check(&source);
        let [diag] = result.diagnostics() else {
            panic!("{result:?}")
        };
        let (_, span) = diag.location.unwrap();
        assert_eq!(
            &source[span.start as usize..span.end as usize],
            token,
            "{diag:?}"
        );
        assert!(diag.message.contains(message), "{diag:?}");
    }
    assert_help(
        &fixture,
        "main :: () #no_context { n:=1; n++; }",
        "postfix",
        "`n += 1`",
    );
}

#[test]
fn literal_errors_select_labels_and_excess_values() {
    let fixture = Fixture::new();
    for (body, token, message) in [
        (
            "p := P.{weight /* comment */ =\n 1};",
            "weight",
            "`P` has no field `weight`",
        ),
        (
            "p := P.{height=1,height=2};",
            "height",
            "`height` initialized twice",
        ),
        ("p := P.{1,2};", "2", "expected at most 1, found 2"),
        ("a:[2]int = .[1,2,3];", "3", "needs 2 elements, found 3"),
    ] {
        let source = format!("P :: struct {{ height:int; }} main :: () #no_context {{ {body} }}");
        let result = fixture.check(&source);
        let [diag] = result.diagnostics() else {
            panic!("{result:?}")
        };
        let (_, span) = diag.location.unwrap();
        assert_eq!(
            span.start as usize,
            source.rfind(token).unwrap(),
            "{diag:?}"
        );
        assert_eq!(&source[span.start as usize..span.end as usize], token);
        assert!(diag.message.contains(message), "{diag:?}");
    }
}

#[test]
fn scalar_failures_name_the_limit_not_the_fold_error() {
    let fixture = Fixture::new();
    for (source, message) in [
        (
            "main :: () #no_context { x := 1 << -1; }",
            "shift count `-1` cannot be negative",
        ),
        (
            "main :: () #no_context { x := 340282366920938463463374607431768211456; }",
            "128-bit magnitude limit",
        ),
        (
            "F :: enum_flags u8 { A; B; C; D; E; F; G; H; I; }",
            "`I` does not fit `u8`",
        ),
    ] {
        let result = fixture.check(source);
        assert!(
            result
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(message)),
            "{result:?}"
        );
    }
}

#[test]
fn operator_failures_distinguish_pointer_difference_from_offsets() {
    let fixture = Fixture::new();
    let checked = fixture.check("main :: () #no_context { a:*int; b:*u8; n:=a-b; }");
    assert!(
        checked.diagnostics()[0]
            .message
            .contains("cannot subtract `*u8` from `*s64`")
    );
    let checked = fixture.check("main :: () #no_context { a:*int; n:=a+1.5; }");
    assert!(checked.diagnostics()[0].message.contains("pointer offset"));
    let checked = fixture.check("P :: struct { x:int; } main :: () #no_context { p:P; x:=p+p; }");
    assert!(
        checked.diagnostics()[0]
            .label
            .as_ref()
            .unwrap()
            .contains("`+` cannot combine `P` and `P`")
    );
}

#[test]
fn conflicting_names_identify_both_sources() {
    let fixture = Fixture::new();
    let checked = fixture.check("f :: (x:int,x:string) #no_context {}");
    let diag = &checked.diagnostics()[0];
    assert_eq!(diag.message, "duplicate parameter `x`");
    assert_eq!(diag.location.unwrap().1.start, 12);
    assert_eq!(diag.notes[0].location.unwrap().1.start, 6);
    let checked = fixture.check("X :: 1; X :: 2; main :: () #no_context { y:=X; }");
    assert_eq!(checked.diagnostics()[0].notes.len(), 2);
    assert_help(
        &fixture,
        "P :: struct {x:int;} main :: () #no_context { a,b:P; using a; using b; y:=x; }",
        "ambiguous promoted field `x`",
        "`a.x` or `b.x`",
    );
}

#[test]
fn numeric_fit_and_cast_errors_retain_source_and_destination() {
    let fixture = Fixture::new();
    for (body, expected) in [
        ("n:u8 = 256;", "`256` is outside the range of `u8` (0..255)"),
        ("n:u8 = -1;", "`-1` is outside the range of `u8` (0..255)"),
        (
            "n:=cast(s8) 128;",
            "`128` is outside the range of `s8` (-128..127)",
        ),
        ("n:int = xx \"x\";", "invalid cast from `string` to `s64`"),
        ("f(256);", "`256` is outside the range of `u8` (0..255)"),
    ] {
        let result = fixture.check(&format!(
            "f :: (n:u8) #no_context {{}} main :: () #no_context {{ {body} }}"
        ));
        assert!(
            result
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(expected)),
            "{result:?}"
        );
    }
    assert_help(
        &fixture,
        "main :: (s:string) #no_context { x:*u8=s; }",
        "cannot convert `string` to `*u8`",
        "temporary NUL-terminated string",
    );
}

#[test]
fn expected_types_cite_parameter_result_and_storage() {
    let fixture = Fixture::new();
    for (source, headline, previous) in [
        (
            "f :: (x:int,y:string) #no_context {} main :: () #no_context { f(y=3,x=1); }",
            "argument `y`",
            "y:string",
        ),
        (
            "f :: () -> int #no_context { return \"x\"; }",
            "cannot convert",
            "int",
        ),
        (
            "main :: () #no_context { x:int; x=\"x\"; }",
            "cannot convert",
            "x:int;",
        ),
    ] {
        let result = fixture.check(source);
        let [diag] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert!(diag.message.contains(headline), "{diag:?}");
        let (_, span) = diag.notes.iter().find_map(|note| note.location).unwrap();
        assert_eq!(
            &source[span.start as usize..span.end as usize],
            previous,
            "{diag:?}"
        );
    }
    for (args, label) in [("z=3", "z"), ("1,x=2", "x")] {
        let source =
            format!("f :: (x:int) #no_context {{}} main :: () #no_context {{ f({args}); }}");
        let result = fixture.check(&source);
        assert_eq!(
            result.diagnostics()[0].location.unwrap().1.start as usize,
            source.rfind(label).unwrap()
        );
    }
}

#[test]
fn only_the_selected_deprecated_overload_warns() {
    let fixture = Fixture::new();
    let result = fixture.check(
        r#"
old :: (x: int) #no_context #deprecated "use new" {}
old :: (x: string) #no_context {}
main :: () #no_context { old("ok"); old(1); }
"#,
    );
    let [warning] = result.diagnostics() else {
        panic!("{result:?}")
    };
    assert!(result.is_ok());
    assert_eq!(warning.severity, DiagSeverity::Warning);
    assert_eq!(warning.message, "`old` is deprecated: use new");
    assert!(warning.notes[0].location.is_some());
}

#[test]
fn namespace_diagnostics_distinguish_qualification_from_mutability() {
    let fixture = Fixture::new();
    fixture.write("Basic.jai", "print :: (message:string) #no_context {}");
    assert_help(
        &fixture,
        r#"B :: #import "Basic"; main :: () #no_context { print("hi"); }"#,
        "undeclared name",
        "use `B.print`",
    );
    for (assignment, target) in [("P.X=2", "P.X"), ("using P; X+=2", "X")] {
        let source =
            format!("X :: 1; P :: struct {{ X :: 1; }} main :: () #no_context {{ {assignment}; }}");
        let result = fixture.check(&source);
        let diag = &result.diagnostics()[0];
        assert_eq!(diag.message, format!("assignment to constant `{target}`"));
        let (file, range) = diag.notes[0].location.unwrap();
        assert_eq!(range.start as usize, source.rfind("X :: 1;").unwrap());
        assert_eq!(
            &result.source_bytes(file).unwrap()[range.start as usize..range.end as usize],
            b"X :: 1;"
        );
    }
}

#[test]
fn assignment_mismatch_cites_the_selected_storage() {
    let fixture = Fixture::new();
    let other = "X: s32 = 1;";
    fixture.write("Other.jai", other);
    for (import, ty) in [("", "s64"), (r#"#import "Other";"#, "s32")] {
        let source = format!(r#"main :: () #no_context {{ X := 2; {{ {import} X="no"; }} }}"#);
        let result = fixture.check(&source);
        let diag = &result.diagnostics()[0];
        assert_eq!(diag.message, format!("cannot convert `string` to `{ty}`"));
        let (file, range) = diag.notes[0].location.unwrap();
        let expected = if import.is_empty() {
            source.as_str()
        } else {
            other
        };
        assert_eq!(result.source_bytes(file).unwrap(), expected.as_bytes());
        assert_eq!(range.start as usize, expected.find('X').unwrap());
    }
    assert!(
        fixture
            .check(r#"main :: () #no_context { X := 2; { #import "Other"; X=3; } X=4; }"#)
            .is_ok()
    );
}

#[test]
fn import_hints_use_the_selected_roots_and_target() {
    let fixture = Fixture::new();
    fixture.write(
        "Widgets.jai",
        r#"#if OS == .WASM { wasm_widget :: () {} }
        #if OS == .LINUX && CPU == .X64 { x_widget :: () {} }
        draw_widget :: () #no_context {}
        #scope_module
        private_widget :: () #no_context {}"#,
    );
    assert_help(
        &fixture,
        "main :: () #no_context { draw_widget(); }",
        "undeclared",
        "add `#import \"Widgets\";`",
    );
    assert_help(
        &fixture,
        r#"W :: #import "Widgets"; main :: () #no_context { draw_widget(); }"#,
        "undeclared",
        "use `W.draw_widget`",
    );
    let absent = fixture.check("main :: () #no_context { private_widget(); }");
    assert!(absent.diagnostics()[0].notes.is_empty());
    let unavailable = fixture.check("main :: () #no_context { wasm_widget(); }");
    let note = &unavailable.diagnostics()[0].notes[0];
    assert!(
        note.message.contains("unavailable") && note.message.contains("#if OS == .WASM"),
        "{note:?}"
    );
    fixture.write("main.jai", "main :: () #no_context { x_widget(); }");
    let wasm = check_entry(&fixture.0.join("main.jai"), &SessionConfig {
        target: jai_session::Target::Wasm64,
        module_dirs: vec![fixture.0.clone()],
        ..SessionConfig::default()
    })
    .unwrap();
    assert!(
        wasm.diagnostics()[0].notes[0]
            .message
            .contains("unavailable on wasm64")
    );
}

#[test]
fn import_hints_find_continued_export_names_and_resolve_continued_guards() {
    let fixture = Fixture::for_target(jai_session::Target::LinuxX64);
    fixture.write(
        "Panels.jai",
        r#"draw\    _panel :: () #no_context {}
#scope_module
private\    _panel :: () #no_context {}"#,
    );
    assert_help(
        &fixture,
        "main :: () #no_context { draw_panel(); }",
        "undeclared",
        "add `#import \"Panels\";`",
    );
    assert_help(
        &fixture,
        r#"P :: #import "Panels"; main :: () #no_context { draw_panel(); }"#,
        "undeclared",
        "use `P.draw_panel`",
    );
    let absent = fixture.check("main :: () #no_context { private_panel(); }");
    assert!(absent.diagnostics()[0].notes.is_empty());

    fixture.write(
        "Guarded.jai",
        r#"#if O\ S == .WA\ SM { wasm_panel :: () #no_context {} }
#if O\ S == .LIN\ UX { linux_panel :: () #no_context {} }"#,
    );
    let unavailable = fixture.check("main :: () #no_context { wasm_panel(); }");
    let note = &unavailable.diagnostics()[0].notes[0];
    assert_eq!(note.kind, DiagNoteKind::Note);
    assert!(
        note.message.contains("is unavailable") && note.message.contains(r"#if O\ S == .WA\ SM"),
        "{note:?}"
    );
    assert_help(
        &fixture,
        "main :: () #no_context { linux_panel(); }",
        "undeclared",
        "add `#import \"Guarded\";`",
    );
}

#[test]
fn import_hints_distinguish_excluded_and_unknown_target_guards() {
    let fixture = Fixture::for_target(jai_session::Target::LinuxX64);
    fixture.write(
        "Display.jai",
        r#"
        #if OS == .MACOS { on_mac :: 1; } else { other_host :: 2; }
        #if OS == .LINUX || OS == .MACOS { either :: 3; }
        #if FEATURE || OS == .LINUX { visible :: 4; }
        #if FEATURE && OS == .MACOS { absent :: 5; }
        #if OS != .MISTYPED { guarded :: 6; }
        #if (FEATURE || OS == .LINUX) && CPU != .KRAMPU { compound :: 7; }
        #if (OS == .LINUX || OTHER) && FEATURE { grouped :: 8; }
        #if OS == .MACOS || enabled("&& OS == .LINUX") { opaque :: 9; }
        #if OS == .ARM64 { wrong_enum :: 10; }
    "#,
    );
    for (name, expected) in [
        ("on_mac", "unavailable"),
        ("other_host", "#import"),
        ("either", "#import"),
        ("visible", "#import"),
        ("absent", "unavailable"),
        ("guarded", "conditional"),
        ("compound", "#import"),
        ("grouped", "conditional"),
        ("opaque", "conditional"),
        ("wrong_enum", "conditional"),
    ] {
        let result = fixture.check(&format!("main :: () #no_context {{ x := {name}; }}"));
        let diag = &result.diagnostics()[0];
        assert!(
            diag.notes
                .iter()
                .any(|note| note.message.contains(expected)),
            "{name}: {diag:?}"
        );
    }
}

#[test]
fn file_statements_report_only_in_active_branches() {
    let fixture = Fixture::new();
    for (statement, token, explanation) in [
        ("if true { X :: 1; }", "if", "`#if`"),
        ("log(unknown);", "log", "`#run`"),
        ("log(#run 42);", "log", "`#run`"),
        ("log(#run missing());", "log", "`#run`"),
        ("DEBUG = true", "DEBUG", "`::`"),
        ("{ X :: 1; }", "{", "unexpected block"),
        ("return 0;", "return", "declaration or directive"),
        ("for 0..3 {}", "for", "declaration or directive"),
        ("while true {}", "while", "declaration or directive"),
        ("defer f();", "defer", "declaration or directive"),
    ] {
        let source = format!("#if false {{ {statement} }} else {{ {statement} }}");
        let checked = fixture.check(&source);
        let [error] = checked.diagnostics() else {
            panic!("{source}: {checked:?}")
        };
        assert!(error.message.contains(explanation), "{error:?}");
        let range = error.location.unwrap().1;
        assert_eq!(range.start as usize, source.rfind(statement).unwrap());
        assert_eq!(&source[range.start as usize..range.end as usize], token);
    }
}

#[test]
fn file_statements_allow_effect_carriers_and_body_insertions() {
    let fixture = Fixture::new();
    fixture.write("values.jai", "seed :: 1;");
    let checked = fixture.check(
        r#"
        ; @tag
        size := 1.5; @1.0..5.0
        (#import,file "values.jai");
        #if true { X :: #run seed; } else { bad(); }
        ((#assert X == 1));
        main :: () { #insert "x := X; x += 1;"; }
    "#,
    );
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn exact_import_hints_require_kind_and_positional_arity() {
    let fixture = Fixture::new();
    fixture.write(
        "First_Provider.jai",
        "shared_name :: 12; arity_probe :: (a: int, b: int) #no_context {}",
    );
    fixture.write(
        "Second_Provider.jai",
        "shared_name :: struct { a: int; } arity_probe :: (a: int) #no_context {}",
    );
    let result = fixture.check(
        "value_use :: () #no_context { x := shared_name; }
         type_use :: () #no_context { x: shared_name; }
         arity_use :: () #no_context { arity_probe(1); }
         main :: () #no_context { value_use(); type_use(); arity_use(); }",
    );
    for (diagnostic, provider) in [
        ("undeclared name shared_name", "First_Provider"),
        ("unknown type shared_name", "Second_Provider"),
        ("undeclared name arity_probe", "Second_Provider"),
    ] {
        let error = result
            .diagnostics()
            .iter()
            .find(|diag| diag.message == diagnostic)
            .unwrap();
        assert!(
            error
                .notes
                .iter()
                .any(|note| note.message.contains(&format!("#import \"{provider}\""))),
            "{error:?}"
        );
    }
    let result = fixture
        .check(r#"F :: #import "First_Provider"; main :: () #no_context { x: shared_name; }"#);
    assert!(
        result
            .diagnostics()
            .iter()
            .flat_map(|diag| &diag.notes)
            .all(|note| !note.message.contains("F.shared_name"))
    );
}

#[test]
fn failed_bare_import_does_not_recommend_adding_its_own_correction() {
    let fixture = Fixture::new();
    fixture.write("Widgets.jai", "widget_count :: 5;");
    let bare = fixture.check(r#"#import "Widgtes"; main :: () #no_context { x := widget_count; }"#);
    let missing_module = bare
        .diagnostics()
        .iter()
        .find(|diag| diag.code == "MISSING_SOURCE")
        .unwrap();
    assert!(missing_module.notes.iter().any(
        |note| note.kind == DiagNoteKind::Help && note.message.contains("#import \"Widgets\"")
    ));
    let missing_name = bare
        .diagnostics()
        .iter()
        .find(|diag| diag.message == "undeclared name widget_count")
        .unwrap();
    assert!(
        missing_name
            .notes
            .iter()
            .all(|note| !note.message.contains("#import \"Widgets\""))
    );
    assert_help(
        &fixture,
        r#"W :: #import "Widgtes"; main :: () #no_context { x := widget_count; }"#,
        "undeclared name widget_count",
        "add `#import \"Widgets\";`",
    );
}

#[test]
fn exact_import_hints_prefer_an_applicable_visible_qualifier() {
    let fixture = Fixture::new();
    fixture.write("First_Provider.jai", "route_count :: 5;");
    fixture.write("Second_Provider.jai", "route_count :: 6;");
    assert_help(
        &fixture,
        r#"L :: #import "Second_Provider"; main :: () #no_context { x := route_count; }"#,
        "undeclared name route_count",
        "use `L.route_count`",
    );
    assert_help(
        &fixture,
        r#"L :: #import "Second_Provider"; main :: () #no_context { L := 0; x := route_count; }"#,
        "undeclared name route_count",
        "add `#import \"First_Provider\";`",
    );
}

#[test]
fn import_help_uses_selected_instances_not_similarly_named_disk_sources() {
    let fixture = Fixture::new();
    fixture.write(
        "Feature.jai",
        "#module_parameters(enabled := true); #if enabled { feature_cost :: 3; }",
    );
    let source = |enabled| {
        format!(
            r#"F :: #import "Feature"(enabled = {enabled}); main :: () #no_context {{ x := Feature.feature_cost; }}"#
        )
    };
    assert_help(
        &fixture,
        &source(true),
        "undeclared name Feature",
        "use `F.feature_cost`",
    );
    let off = fixture.check(&source(false));
    let [error] = off.diagnostics() else {
        panic!("{off:?}")
    };
    assert!(
        error.message.contains("undeclared name Feature") && error.notes.is_empty(),
        "{error:?}"
    );

    fixture.write(
        "Self_Provider.jai",
        r#"Fixture_OS :: enum { WINDOWS; LINUX; }
    OS :: Fixture_OS.WINDOWS;
    #if OS == .LINUX { same_namespace_name :: 4; }
    read_unavailable :: () -> int #no_context { return same_namespace_name; }"#,
    );
    let result = fixture
        .check(r#"#import "Self_Provider"; main :: () #no_context { x := read_unavailable(); }"#);
    let error = result
        .diagnostics()
        .iter()
        .find(|e| e.message.contains("undeclared name same_namespace_name"))
        .unwrap();
    assert!(
        !error
            .notes
            .iter()
            .any(|note| note.kind == DiagNoteKind::Help),
        "{error:?}"
    );
    // Rejecting the first provider for this source must not end the search.
    fixture.write("Third_Provider.jai", "same_namespace_name :: 8;");
    assert_help(
        &fixture,
        r#"#import "Self_Provider"; main :: () #no_context { x := read_unavailable(); }"#,
        "undeclared name same_namespace_name",
        "add `#import \"Third_Provider\";`",
    );
}

fn assert_label<'a>(
    result: &'a CheckResult,
    label: &str,
    message: &str,
    correction: Option<&str>,
) -> &'a jai_core::Diag {
    let [diag] = result.diagnostics() else {
        panic!("{result:?}");
    };
    assert!(diag.message.starts_with(message), "{diag:?}");
    let (file, span) = diag.location.unwrap();
    let source = result.source_bytes(file).unwrap();
    assert_eq!(
        &source[span.start as usize..span.end as usize],
        label.as_bytes()
    );
    let mut help = diag.notes.iter().filter(|n| n.kind == DiagNoteKind::Help);
    assert_eq!(
        help.next().map(|n| n.message.clone()),
        correction.map(|name| format!("did you mean `{name}`?"))
    );
    assert!(help.next().is_none(), "{diag:?}");
    diag
}

#[test]
fn named_argument_help_reserves_other_actuals() {
    let fixture = Fixture::new();
    let source = |args: &str| {
        format!(
            "f :: (amount: int, amounts: int = 0) #no_context {{}} main :: () #no_context {{ f({args}); }}"
        )
    };
    for (args, correction) in [
        ("3, amout = 1", Some("amounts")),
        ("amout = 1, 3", Some("amounts")),
        ("amout = 1, amount = 3", Some("amounts")),
        ("amout = 1", Some("amount")), // one required slot
        ("amout = 1, amount = 3, amounts = 4", None), // no open slot
        ("amout = 1, 3, amount = 4", None), // duplicate after the first error
    ] {
        let result = fixture.check(&source(args));
        assert_label(&result, "amout", "unknown argument `amout`", correction);
        if let Some(name) = correction {
            let fixed = fixture.check(&source(&args.replace("amout", name)));
            assert!(fixed.is_ok(), "{fixed:?}");
        }
    }
    for (params, label) in [
        ("width: int, count: int = 0", "counnt"),
        ("height: int, width: int", "widht"),
        ("tile: int = 0, time: int = 0", "tine"),
    ] {
        let result = fixture.check(&format!(
            "f :: ({params}) #no_context {{}} main :: () #no_context {{ f({label} = 3); }}"
        ));
        assert_label(&result, label, "unknown argument", None);
    }
}

#[test]
fn named_spread_help_preserves_the_pack_and_fixed_bindings() {
    let fixture = Fixture::new();
    let source = |args: &str| {
        format!(
            r#"
pick :: (first: s32 = 0, values: ..s32) -> int {{ return first + values.count; }}
main :: () {{ values := s32.[4, 5]; out := pick({args}); }}
"#
        )
    };
    let fixed = fixture.check(&source("frist = 3"));
    assert_label(&fixed, "frist", "unknown argument `frist`", Some("first"));
    assert!(fixture.check(&source("first = 3")).is_ok());
    for (args, correction) in [
        ("valuse = ..values, first = 3", Some("values")),
        ("3, valuse = 4", Some("values")),
        ("1, 3, valuse = ..values", None), // pack already occupied
        ("valuse = ..values, first = ..values", None),
        ("valuse = ..values, values = 3", None), // named pack supplied later
        ("valuse = ..values, 3", None),          // renaming would move 3 out of first
    ] {
        let result = fixture.check(&source(args));
        assert_label(&result, "valuse", "unknown argument `valuse`", correction);
        if let Some(name) = correction {
            let fixed = fixture.check(&source(&args.replace("valuse", name)));
            assert!(fixed.is_ok(), "{fixed:?}");
        }
    }
}

#[test]
fn overload_label_error_does_not_guess_at_a_declaration() {
    let fixture = Fixture::new();
    let source = r#"
choose :: (value: string, rounds: int = 1) #no_context {}
choose :: (value: bool, round: int = 1) #no_context {}
main :: () #no_context { choose("yes", roud = 3); }
"#;
    let result = fixture.check(source);
    let [diag] = result.diagnostics() else {
        panic!("{result:?}");
    };
    assert_eq!(diag.message, "no overload accepts the arguments");
    assert!(diag.notes.iter().all(|n| n.kind != DiagNoteKind::Help));
    assert!(fixture.check(&source.replace("roud =", "rounds =")).is_ok());
}

#[test]
fn nested_argument_label_retains_its_declaration_and_source() {
    let fixture = Fixture::new();
    let measure = "measure :: (width: int) -> int { return width; }";
    let source = |arg: &str| {
        format!(
            r#"
{measure}
Probe :: #import,file "Probe.jai";
Measure :: #type (width: int) -> int;
outer :: (value: int) {{}}
outer :: (value: Measure) {{}}
main :: () {{ outer({arg}); }}
"#
        )
    };
    let probe =
        |label| format!("{measure}\nread :: () -> int #expand {{ return measure({label} = 3); }}");
    fixture.write("Probe.jai", &probe("widht"));
    for (arg, cross_file) in [
        ("measure(widht = 3)", false),
        ("#procedure_of_call measure(widht = 3)", false),
        ("Probe.read()", true),
    ] {
        let result = fixture.check(&source(arg));
        let diag = assert_label(&result, "widht", "unknown argument `widht`", Some("width"));
        let (file, _) = diag.location.unwrap();
        assert!(result.source_path(file).unwrap().ends_with(if cross_file {
            "Probe.jai"
        } else {
            "main.jai"
        }));
        let mut declarations = diag
            .notes
            .iter()
            .filter(|note| note.message.contains("declared here"));
        let note = declarations.next().unwrap();
        assert_eq!(note.message, "parameter `width` declared here");
        let (decl_file, span) = note.location.unwrap();
        assert_eq!(decl_file, file);
        let text = result.source_bytes(decl_file).unwrap();
        assert_eq!(&text[span.start as usize..span.end as usize], b"width: int");
        assert!(declarations.next().is_none(), "{diag:?}");
        if cross_file {
            assert!(diag.notes.iter().any(|note| note.message == "expanded here"
                && note.location.is_some_and(|(caller, _)| caller != file)));
            fixture.write("Probe.jai", &probe("width"));
        }
        let fixed = fixture.check(&source(&arg.replace("widht", "width")));
        assert!(fixed.is_ok(), "{fixed:?}");
    }
}

#[test]
fn bake_label_help_preserves_slots_and_the_bake_error_owner() {
    let fixture = Fixture::new();
    for (directive, binder, message) in [
        ("#bake_arguments", "", "unknown argument `amout`"),
        (
            "#bake_constants",
            "$",
            "unknown compile-time parameter `amout`",
        ),
    ] {
        let source = |args: &str| {
            format!(
                r#"
blend :: ({binder}amount: int, {binder}amounts: int = 0) -> int {{ return amount + amounts; }}
Use_Int :: #type () -> int; Use_Bool :: #type () -> bool;
invoke :: (cb: Use_Int) {{}} invoke :: (cb: Use_Bool) {{}}
main :: () {{ invoke({directive} blend({args})); }}
"#
            )
        };
        let result = fixture.check(&source("amout = 1, 3"));
        let diag = assert_label(&result, "amout", message, Some("amounts"));
        let mut located = diag.notes.iter().filter(|note| note.location.is_some());
        let note = located.next().unwrap();
        assert_eq!(note.message, "parameter `amounts` declared here");
        assert!(located.next().is_none(), "{diag:?}");
        let fixed = fixture.check(&source("amounts = 1, 3"));
        assert!(fixed.is_ok(), "{fixed:?}");
        let duplicate = fixture.check(&source("amout = 1, amount = 3, amount = 2"));
        assert_label(&duplicate, "amout", message, None);
    }
}

#[test]
fn module_label_help_uses_only_vacant_slots_in_the_import_group() {
    let fixture = Fixture::new();
    let source = |args| format!(r#"M :: #import,file "Settings.jai"()({args});"#);
    fixture.write(
        "Settings.jai",
        "#module_parameters(other := 0)(amount := 0, amounts := 0);",
    );
    let result = fixture.check(&source("amout = 1, 3"));
    assert_label(
        &result,
        "amout",
        "unknown parameter `amout`",
        Some("amounts"),
    );
    let fixed = fixture.check(&source("amounts = 1, 3"));
    assert!(fixed.is_ok(), "{fixed:?}");

    fixture.write("Settings.jai", "#module_parameters(other := 0)(amounts := 0);\n#if false { #module_parameters()(amount := 0); }");
    let result = fixture.check(&source("amout = 1"));
    assert_label(
        &result,
        "amout",
        "unknown parameter `amout`",
        Some("amounts"),
    );
    let fixed = fixture.check(&source("amounts = 1"));
    assert!(fixed.is_ok(), "{fixed:?}");
    let occupied = fixture.check(&source("amoun = 1, amounts = 3"));
    assert_label(&occupied, "amoun", "unknown parameter `amoun`", None);
    let conditional = fixture.check(&source("amout = 1, amount = 3"));
    assert_label(&conditional, "amout", "unknown parameter `amout`", None);
}

#[test]
fn return_label_help_reserves_positional_and_later_named_results() {
    let fixture = Fixture::new();
    let source = |values: &str| {
        format!("pair :: () -> (value: int, step: int) #no_context {{ return {values}; }}")
    };
    for (values, typo, fix) in [
        ("vlaue = 1, step = 2", "vlaue", Some("value")),
        ("1, setp = 2", "setp", Some("step")),
        ("1, vlaue = 2", "vlaue", None),
        ("vlaue = 1, value = 2", "vlaue", None),
        ("vlaue = 1, 2", "vlaue", None),
    ] {
        let result = fixture.check(&source(values));
        assert_label(&result, typo, "unknown result label", fix);
        if let Some(fix) = fix {
            let fixed = fixture.check(&source(&values.replace(typo, fix)));
            assert!(fixed.is_ok(), "{fixed:?}");
        }
    }
}

#[test]
fn local_run_reports_filtered_runtime_names_only_after_lookup_misses() {
    let fixture = Fixture::new();
    for (body, expected) in [
        (
            "c := 1; n := #run c;",
            "runtime local `c` is not available in `#run`",
        ),
        (
            "r := Rule.{payload=1}; n := #run r.payload;",
            "runtime local `r` is not available in `#run`",
        ),
        (
            "r := Rule.{}; n := #run r.leaf.payload;",
            "runtime local `r` is not available in `#run`",
        ),
        (
            "r := Rule.{}; #run { r.leaf.payload = 1; }",
            "runtime local `r` is not available in `#run`",
        ),
        ("r := Rule.{}; #run { n: r.leaf; }", "unknown type r"),
        (
            "r := Rule.{}; #run { n: r.leaf.payload; }",
            "unknown type r",
        ),
        (
            "using r := Rule.{payload=1}; n := #run payload;",
            "runtime local `payload` is not available in `#run`",
        ),
        ("n := #run c; c := 1;", "undeclared name c"),
        ("{ c := 1; } n := #run c;", "undeclared name c"),
        ("#run { c := 1; } n := c;", "undeclared name c"),
    ] {
        let result = fixture.check(&format!(
            "Leaf :: struct {{ payload: int; }} \
             Rule :: struct {{ payload: int; leaf: Leaf; }} \
             main :: () {{ {body} }}"
        ));
        let [error] = result.diagnostics() else {
            panic!("{body}: {result:?}");
        };
        assert_eq!(error.message, expected, "{body}");
        assert!(error.notes.is_empty(), "{error:?}");
    }

    let result = fixture.check(
        r#"
Leaf :: struct { payload: int; }
Rule :: struct { leaf: Leaf; }
main :: () {
    c :: 7;
    { c := 1; #run { #assert c == 7; } }
    x: s16 = 1;
    r := Rule.{};
    #run {
        #assert !#exists(x);
        #assert type_of(x) == s16;
        #assert type_of(r.leaf.payload) == int;
    }
}
"#,
    );
    assert!(result.is_ok(), "{result:?}");

    let result =
        fixture.check("read :: () #expand { n := #run c; } main :: () { c := 1; read(); }");
    let [error] = result.diagnostics() else {
        panic!("{result:?}");
    };
    assert_eq!(error.message, "undeclared name c");
}

#[test]
fn a_receiver_repair_requires_a_visible_field_and_unique_name() {
    let fixture = Fixture::new();
    fixture.write("tile.jai", "total :: 11;");
    let source = |body: &str| {
        format!("Counter :: struct {{ total: int; }} main :: () #no_context {{ {body} }}")
    };
    assert_help(
        &fixture,
        &source("counter := Counter.{}; n := coutner.total;"),
        "undeclared name coutner",
        "did you mean `counter`?",
    );
    assert!(
        fixture
            .check(&source("counter := Counter.{}; n := counter.total;"))
            .is_ok()
    );
    for body in [
        "counter := Counter.{}; n := coutner.missing;",
        "counter := Counter.{}; coutner.total();",
        "tile := Counter.{}; time := Counter.{}; n := tine.total;",
        r#"#import "tile"; time := Counter.{}; n := tine.total;"#,
    ] {
        let result = fixture.check(&source(body));
        let [error] = result.diagnostics() else {
            panic!("{result:?}")
        };
        assert!(
            error.message.starts_with("undeclared name ") && error.notes.is_empty(),
            "{body}: {error:?}"
        );
    }
}

#[test]
fn disk_import_help_does_not_prescribe_an_unconfigured_instance() {
    let fixture = Fixture::for_target(jai_session::Target::LinuxX64);
    let wanted = "main :: () #no_context { x := parameter_probe; }";
    for provider in [
        "#module_parameters(n: int); parameter_probe :: n; independent_probe :: 7;",
        "parameter_probe :: n; independent_probe :: 7; #module_parameters(n: int);",
    ] {
        fixture.write("A_Configured.jai", provider);
        let result = fixture.check(wanted);
        let [error] = result.diagnostics() else {
            panic!("{result:?}");
        };
        assert_eq!(error.message, "undeclared name parameter_probe");
        assert!(
            !error.notes.iter().any(|note| {
                note.kind == DiagNoteKind::Help
                    && note.message.contains(r#"add `#import "A_Configured";`"#)
            }),
            "{error:?}"
        );
    }

    let check_import = |import| fixture.check(&format!("{import}\n{wanted}"));
    let bare = check_import(r#"#import "A_Configured";"#);
    assert!(
        bare.diagnostics().iter().any(|diag| {
            diag.message
                .contains("module parameter n requires an explicit value")
        }),
        "{bare:?}"
    );
    let explicit = check_import(r#"#import "A_Configured"(n = 7);"#);
    assert!(explicit.is_ok(), "{explicit:?}");
    let lazy = fixture
        .check(r#"#import "A_Configured"; main :: () #no_context { x := independent_probe; }"#);
    assert!(lazy.is_ok(), "{lazy:?}");

    fixture.write(
        "Z_Defaulted.jai",
        "#module_parameters(n := 7); parameter_probe :: n;",
    );
    assert_help(
        &fixture,
        wanted,
        "undeclared name parameter_probe",
        r#"add `#import "Z_Defaulted";`"#,
    );
    let defaulted = check_import(r#"#import "Z_Defaulted";"#);
    assert!(defaulted.is_ok(), "{defaulted:?}");
}

#[test]
fn procedure_names_require_addresses_only_at_value_uses() {
    let fixture = Fixture::new();
    let supported = fixture.check_with_preload(
        r#"
expand :: (n: s32) -> s32 #expand { return n; }
typed : type_of(expand) : expand;
relay :: ($f: $F, x: s32) -> s32 { return f(x); }
auto :: ($$f: $F, x: s32) -> s32 { return f(x); }
ignore :: ($f: $F, x: s32) -> s32 { return x; }
pc :: (v: u64) -> u64 #intrinsic "llvm.ctpop.i64";
alias :: expand;
service :: () #no_context #compiler;
main :: () -> s32 {
    local :: alias;
    t :: type_of(local);
    branch :: #ifx true then local else missing;
    bound :: #bake_arguments relay(f = branch);
    if bound(7) != 7 || (#bake_arguments expand(n = 7))() != 7 return 6;
    if relay(#ifx true then expand else missing, 7) != 7 return 7;
    if type_of(service) == t return 1;
    output := #procedure_of_call(write_string(""));
    if output == null return 2;
    if typed(7) != 7 || relay(local, 7) != 7 || auto(expand, 7) != 7 return 3;
    p :: #procedure_of_call(relay(expand, 7));
    if p(7) != 7 || ignore(expand, 7) != 7 return 4;
    bits :: pc;
    typed_bits : type_of(pc) : pc;
    if bits(3) != 2 || typed_bits(3) != 2 return 5;
    name := #procedure_name(expand);
    return local(7) - 7;
}
"#,
    );
    assert!(supported.is_ok(), "{supported:?}");

    // Reject the use in the selected body, not the argument at the call.
    let source = "ex :: () #expand {} relay :: ($f: $F) { saved := f; } main :: () { relay(ex); }";
    let result = fixture.check_with_preload(source);
    let [error] = result.diagnostics() else {
        panic!("{result:?}");
    };
    assert_eq!(
        error.location.unwrap().1.start as usize,
        source.find("f;").unwrap()
    );
    assert_eq!(
        error.message,
        "#expand requires a direct call; it has no procedure address"
    );

    for (source, message) in [
        (
            r#"pc :: (v: u64) -> u64 #intrinsic "llvm.ctpop.i64"; main :: () { saved := pc; }"#,
            "#intrinsic requires a direct call; it has no procedure address",
        ),
        (
            r#"pc :: (v: u64) -> u64 #intrinsic "llvm.ctpop.i64"; main :: () { saved := #procedure_of_call(pc(1)); }"#,
            "#intrinsic requires a direct call; it has no procedure address",
        ),
        (
            "ex :: () #expand {} alias : type_of(ex) : ex; main :: () { saved := alias; }",
            "#expand requires a direct call; it has no procedure address",
        ),
        (
            "ex :: () #expand {} test :: ($f: $F) -> bool { return true; } main :: () { saved := ifx test(ex) else null; }",
            "#expand requires a direct call; it has no procedure address",
        ),
        (
            "expand :: () #expand {} main :: () { alias :: expand; saved := alias; }",
            "#expand requires a direct call; it has no procedure address",
        ),
        (
            "expand :: () #expand {} alias :: expand; saved := alias; main :: () { if saved == null return; }",
            "#expand requires a direct call; it has no procedure address",
        ),
        (
            "service :: () #no_context #compiler; main :: () { saved :: #procedure_of_call(service()); }",
            "#compiler operation has no callable body",
        ),
        (
            "write_string :: (s: string, to_standard_error := false) #no_context #compiler {} main :: () { saved := write_string; }",
            "#compiler operation has no callable body",
        ),
    ] {
        let result = fixture.check_with_preload(source);
        let [error] = result.diagnostics() else {
            panic!("{source}: {result:?}");
        };
        assert_eq!(error.message, message, "{source}: {error:?}");
        assert!(
            error.notes.iter().any(|note| {
                note.kind == DiagNoteKind::Note && note.message == "procedure is declared here"
            }),
            "{source}: {error:?}"
        );
    }

    for (source, message) in [
        (
            "ex :: (n: int = 0) #expand {} typed : type_of(ex) : ex; main :: () { typed(); }",
            "missing argument 1",
        ),
        (
            "ex :: () #expand {} main :: () { f: type_of(ex) = null; f(); }",
            "#expand requires a direct call; it has no procedure address",
        ),
    ] {
        let result = fixture.check_with_preload(source);
        assert!(
            result
                .diagnostics()
                .iter()
                .any(|d| d.message.contains(message)),
            "{source}: {result:?}"
        );
    }
}

#[test]
fn named_return_values_recover_after_a_dependent_operand() {
    let result = Fixture::new().check(
        "pair :: () -> (x: u8, y: u8, z: u8) #no_context {
        bad := missing;
        return y = bad, z = 256, x = unknown;
    }",
    );
    let [missing, conversion, unknown] = result.diagnostics() else {
        panic!("{result:?}")
    };
    assert_eq!(missing.message, "undeclared name missing");
    assert!(
        conversion
            .message
            .contains("`256` is outside the range of `u8`")
    );
    assert_eq!(unknown.message, "undeclared name unknown");
}
