use super::*;

#[test]
fn renders_file_position_source_line_and_span() {
    let mut sources = SourceDb::new();
    let file = sources.add_file("src/main.jai", b"answer :: 1\r\nvalue := answer;".to_vec());
    let diagnostic = Diagnostic::in_file(
        file,
        Severity::Error,
        TextRange::new(15, 21),
        "unknown name",
    );
    let arena = DiagnosticSourceArena::capture(&sources);
    let rendered =
        DiagnosticRenderer::new(&arena).render(&record(diagnostic, DiagnosticSourceRef(0)));
    expect!["src/main.jai:2,3: Error: unknown name\n\n    answer :: 1\n    value := answer;\n      ^^^^^^"]
        .assert_eq(&rendered);
    let last = Diagnostic::in_file(file, Severity::Error, TextRange::new(21, 22), "last line");
    assert!(
        DiagnosticRenderer::new(&arena)
            .render(&record(last, DiagnosticSourceRef(0)))
            .starts_with("src/main.jai:2,9: Error: last line")
    );
}

#[test]
fn renders_styles_colors_character_columns_and_related_information() {
    let mut sources = SourceDb::new();
    let file = sources.add_file("main.jai", "s := \"é\"; bad\nok".as_bytes().to_vec());
    let arena = DiagnosticSourceArena::capture(&sources);
    let bad = "s := \"é\"; ".len();
    let group = DiagnosticCascadeGroup::new(record(
        Diagnostic::in_file(file, Severity::Error, TextRange::new(bad, bad + 3), "bad"),
        DiagnosticSourceRef(0),
    ))
    .with_related([record(
        Diagnostic::in_file(
            file,
            Severity::Error,
            TextRange::new(bad + 4, bad + 6),
            "see",
        ),
        DiagnosticSourceRef(0),
    )]);
    let jai = DiagnosticRenderer::new(&arena).render_group(&group);
    expect!["main.jai:1,11: Error: bad\n\n    s := \"é\"; bad\n              ^^^\n\nmain.jai:2,1: Info: see\n\n    s := \"é\"; bad\n    ok\n    ^^"]
        .assert_eq(&jai);
    let colored = RenderOptions {
        style: DiagnosticStyle::Jai,
        color: true,
    };
    expect!["\u{1b}[1mmain.jai:1,11:\u{1b}[0m \u{1b}[1m\u{1b}[91mError:\u{1b}[0m \u{1b}[1mbad\u{1b}[0m\n\n    s := \"é\"; \u{1b}[1m\u{1b}[91mbad\u{1b}[0m\n\n\u{1b}[1mmain.jai:2,1:\u{1b}[0m \u{1b}[1m\u{1b}[96mInfo:\u{1b}[0m \u{1b}[1msee\u{1b}[0m\n\n    s := \"é\"; bad\n    \u{1b}[1m\u{1b}[96mok\u{1b}[0m"]
        .assert_eq(&DiagnosticRenderer::with_options(&arena, colored).render_group(&group));
    let msvc = RenderOptions {
        style: DiagnosticStyle::Msvc,
        color: false,
    };
    expect!["main.jai(1,11): error: bad\nmain.jai(2,1): note: see"]
        .assert_eq(&DiagnosticRenderer::with_options(&arena, msvc).render_group(&group));
}

#[test]
fn renders_jai_preview_context_until_a_blank_line() {
    let rendered = render_fixture(
        "context.jai",
        b"older\n\n    context\n      bad",
        Severity::Error,
        TextRange::new(25, 28),
        "bad",
        RenderOptions::default(),
    );
    expect!["context.jai:4,7: Error: bad\n\n    context\n      bad\n      ^^^"]
        .assert_eq(&rendered);
}

#[test]
fn renders_jai_preview_at_the_first_line_without_context() {
    let rendered = render_fixture(
        "first.jai",
        b"bad\nnext",
        Severity::Error,
        TextRange::new(0, 3),
        "bad",
        RenderOptions::default(),
    );
    expect!["first.jai:1,1: Error: bad\n\n    bad\n    ^^^"].assert_eq(&rendered);
}

#[test]
fn expands_tabs_before_dedenting_and_placing_carets() {
    let rendered = render_fixture(
        "tabs.jai",
        b"\tfoo\tbad",
        Severity::Error,
        TextRange::new(5, 8),
        "bad",
        RenderOptions::default(),
    );
    expect!["tabs.jai:1,6: Error: bad\n\n    foo    bad\n           ^^^"].assert_eq(&rendered);
}

#[test]
fn caret_and_highlight_use_display_cells_after_wide_unicode() {
    let source = b"a\xe7\x95\x8cb target";
    let rendered = render_fixture(
        "wide.jai",
        source,
        Severity::Error,
        TextRange::new(6, 12),
        "bad",
        RenderOptions::default(),
    );
    expect!["wide.jai:1,5: Error: bad\n\n    a界b target\n         ^^^^^^"].assert_eq(&rendered);
    let colored = render_fixture(
        "wide.jai",
        source,
        Severity::Error,
        TextRange::new(6, 12),
        "bad",
        RenderOptions {
            style: DiagnosticStyle::Jai,
            color: true,
        },
    );
    assert!(colored.contains("a界b \u{1b}[1m\u{1b}[91mtarget\u{1b}[0m"));
    assert!(!colored.contains('^'));
}

#[test]
fn caret_width_handles_combining_marks_and_keeps_the_four_space_tab_policy() {
    let combining = "a e\u{301}x target";
    let start = combining.find("target").unwrap();
    let rendered = render_fixture(
        "combining.jai",
        combining.as_bytes(),
        Severity::Error,
        TextRange::new(start, start + "target".len()),
        "bad",
        RenderOptions::default(),
    );
    expect!["combining.jai:1,7: Error: bad\n\n    a e\u{301}x target\n         ^^^^^^"]
        .assert_eq(&rendered);

    let rendered = render_fixture(
        "midline-tab.jai",
        b"a\tb target",
        Severity::Error,
        TextRange::new(4, 10),
        "bad",
        RenderOptions::default(),
    );
    expect!["midline-tab.jai:1,5: Error: bad\n\n    a    b target\n           ^^^^^^"]
        .assert_eq(&rendered);
}

#[test]
fn point_spans_keep_a_plain_caret_at_eol_and_on_an_empty_last_line() {
    let inside_line = render_fixture(
        "point.jai",
        b"source",
        Severity::Error,
        TextRange::new(3, 3),
        "point",
        RenderOptions::default(),
    );
    expect!["point.jai:1,4: Error: point\n\n    source\n       ^"].assert_eq(&inside_line);

    let end_of_line = render_fixture(
        "eol-point.jai",
        b"source",
        Severity::Error,
        TextRange::new(6, 6),
        "point",
        RenderOptions::default(),
    );
    expect!["eol-point.jai:1,7: Error: point\n\n    source\n          ^"].assert_eq(&end_of_line);

    let empty_last_line = render_fixture(
        "empty-last-line.jai",
        b"source\n",
        Severity::Error,
        TextRange::new(7, 7),
        "point",
        RenderOptions::default(),
    );
    expect!["empty-last-line.jai:2,1: Error: point\n\n    source\n    \n    ^"]
        .assert_eq(&empty_last_line);
}

#[test]
fn empty_file_source_start_point_is_suppressed_before_snippet_rendering() {
    let empty_file = render_fixture(
        "empty-file.jai",
        b"",
        Severity::Error,
        TextRange::new(0, 0),
        "point",
        RenderOptions::default(),
    );
    expect!["empty-file.jai: Error: point"].assert_eq(&empty_file);
}

#[test]
fn human_diagnostics_escape_control_bytes_without_changing_source_ranges() {
    let rendered = render_fixture(
        "odd\u{1b}[31m.jai",
        b"bad \x1b[2J target",
        Severity::Error,
        TextRange::new(9, 15),
        "Bad input \u{1b}[2K\nstill on one line",
        RenderOptions::default(),
    );
    expect!["odd\\u{1b}[31m.jai:1,10: Error: Bad input \\u{1b}[2K\nstill on one line\n\n    bad \\u{1b}[2J target\n                  ^^^^^^"]
        .assert_eq(&rendered);
    assert!(!rendered.contains('\u{1b}'));
    assert_eq!(
        crate::path_display("odd\u{1b}[31m.jai"),
        "odd\\u{1b}[31m.jai"
    );
}

#[test]
fn renders_only_the_first_line_of_a_multiline_span() {
    let rendered = render_fixture(
        "multiline.jai",
        b"first\nsecond\nthird",
        Severity::Error,
        TextRange::new(8, 16),
        "multi-line",
        RenderOptions::default(),
    );
    expect!["multiline.jai:2,3: Error: multi-line\n\n    first\n    second\n      ^^^^"]
        .assert_eq(&rendered);
    assert!(!rendered.contains("third"));
}

#[test]
fn renders_colored_warning_highlights_in_place_without_a_caret() {
    let options = RenderOptions {
        style: DiagnosticStyle::Jai,
        color: true,
    };
    let rendered = render_fixture(
        "warning.jai",
        b"prefix warning suffix",
        Severity::Warning,
        TextRange::new(7, 14),
        "warning",
        options,
    );
    expect!["\u{1b}[1mwarning.jai:1,8:\u{1b}[0m \u{1b}[1m\u{1b}[93mWarning:\u{1b}[0m \u{1b}[1mwarning\u{1b}[0m\n\n    prefix \u{1b}[1m\u{1b}[93mwarning\u{1b}[0m suffix"]
        .assert_eq(&rendered);
    assert!(!rendered.contains('^'));
}

#[test]
fn locationless_info_and_trailing_message_newline_keep_their_layout() {
    let arena = DiagnosticSourceArena::default();
    let locationless = DiagnosticRenderer::new(&arena).render(&DiagnosticReportRecord {
        diagnostic: Diagnostic::new(Severity::Note, TextRange::new(0, 0), "searched path"),
        source: None,
    });
    expect!["Info: searched path"].assert_eq(&locationless);

    let with_source = render_fixture(
        "newline.jai",
        b"bad",
        Severity::Error,
        TextRange::new(0, 3),
        "message\n",
        RenderOptions::default(),
    );
    expect!["newline.jai:1,1: Error: message\n\n\n    bad\n    ^^^"].assert_eq(&with_source);
}

#[test]
fn workspace_headers_repeat_only_when_the_workspace_changes() {
    let mut sources = SourceDb::new();
    let file = sources.add_file("workspace.jai", b"x".to_vec());
    let arena = DiagnosticSourceArena::capture(&sources);
    let group = |message| {
        DiagnosticCascadeGroup::new(record(
            Diagnostic::in_file(file, Severity::Error, TextRange::new(0, 1), message),
            DiagnosticSourceRef(0),
        ))
    };
    let first = DiagnosticWorkspace {
        number: 1,
        name: "First Workspace".into(),
    };
    let target = DiagnosticWorkspace {
        number: 2,
        name: "Target Program".into(),
    };
    let groups = [group("first"), group("second"), group("target")];
    let rendered = DiagnosticRenderer::new(&arena)
        .render_groups([
            (Some(&first), &groups[0]),
            (Some(&first), &groups[1]),
            (Some(&target), &groups[2]),
        ])
        .join("\n\n");
    expect!["In Workspace 1 (\"First Workspace\"):\nworkspace.jai:1,1: Error: first\n\n    x\n    ^\n\nworkspace.jai:1,1: Error: second\n\n    x\n    ^\n\nIn Workspace 2 (\"Target Program\"):\nworkspace.jai:1,1: Error: target\n\n    x\n    ^"]
        .assert_eq(&rendered);
}

#[test]
fn rejects_out_of_range_source_positions_without_clamping() {
    let mut sources = SourceDb::new();
    let file = sources.add_file("main.jai", b"main :: () {}".to_vec());
    let arena = DiagnosticSourceArena::capture(&sources);
    let rendered = DiagnosticRenderer::new(&arena).render(&record(
        Diagnostic::in_file(
            file,
            Severity::Error,
            TextRange::new(999, 1000),
            "stale generated diagnostic",
        ),
        DiagnosticSourceRef(0),
    ));
    assert!(
        rendered.contains("invalid source span bytes 999..1000"),
        "{rendered}"
    );
}
