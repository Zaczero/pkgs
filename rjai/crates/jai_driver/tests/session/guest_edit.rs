//! Real metaprogram ingress: a guest holds two issued body pointers across waits,
//! changes one target body, and the published target executes that revision.
use std::path::PathBuf;
use std::process::Command;

#[test]
fn guest_modifies_an_issued_procedure_and_runs_the_revised_executable() {
    let scratch = jai_test_support::TestRoot::new("guest-edit");
    std::fs::write(
        scratch.join("input.jai"),
        "// selected invocation source, not a build admission",
    )
    .unwrap();
    std::fs::write(scratch.join("target.jai"), r#"
#import "Compiler";
#run {
    files, strings := compiler_get_source_files();
    if files.count != 1 || files[0] != "input.jai" || strings.count != 2 || strings[0] != "first()" || strings[1] != "second();" compiler_report("wrong invocation inputs");
}
#program_export "main" main :: () -> s32 #c_call { return 7; } @selected
"#).unwrap();
    std::fs::write(scratch.join("build.jai"),
        r##"
#import "Compiler";
#run {
    w := compiler_create_workspace();
    compiler_begin_intercept(w, .SKIP_EXPRESSIONS_WITHOUT_NOTES);
    add_build_file("target.jai", w);
    add_build_string("donor :: (unused: s32 = 19) -> s32 #no_context { return cast(s32) \"\xff\"[0]; } @selected", w);
    recipient, donor: *Code_Procedure_Body;
    edited, revised_seen := false, false;
    while true {
        m := compiler_wait_for_message();
        if !m compiler_report("intercept closed before completion");
        if m.kind == .TYPECHECKED {
            tc := cast(*Message_Typechecked) m;
            for tc.procedure_bodies {
                body := it.expression;
                if edited {
                    if body.header.name != "main" || body.header.body_or_null != body compiler_report("wrong successor identity");
                    revised_seen = true;
                }
                if body.header.name == "main" recipient = body;
                if body.header.name == "donor" {
                    if body.header.arguments.count != 1 compiler_report("wrong donor formal count");
                    formal := body.header.arguments[0];
                    if formal.name != "unused" || !formal.type_inst || !formal.expression compiler_report("missing authored formal roles");
                    if formal.expression.kind != .LITERAL compiler_report("missing authored default literal");
                    donor = body;
                }
            }
        }
        if !edited && recipient && donor {
            recipient.block = donor.block;
            // Writable public observations do not grant permission to rename the recipient.
            recipient.header = donor.header;
            compiler_modify_procedure(w, recipient);
            edited = true;
        }
        if m.kind == .COMPLETE break;
    }
    compiler_end_intercept(w);
    if !revised_seen compiler_report("no revised observation");
}
"##,
    ).unwrap();
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let jai = PathBuf::from(env!("CARGO_BIN_EXE_jai"));
    let output = Command::new(jai)
        .args([
            "build",
            "input.jai",
            "-run",
            "first()",
            "-run",
            "second();",
            "-o",
            "revised",
            "-j",
            "1",
            "-no_color",
            "---",
            "meta",
            "build.jai",
        ])
        .env("JAI_MODULES_DIR", repo.join("modules"))
        .current_dir(scratch.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    // The donor contains an actual non-UTF-8 byte in a Jai string (not
    // an escaped spelling). Byte replay must not insert UTF-8 for U+FFFD.
    assert_eq!(
        Command::new(scratch.path().join("revised"))
            .status()
            .unwrap()
            .code(),
        Some(255)
    );
}
