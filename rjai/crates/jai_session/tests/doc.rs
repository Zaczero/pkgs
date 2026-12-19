//! Offline docs must describe source, not a particular successful instantiation.

use std::fs;
use std::path::Path;

use jai_session::doc::{Query, browse};

#[test]
fn stock_modules_and_literal_loads() {
    let roots = [Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")];
    let render = |name: &str, symbol: Option<&str>| {
        browse(&roots, Query::Module {
            name: name.into(),
            symbol: symbol.map(str::to_owned),
        })
        .unwrap()
    };
    let basic = render("Basic", None);
    assert!(basic.contains("#module_parameters()(") && basic.contains("MEMORY_DEBUGGER: bool"));
    assert!(basic.contains("reset_temporary_storage :: ()"));
    let print = render("Basic", Some("print"));
    assert!(print.contains("print :: (format_string: string"), "{print}");
    assert!(print.contains("print :: (builder:"), "{print}");
    assert!(!print.contains('{'), "{print}");
    assert!(print.contains("@PrintLike"), "{print}");
    let overview = render("Hash_Table", None);
    assert!(overview.contains("Key_Type:") && !overview.contains("slots_filled:"));
    let table = render("Hash_Table", Some("Table"));
    assert!(
        table.contains("slots_filled:") && table.contains("#if COUNT_COLLISIONS"),
        "{table}"
    );
    let options = render("Compiler", Some("Build_Options"));
    assert!(
        options.contains("output_executable_name: string")
            && options.contains("using Commonly_Propagated:"),
        "{options}"
    );
    let levels = render("Compiler", Some("Optimization_Type"));
    assert!(levels.contains("VERY_OPTIMIZED :: 2;"), "{levels}");
    let matches = browse(&roots, Query::Search {
        module: None,
        text: "RESET_TEMPORARY".into(),
    })
    .unwrap();
    assert!(
        matches.contains("Basic.reset_temporary_storage"),
        "{matches}"
    );
}

#[test]
fn shadowing_visibility_and_nested_guards() {
    let root = std::env::temp_dir().join(format!("jai-doc-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    fs::create_dir(root.join("Widgets")).unwrap();
    fs::write(root.join("Widgets.jai"), "shadowed :: 0;").unwrap();
    fs::write(
        root.join("Widgets/module.jai"),
        r#"#module_parameters(N := 1) {
        /* Common to all instances. */
        shared :: 3;
        #scope_module
        hidden_common :: 7;
    }
    #if OS == .LINUX {
        #load "detail.jai";
    }
    #scope_module
    private :: 0;
    #run crash();"#,
    )
    .unwrap();
    fs::write(
        root.join("Widgets/detail.jai"),
        r#"#load "./module.jai";
    #if CPU == .ARM64 {
        // Call before draw.
        init :: inline (flag: bool) { side_effect(); }
    } else { init :: () {} }
    #scope_file
    hidden :: 1;"#,
    )
    .unwrap();
    let page = browse(std::slice::from_ref(&root), Query::Module {
        name: "Widgets".into(),
        symbol: None,
    })
    .unwrap();
    fs::remove_dir_all(&root).unwrap();
    assert!(
        page.contains("detail.jai:4 [#if OS == .LINUX] [#if CPU == .ARM64]"),
        "{page}"
    );
    assert!(
        page.contains("// Call before draw.\ninit :: inline (flag: bool)"),
        "{page}"
    );
    assert!(page.contains("[#if CPU == .ARM64 else]"), "{page}");
    assert!(
        page.contains("/* Common to all instances. */\nshared :: 3"),
        "{page}"
    );
    for excluded in ["shadowed", "hidden", "private", "side_effect"] {
        assert!(!page.contains(excluded), "{page}");
    }
}

#[test]
fn exact_dotted_module_queries_follow_import_order() {
    let root = std::env::temp_dir().join(format!("jai-doc-dotted-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    fs::create_dir(root.join("Data.v2")).unwrap();
    fs::write(root.join("Data.jai"), "decoy :: 0;").unwrap();
    fs::write(root.join("Data.v2.jai"), "file_marker :: 1;").unwrap();
    fs::write(root.join("Data.v2/module.jai"), "directory_marker :: 2;").unwrap();
    let render = || {
        browse(std::slice::from_ref(&root), Query::Module {
            name: "Data.v2".into(),
            symbol: None,
        })
        .unwrap()
    };
    let directory = render();
    fs::remove_file(root.join("Data.v2/module.jai")).unwrap();
    let file = render();
    fs::remove_dir_all(&root).unwrap();
    assert!(
        directory.contains("directory_marker") && !directory.contains("file_marker"),
        "{directory}"
    );
    assert!(
        file.contains("file_marker") && !file.contains("decoy"),
        "{file}"
    );
}
