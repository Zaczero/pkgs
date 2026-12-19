//! Check literal #load closures against the module tree used by CLI tests.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn module_load_paths(source: &[u8]) -> Vec<String> {
    use jai_parse::{NodeView, TokenKind};
    let parsed = jai_parse::parse(jai_base::FileId(0), source);
    parsed
        .tree
        .nodes()
        .filter_map(|(_, node)| {
            let NodeView::Directive { token, values } = node else {
                return None;
            };
            if parsed.lexed.tokens().kind(token) != TokenKind::DirLoad {
                return None;
            }
            let operand = parsed.tree.list(values).next()?;
            let NodeView::Literal { token } = parsed.tree.node(operand) else {
                return None;
            };
            String::from_utf8(jai_parse::decode_string_literal(parsed.lexed.text(token)).ok()?).ok()
        })
        .collect()
}

fn check_sources(module: &str) -> BTreeSet<PathBuf> {
    let root = super::native::modules_root().canonicalize().unwrap();
    let entry = root.join(module).join("module.jai");
    let mut pending = vec![entry.clone()];
    let mut loaded = BTreeSet::new();
    while let Some(path) = pending.pop() {
        let source = path
            .canonicalize()
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let relative = source
            .strip_prefix(&root)
            .expect("stock input outside module tree");
        if !loaded.insert(relative.to_owned()) {
            continue;
        }
        let bytes = std::fs::read(&source).unwrap();
        let directory = source.parent().unwrap();
        pending.extend(
            module_load_paths(&bytes)
                .into_iter()
                .map(|name| directory.join(name)),
        );
    }
    loaded.remove(entry.strip_prefix(root).unwrap());
    loaded
}

#[test]
fn basic_fixture_loads_follow_the_declared_source_closure() {
    let files = check_sources("Basic");
    assert!(
        files.contains(Path::new("Basic/Float_Conversion.jai")),
        "nested decimal parser input"
    );
    assert!(
        files.contains(Path::new("Runtime_Support/c_string.jai")),
        "freestanding fallback"
    );
}

#[test]
fn math_fixture_loads_follow_the_declared_source_closure() {
    let module = include_bytes!("../../../modules/Math/module.jai");
    let declared = module_load_paths(module);
    assert_eq!(declared, [
        "numeric_core.jai",
        "cephes.jai",
        "vectors.jai",
        "quaternion.jai",
        "print.jai",
        "matrix.jai",
        "polar.jai"
    ]);
    assert_eq!(
        check_sources("Math"),
        declared
            .into_iter()
            .map(|name| Path::new("Math").join(name))
            .collect()
    );
}

#[test]
fn runtime_and_peer_module_inputs_exist() {
    for module in ["Preload", "File", "String", "X11", "Runtime_Support"] {
        check_sources(module);
    }
}

#[test]
fn native_module_loads_exist_even_on_other_hosts() {
    // Walk literal loads on both sides of OS guards, including nested loads.
    for module in [
        "POSIX",
        "Darwin",
        "Windows",
        "Windows_Utf8",
        "Thread",
        "File_Utilities",
        "File_Watcher",
        "Process",
        "BuildCpp",
    ] {
        check_sources(module);
    }
    let socket = check_sources("Socket");
    for backend in ["linux.jai", "darwin.jai", "winsock.jai"] {
        assert!(
            socket.contains(&Path::new("Socket").join(backend)),
            "{backend}"
        );
    }
}
