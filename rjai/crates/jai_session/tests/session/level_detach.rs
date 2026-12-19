//! A detached reader must use the importing declaration's lexical levels.

use super::*;

#[test]
fn import_actuals_rank_local_views_before_outer_constants_and_receivers() {
    let scratch = Scratch::new();
    scratch.file("A.jai", "seed :: 42;");
    scratch.file("P.jai", "#module_parameters(n: int); result :: n;");
    let source = scratch.file(
        "main.jai",
        r#"
seed :: 3;
named :: () -> int #no_context {
    seed :: 7;
    { #import,file "A.jai"; P :: #import,file "P.jai"(seed); return P.result; }
}
bare :: () -> int #no_context {
    seed := 7;
    { #import,file "A.jai"; #import,file "P.jai"(seed); return result; }
}
expanded :: () -> int #no_context {
    seed := 7;
    {
        #import,file "A.jai";
        read :: () -> int #no_context #expand {
            P :: #import,file "P.jai"(seed);
            return P.result;
        }
        return read();
    }
}
expanded_type :: () -> int #no_context {
    seed: u16;
    read :: () -> int #no_context #expand {
        P :: #import,file "P.jai"(size_of(seed));
        return P.result;
    }
    { seed: u32; return read(); }
}
#assert #run named() == 42;
#assert #run bare() == 42;
#assert #run expanded() == 42;
#assert #run expanded_type() == 2;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn runs_and_procedure_defaults_keep_imports_inside_outer_declarations() {
    let scratch = Scratch::new();
    scratch.file(
        "M.jai",
        "v :: 4; pick :: (x: int) -> int #no_context {return 4;}",
    );
    let source = scratch.file(
        "main.jai",
        r#"
M :: #import,file "M.jai";
read :: () -> int #no_context {
    v :: 3;
    pick :: (x: int) -> int #no_context { return 3; }
    {
        using M;
        g :: (x: int = pick(1)) -> int #no_context { return 10*x + v; }
        return 100*(#run v) + g();
    }
}
#assert #run read() == 444;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn detached_promotion_conflicts_with_a_peer_module_view() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4;");
    let source = scratch.file(
        "main.jai",
        r#"
M :: #import,file "M.jai";
read :: () -> int #no_context {
    S :: struct { v :: 3; }
    using S;
    using M;
    g :: () -> int #no_context { return v; }
    return g();
}
#assert #run read() == 3;
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("ambiguous")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn equal_constants_do_not_merge_distinct_declarations() {
    let scratch = Scratch::new();
    scratch.file("One.jai", "v :: 4;");
    scratch.file("Two.jai", "v :: 4;");
    for (other, conflict) in [("One", false), ("Two", true)] {
        let source = scratch.file(
            "main.jai",
            &format!(
                r#"
A :: #import,file "One.jai";
B :: #import,file "{other}.jai";
read :: () -> int #no_context {{ using A; using B; return v; }}
#assert #run read() == 4;
"#
            ),
        );
        let result = check_entry(&source, &SessionConfig::default()).unwrap();
        if conflict {
            assert!(
                result
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains("ambiguous name `v`")),
                "{:?}",
                result.diagnostics()
            );
        } else {
            assert!(result.is_ok(), "{:?}", result.diagnostics());
        }
    }
}

#[test]
fn sibling_captures_end_at_new_bindings_views_and_scope_exit() {
    let scratch = Scratch::new();
    scratch.file("Provider.jai", "n :: 9;");
    let source = scratch.file(
        "siblings.jai",
        r#"
M :: #import,file "Provider.jai";
n :: 2;
read :: () -> int #no_context {
    common :: 1;
    left :: () -> int #no_context {return common + n;}
    right :: () -> int #no_context {return left() + common;}
    using M;
    next :: () -> int #no_context {return n;}
    following :: () -> int #no_context {return next();}
    result := left() + right() + next() + following();
    {
        common :: 10;
        a :: () -> int #no_context {return common;}
        b :: () -> int #no_context {return common;}
        result += a()+b();
    }
    {
        common :: 20;
        a :: () -> int #no_context {return common;}
        b :: () -> int #no_context {return common;}
        result += a()+b();
    }
    return result;
}
#assert #run read() == 85;
main :: () {}
"#,
    );
    let result = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(result.is_ok(), "{:?}", result.diagnostics());
}

#[test]
fn bare_qualifiers_use_the_nearest_level_but_only_its_exports() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    scratch.file(
        "M.jai",
        r#"
v :: 7;
get :: () -> int #no_context {return v;}
T :: struct { a: u8; }
Box :: struct ($U: Type) { x: U; }
#scope_module
hidden :: 10;
"#,
    );
    scratch.file("Other.jai", "v :: 2; hidden :: 1;");
    let source = scratch.file(
        "client.jai",
        r#"
#scope_file
#import "M";
#scope_export
M :: #import,file "Other.jai";
#assert M.v == 2;
read :: () -> int #no_context {
    M :: 1;
    {
        #import "M";
        inner :: () -> int #no_context {return M.v;}
        x: M.T;
        y: M.Box(u16);
        if #exists(M.hidden) return 0;
        return M.v + M.get() + inner() + size_of(x) + size_of(y);
    }
}
#assert #run read() == 24;
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "missing.jai",
        r#"
M :: #import,file "Other.jai";
read :: () -> int #no_context { #import "M"; return M.hidden; }
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("unknown module member hidden")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn private_and_exported_bare_qualifiers_compare_instance_identity() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    scratch.file("P.jai", "#module_parameters(n: int); val :: n;");
    for n in [1, 2] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
#scope_module
#import "P"(1);
#scope_export
#import "P"({n});
#assert P.val == 1;
"#
            ),
        );
        let checked = check_entry(&source, &config).unwrap();
        if n == 1 {
            assert!(checked.is_ok(), "{:?}", checked.diagnostics());
        } else {
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|d| d.message.contains("ambiguous module qualifier P")),
                "{:?}",
                checked.diagnostics()
            );
        }
    }
}

#[test]
fn non_type_locals_shadow_outer_types_and_module_templates() {
    let scratch = Scratch::new();
    scratch.file(
        "Provider.jai",
        "T :: struct { x: int; } Box :: struct ($U: Type) { x: U; }",
    );
    for body in [
        "M := 1; x: M.T;",
        "obj: Obj; using obj; x: M.Box(int);",
        "T :: 1; x: T;",
        "Type :: 1; x: Type;",
        "T :: #import,file \"Provider.jai\"; x: T;",
    ] {
        let source = scratch.file(
            "client.jai",
            &format!(
                r#"
M :: #import,file "Provider.jai";
Obj :: struct {{ M: int; }}
T :: struct {{ a: int; }}
main :: () {{ {body} }}
"#
            ),
        );
        let checked = check_entry(&source, &SessionConfig::default()).unwrap();
        assert!(
            checked
                .diagnostics()
                .iter()
                .any(|d| d.message.contains("is not a type")),
            "{body}: {:?}",
            checked.diagnostics()
        );
    }
}

#[test]
fn exists_observes_promotions_and_forward_families_only_in_their_block() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "main.jai",
        r#"
Obj :: struct { field: int; K :: 3; }
Color :: enum { RED; }
probe :: () -> bool #no_context {
    if #exists(field) || #exists(RED) || #exists(helper) return false;
    {
        o: Obj;
        using o;
        using Color;
        if !#exists(field) || !#exists(RED) || !#exists(K) return false;
        if !#exists(helper) || !(#run #exists(helper)) return false;
        if #exists(later) return false;
        later := 1;
        helper :: (x: int) -> int #no_context {return x;}
        helper :: (x: string) -> string #no_context {return x;}
    }
    return !#exists(field) && !#exists(RED) && !#exists(helper);
}
#assert #run probe();
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn bare_qualifiers_follow_the_pending_provider_at_the_constant_site() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    scratch.file("M.jai", "V :: 42;");
    scratch.file("Other.jai", "V :: 999;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "Other.jai";
probe :: () -> int #no_context { r := A; #import "M"; A :: M.V; return r; }
quoted :: () -> int #no_context { r := #insert A; #import "M"; A :: #code M.V; return r; }
nearer :: () -> int #no_context {
    { #import "M"; return M.V; }
    M :: () {}
}
#assert #run probe() == 42;
#assert #run quoted() == 42;
#assert #run nearer() == 42;
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());

    let source = scratch.file(
        "shadow.jai",
        r#"
M :: #import,file "Other.jai";
probe :: () -> int #no_context { #import "M"; r := M.V; M :: () {} return r; }
"#,
    );
    let checked = check_entry(&source, &config).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("procedure M is not a module or type")),
        "{:?}",
        checked.diagnostics()
    );
}
