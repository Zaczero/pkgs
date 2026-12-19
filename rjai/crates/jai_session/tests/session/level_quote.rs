use super::*;

#[test]
fn quoted_scope_keeps_local_and_import_ranks_through_prefixes_and_redirects() {
    let scratch = Scratch::new();
    scratch.file(
        "M.jai",
        "v :: 4; pick :: (x: int) -> int #no_context { return 4; }",
    );
    let source = scratch.file(
        "quote.jai",
        r#"
M :: #import,file "M.jai";
read :: () -> int #no_context {
    v :: 3;
    pick :: (x: int) -> int #no_context { return 3; }
    before :: #code v;
    {
        using M;
        target :: #code 0;
        after :: #code v;
        call :: #code pick(1);
        if (#insert before) != 3 return 1;
        return 100*(#insert after) + 10*(#insert call) + (#insert,scope(target) before);
    }
}
peer :: () -> int #no_context {
    v :: 3;
    pick :: (x: int) -> int #no_context { return 3; }
    before :: #code v;
    using M;
    after :: #code v;
    call :: #code pick(1);
    return 100*(#insert before) + 10*(#insert call) + (#insert after);
}
#assert #run read() == 444;
#assert #run peer() == 333;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn quoted_calls_merge_peers_and_grafted_names_follow_their_own_levels() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; pick :: (x: int) -> int { return 4; }");
    let source = scratch.file(
        "edited.jai",
        r#"
#import "Compiler";
M :: #import,file "M.jai";
combine :: (a: Code, b: Code) -> Code {
    root := cast(*Code_Binary_Operator) compiler_get_nodes(a);
    root.right = compiler_get_nodes(b);
    return compiler_get_code(cast(*Code_Node)root);
}
probe :: () -> int {
    v :: 3;
    left :: #code (v*10 + 0);
    {
        pick :: (x: string) -> int { return 3; }
        using M;
        q :: #code pick(1);
        if (#insert q) + pick("s") != 7 return 1;
        right :: #code v;
        edited :: #run combine(left, right);
        return #insert edited;
    }
}
#assert #run probe() == 34;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &stock_metaprogram_config()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn quotations_resolve_forward_families_in_their_original_activation() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "forward.jai",
        r#"
f :: (x: int) -> int #no_context { return 999; }
probe :: () -> int #no_context {
    c :: #code f(1);
    r := #insert c;
    f :: (x: int) -> int #no_context { return 2; }
    pick :: (x: string) -> int #no_context { return 3; }
    q :: #code pick(1);
    #assert q.type == u16;
    t := #insert q;
    pick :: (x: int) -> u16 #no_context { return 5; }
    return r + cast(int)t;
}
#assert #run probe() == 7;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn selected_arm_adds_forward_siblings_to_an_already_shared_level() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "arm.jai",
        r#"
g2 :: () -> int #no_context { return 999; }
probe :: () -> int #no_context {
    f1 :: () #no_context {}
    #if true {
        g1 :: (a: type_of(g2())) -> int #no_context { return 42; }
        r := g1("s");
        g2 :: () -> string #no_context { return "s"; }
        return r;
    }
}
#assert #run probe() == 42;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn quoted_type_keeps_promoted_fields_at_their_import_peers_rank() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 44;");
    let source = scratch.file(
        "rank.jai",
        r#"
M :: #import,file "M.jai";
B :: struct { v: u8; }
main :: () {
    b: B;
    using b;
    using M;
    c :: #code v;
    #assert c.type == u8;
}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("ambiguous name `v`")),
        "{:?}",
        checked.diagnostics()
    );
}

#[test]
fn a_detached_quoted_call_uses_the_donors_forward_siblings() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "child.jai",
        r#"
f :: (x: int) -> int #no_context { return 999; }
probe :: () -> int #no_context {
    c :: #code #run f(1);
    r: int;
    {
        f :: (x: int) -> int #no_context { return 20; }
        r = #insert c;
    }
    f :: (x: int) -> int #no_context { return 2; }
    return r;
}
#assert #run probe() == 2;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}
