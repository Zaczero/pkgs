use super::*;

#[test]
fn generated_views_belong_to_the_receiving_block() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4; pick :: () -> int #no_context {return 4;}");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "M.jai";
v :: 2;
read :: () -> int #no_context {
    x: int;
    #insert "{ using M; x = v; }";
    if x != 4 || v != 2 return 0;
    {
        #insert "using M;";
        x = v;
    }
    return 10*x + v;
}
peer :: () -> int #no_context {
    v :: 3;
    pick :: () -> int #no_context {return 3;}
    x: int;
    #insert "using M; q :: #code v; x = 1000*v + 100*pick() + 10*(#run v) + (#insert q);";
    return x;
}
#assert #run read() == 42;
#assert #run peer() == 3333;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn generated_promotions_do_not_replace_direct_bindings() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
S :: struct { v :: 5; n: int; }
read :: () -> int #no_context {
    v :: 3;
    x: int;
    #insert "s: S; using s; n = v; x = n;";
    n += 1;
    return 100*x + 10*v + s.n;
}
#assert #run read() == 334;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn generated_views_extend_rather_than_shadow_previous_views() {
    let scratch = Scratch::new();
    scratch.file("M.jai", "v :: 4;");
    scratch.file("N.jai", "v :: 9;");
    let source = scratch.file(
        "client.jai",
        r#"
M :: #import,file "M.jai";
N :: #import,file "N.jai";
read :: () -> int #no_context {
    using M;
    #insert "using N; return v;";
}
#assert #run read() == 9;
main :: () {}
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
fn inserted_procedures_join_indexed_overloads_for_direct_and_sibling_calls() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    p :: (n: int) -> int #no_context {return n;}
    #insert "p :: () -> int #no_context {return 8;}";
    left :: () -> int #no_context {return p() + p(2);}
    right :: () -> int #no_context {return p();}
    return 100*p() + 10*left() + right() + p(1);
}
#assert #run read() == 909;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn inserted_procedures_shadow_outer_siblings_only_in_the_receiving_block() {
    let scratch = Scratch::new();
    let source = scratch.file(
        "client.jai",
        r#"
read :: () -> int #no_context {
    p :: () -> int #no_context {return 1;}
    x: int;
    {
        #insert "p :: () -> int #no_context {return 8;}";
        local :: () -> int #no_context {return p();}
        x = local() + p();
    }
    return x + p();
}
#assert #run read() == 17;
main :: () {}
"#,
    );
    let checked = check_entry(&source, &SessionConfig::default()).unwrap();
    assert!(checked.is_ok(), "{:?}", checked.diagnostics());
}

#[test]
fn a_forward_procedure_sees_the_complete_inserted_overload_family() {
    let scratch = Scratch::new();
    let int = "h :: (x: int) -> int #no_context {return 3;}";
    // Both overloads in the prefix, or one already in the sibling table.
    for (direct, inserted) in [("", int), (int, "")] {
        for (early, late) in [("first := g();", ""), ("", "first := g();")] {
            let source = scratch.file(
                "client.jai",
                &format!(
                    r#"
h :: (x: int) -> int #no_context {{return 1;}}
h :: (x: string) -> int #no_context {{return 2;}}
read :: () -> int #no_context {{
    {direct}
    {early}
    #insert "{inserted} h :: (x: string) -> int #no_context {{return 4;}}";
    g :: () -> int #no_context {{return 10*h(0) + h("a");}}
    {late}
    return 100*first + 10*h(0) + h("a");
}}
#assert #run read() == 3434;
main :: () {{}}
"#
                ),
            );
            let checked = check_entry(&source, &SessionConfig::default()).unwrap();
            assert!(
                checked.is_ok(),
                "{direct:?} {early:?}: {:?}",
                checked.diagnostics()
            );
        }
    }
}
