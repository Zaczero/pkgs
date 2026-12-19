//! A C ellipsis has no Jai view, even with an explicit element annotation.
use super::*;

#[test]
fn c_variadic_tails_are_not_jai_packs() {
    let root = TestRoot::new("c-variadic-tails");
    for (source, message) in [
        (
            "f :: (key: s32, xs: ..s32, last: s32) #foreign; main :: () { f(1, 2, 3); }",
            "C variadic parameter must be last",
        ),
        (
            "f :: (key: s32, xs: ..s32) #foreign; main :: () { a := s32.[2, 3]; f(1, ..a); }",
            "C varargs do not take a spread",
        ),
        (
            "xs: [2]s32; f :: (key: s32, xs: ..s32) -> int #c_call { return xs.count; }\n\
             main :: () { f(1); }",
            "cannot be read as a Jai pack",
        ),
        (
            "f :: (k: s32, ..Any) #foreign; main :: () { f(0, 2147483648); }",
            "outside the range of `s32`",
        ),
        (
            "F :: #type (key: s32, xs: ..Any) #c_call;\n\
             main :: () { f: F = (key: s32, xs: ..s32, last: s32) {}; }",
            "C variadic parameter must be last",
        ),
        (
            "f :: (key: $T, xs: ..T) #c_call {} main :: () { f(1, 2); }",
            "C varargs cannot bind a generic or compile-time pack",
        ),
        (
            "f :: (key: s32, $xs: ..s32) #c_call {} main :: () { f(1, 2); }",
            "C varargs cannot bind a generic or compile-time pack",
        ),
        (
            "f :: (xs: ..*u8) {} main :: () { n: s32 = 1; f(n); }",
            "variadic argument 1 cannot convert from `s32` to `*u8`",
        ),
        (
            "f :: (xs: ..*u8) {} main :: () { n: []s32; f(..n); }",
            "variadic argument 1 (spread) cannot convert from `[]s32` to `[]*u8`",
        ),
    ] {
        fs::write(root.join("main.jai"), source).unwrap();
        let check = jai(&root, &["check", "main.jai", "--diagnostics-jsonl-v1"]);
        assert_eq!(check.status.code(), Some(1), "{source}: {check:?}");
        let found = serde_json::Deserializer::from_slice(&check.stdout)
            .into_iter::<serde_json::Value>()
            .map(Result::unwrap)
            .any(|row| {
                row["role"] == "primary"
                    && row["message"].as_str().is_some_and(|s| s.contains(message))
            });
        assert!(found, "{source}: {check:?}");
    }
}

#[test]
fn only_jai_binds_the_tail_as_a_view() {
    assert_success(&run_jai(
        r"
sum :: (xs: ..s32) -> s32 #no_context { return xs[0] + xs[1]; }
first :: (key: s32, xs: ..s32) -> s32 #c_call { return key; }
main :: () -> s32 {
    a := s32.[2, 3];
    return first(sum(..a), true, 1.5) - 5;
}
",
        "no-context-typed-pack",
    ));
}
