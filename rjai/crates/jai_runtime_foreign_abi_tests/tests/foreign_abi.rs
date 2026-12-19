#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct JaiTestPair {
    a: i64,
    b: i64,
}

#[link(name = "jai_foreign_test_support", kind = "static")]
unsafe extern "C" {
    fn __jai_test_foreign_abi_pair_sum(pair: JaiTestPair) -> i64;
    fn __jai_test_foreign_abi_make_pair(a: i64, b: i64) -> JaiTestPair;
}

#[test]
fn foreign_pair_abi_matches_declared_arithmetic() {
    // SAFETY: the linked test functions use this C-compatible pair layout and
    // take and return initialized values without retaining any pointers.
    unsafe {
        assert_eq!(
            __jai_test_foreign_abi_pair_sum(JaiTestPair { a: 7, b: 35 }),
            42
        );
        assert_eq!(__jai_test_foreign_abi_make_pair(11, 31), JaiTestPair {
            a: 11,
            b: 31
        });
    }
}
