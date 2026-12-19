// Generated from schema/compiler.ron; ABI version 1.

jai_base::reflected_flags! {
    pub struct CodeNodeFlags: u32 {
        const EXPRESSION_IS_SPREAD = 1;
        const NO_ARRAY_BOUNDS_CHECK = 2;
        const ALLOWED_BY_CONTEXT = 4;
        const STATEMENT_IS_DEFERRED = 8;
        const IS_PARENTHESIZED = 16;
        const CREATED_BY_DESUGARING = 256;
        const EXPRESSION_IS_DEPRECATED = 2147483648;
    }
}
