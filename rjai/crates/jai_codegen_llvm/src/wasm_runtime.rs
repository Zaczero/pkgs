pub(crate) fn memcmp_symbol(
    emitter: &crate::LlvmModuleEmitter<'_>,
    has_jir_endpoint: bool,
) -> &'static str {
    // On Linux a direct entry can omit libc even for a hosted target triple.
    if has_jir_endpoint || (!emitter.is_wasm64() && !emitter.bulk_memory) {
        "__jai_internal_memcmp"
    } else if emitter.is_wasm64() {
        jai_runtime_abi::WASM_MEMCMP_SYMBOL
    } else {
        "memcmp"
    }
}
