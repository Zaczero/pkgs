#import "Basic";
#load "module.jai";

main :: () {
    lexical_queries();
    for token: string.[
        "1.5", ".5", "1.", "1e2", "1.5f", "0x1.fp3", "0X1P-2", "1'234.5",
    ] {
        assert(is_c_float_token(token));
    }
    for token: string.[
        "12", "1f", "0x123", "0x1.0", "1e", "1e+", "1.2.3", "0x.p1",
        "'x'", "\"abc\"",
    ] {
        assert(!is_c_float_token(token));
    }
    print("C floating tokens preserve radix and syntax\n");
}

// Captured tokens suffice; lexical discovery must not touch libclang cursors
// for a signature. A cycle disables only the *expanded* copy of its name.
lexical_queries :: () {
    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    state := *generation.parse;
    state.effective_macro_by_name.allocator = generation.allocator;
    array_add(*state.effective_macros, .{name = "FIRST", replacement_tokens = append_c_source_tokens(
        *generation, Macro_Token.[.{kind = .Identifier, text = "NEXT"}, .{kind = .Literal, text = "1.25f"}],
    )});
    array_add(*state.effective_macros, .{name = "NEXT", replacement_tokens = append_c_source_tokens(
        *generation, Macro_Token.[.{kind = .Identifier, text = "FIRST"}, .{kind = .Literal, text = "2.5"}],
    )});
    array_add(*state.effective_macros, .{name = "BROKEN", replacement_tokens = append_c_source_tokens(
        *generation, Macro_Token.[.{kind = .Literal, text = "1e+"}],
    )});
    for * state.effective_macros {
        inserted := map_set(*state.effective_macro_by_name, it.name, it);
        assert(inserted);
    }
    source := append_float_lexical_queries(*generation);
    assert(generation.success && source == "static const __typeof__(2.5) __jai_bindings_float_probe_0 = 2.5;\nstatic const __typeof__(1.25f) __jai_bindings_float_probe_1 = 1.25f;\n");
    for state.source_tokens assert(!it.macro_disabled);
}
