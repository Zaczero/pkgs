#import "Basic";
#load "module.jai";

check_source_scan :: () {
    generation: Generator_State;
    generation.allocator = context.allocator;
    generation.owned_strings.allocator = context.allocator;
    generation.parse.source_tokens.allocator = context.allocator;
    defer release_generation_operation(*generation);
    file: C_Source_Policy_File;
    file.skipped_ranges.allocator = context.allocator;
    file.directives.allocator = context.allocator;
    file.pragma_operators.allocator = context.allocator;
    defer array_free(file.skipped_ranges);
    defer array_free(file.directives);
    defer array_free(file.pragma_operators);
    roots: [..] string;
    roots.allocator = context.allocator;
    defer array_free(roots);

    line :: "#pragma STDC FP_CONTRACT ON\n";
    // Overlapping skipped ranges can arrive out of order. Neither may
    // suppress the third directive starting exactly at the last end.
    width := cast(u32) line.count;
    array_add(*file.skipped_ranges, .{width - 1, 2 * width}, .{0, width});
    body := #string SOURCE
/*
_Pragma(COMMENT)
*/
const char *s = u8R"txt(
_Pragma(LITERAL)
)txt";
int ordinary_declaration;
#define APPLY \
    _Pragma(ACTIVE)
    SOURCE;
    source := tprint("%%%%%", line, line, line, body, "\n#pragma STDC FP_CONTRACT OFF");
    assert(source_policy_scan_text(*generation, *file, *roots, source));
    assert(file.directives.count == 2 && file.directives[0].offset == 2 * width);
    assert(file.directives[0].fp_set == .FP_CONTRACT && file.directives[1].fp_clear == .FP_CONTRACT);
    assert(file.pragma_operators.count == 1 && file.pragma_operators[0].macro_name == "APPLY");
    assert(file.pragma_operators[0].definition_line == 11 && roots.count == 1 && roots[0] == "ACTIVE");
}

main :: () {
    check_source_scan();
    block_comment := false;
    enabled, enabled_found := source_policy_event_for_line(
        "#pragma clang fp contract(fast) reassociate(on)", 17, *block_comment,
    );
    assert(enabled_found && enabled.offset == 17);
    assert(enabled.fp_set == (.FP_CONTRACT | .REASSOCIATION));
    assert(!enabled.fp_unknown && !enabled.fp_clear);
    disabled, disabled_found := source_policy_event_for_line(
        "#pragma clang fp contract(off) reassociate(off)", 23, *block_comment,
    );
    assert(disabled_found && disabled.offset == 23);
    assert(disabled.fp_clear == (.FP_CONTRACT | .REASSOCIATION));
    assert(!disabled.fp_unknown && !disabled.fp_set);
    pushed, push_found := source_policy_event_for_line(
        "#pragma GCC push_options", 31, *block_comment,
    );
    assert(push_found && pushed.fp_push && pushed.fp_unknown && pushed.offset == 31);
    popped, pop_found := source_policy_event_for_line(
        "#pragma GCC pop_options", 37, *block_comment,
    );
    assert(pop_found && popped.fp_pop && !popped.fp_unknown && popped.offset == 37);
    unknown, unknown_found := source_policy_event_for_line(
        "#pragma GCC optimize(\"fast-math\")", 41, *block_comment,
    );
    assert(unknown_found && unknown.fp_unknown && !unknown.fp_push && !unknown.fp_pop);
    ignored, ignored_found := source_policy_event_for_line(
        "#pragma GCC unrelated", 43, *block_comment,
    );
    assert(!ignored_found && !block_comment);
    print("source policy events consume local positions\n");
}
