#import "Basic";
#load "module.jai";

main :: () {
    generation: Generator_State;
    generation.allocator = context.allocator;
    root: C_Source_Policy_File;
    root.is_main_file = true;
    root.occurrences = 1;
    root.directives.allocator = context.allocator;
    root.includes.allocator = context.allocator;
    defer array_free(root.directives);
    defer array_free(root.includes);
    children: [24] C_Source_Policy_File;
    defer array_free(root.history);
    defer { for children array_free(it.history); }
    for * children {
        it.occurrences = 1;
        it.has_parent = true;
        it.parent_policy_file = *root;
        it.parent_offset = cast(u32) (10 + it_index * 10);
        source_policy_add_include(*root, it.parent_offset, it);
    }
    array_add(*root.directives, .{offset = 1, fp_set = .FP_CONTRACT});
    changed := *children[3];
    changed.directives.allocator = context.allocator;
    defer array_free(changed.directives);
    array_add(*changed.directives, .{offset = 1, fp_set = .REASSOCIATION});
    restored := *children[5];
    restored.directives.allocator = context.allocator;
    defer array_free(restored.directives);
    array_add(*restored.directives,
        .{offset = 1, fp_push = true},
        .{offset = 2, fp_clear = .FP_CONTRACT},
        .{offset = 3, fp_pop = true},
    );
    // A child's own query excludes events at its include offset. Parent
    // evaluation runs the ordered operators before the include instead.
    source_policy_append_ordered_event(*root, .{offset = changed.parent_offset, charset_unsupported = true});
    source_policy_append_ordered_event(*root, .{offset = changed.parent_offset, charset_reset = true});
    children[22].occurrences = 2;
    // Stop with a live push. The parent must resume that child and pop.
    within_push := source_policy_state_at_file(*generation, restored, 3);
    assert(within_push.fp_flags == .REASSOCIATION && !within_push.fp_unknown);
    unknown := source_policy_state_at_file(*generation, *root, U32_MAX);
    assert(unknown.fp_unknown && unknown.charset_unknown);
    result := source_policy_state_at_file(*generation, *root, 220);
    assert(!result.fp_unknown);
    assert(result.fp_flags == (.FP_CONTRACT | .REASSOCIATION));
    inherited := source_policy_state_at_file(*generation, *children[20], 0);
    assert(inherited.fp_flags == result.fp_flags && !inherited.fp_unknown);
    // The inherited policy is shared, but local events are offset-sensitive.
    after_change := source_policy_state_at_file(*generation, changed, 2);
    before_change := source_policy_state_at_file(*generation, changed, 1);
    assert(after_change.fp_flags == result.fp_flags);
    assert(before_change.fp_flags == .FP_CONTRACT);
    assert(result.charset_utf8_override && !result.charset_unsupported);
    assert(!after_change.charset_utf8_override && !after_change.charset_unsupported);
    after_restore := source_policy_state_at_file(*generation, restored, U32_MAX);
    assert(after_restore.fp_flags == result.fp_flags && !after_restore.fp_unknown);
    print("include policy evaluation carries inherited state once\n");
}
