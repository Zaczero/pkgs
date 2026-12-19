// The libclang inclusion stream reports both the parentless root and the
// real includes. Only the repeated header makes policy ambiguous.
#load "../module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    generator: Generator;
    op: Generator_State;
    op.generator = *generator;
    op.allocator = context.allocator;
    defer release_generation_operation(*op);
    op.index = clang_createIndex(0, 0);
    assert(op.index != null);
    op.parse.main_file_name = "/__jai_policy_root.c";
    source := #string SOURCE
#pragma clang fp contract(on)
#include "/__jai_policy_repeat.h"
#include "/__jai_policy_repeat.h"
    SOURCE;
    header := "/* repeated */";
    files := CXUnsavedFile.[
        .{operation_c_string(*op, op.parse.main_file_name), operation_c_string(*op, source), cast(u64) source.count},
        .{operation_c_string(*op, "/__jai_policy_repeat.h"), operation_c_string(*op, header), cast(u64) header.count},
    ];
    op.parse.unit = clang_parseTranslationUnit(op.index, files[0].Filename, null, 0, files.data, 2, 0);
    assert(op.parse.unit != null);
    roots: [..] string;
    defer array_free(roots);
    assert(capture_source_execution_policy(*op, *roots));
    assert(op.parse.source_policy_files.count == 2);
    root := op.parse.source_policy_files[0];
    repeated := op.parse.source_policy_files[1];
    assert(root.is_main_file && root.occurrences == 1 && !root.parent_ambiguous);
    assert(root.includes.count == 2 && repeated.occurrences == 2 && repeated.parent_ambiguous);
    before := source_policy_state_at_file(*op, root, root.includes[0].offset);
    assert(!before.fp_unknown && before.fp_flags == .FP_CONTRACT);
    after := source_policy_state_at_file(*op, root, U32_MAX);
    assert(after.fp_unknown);
    print("source-policy root and repeated include OK\n");
}
