// Build and run in scratch with the binding parser installed.
#load "../module.jai";

held: *Declaration;
rename_buffer: [1]u8;
original_alignment: s64;

omit :: (d: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if d.kind != .TYPEDEF return .RECURSE;
    if d.name == "First" held = d;
    if d.name == "Second" {
        rename_buffer[0] = #char "T";
        held.output_name = .{1, rename_buffer.data};
        // The target does not match at the moment this alias is omitted.
        original_alignment = context.generator.type_def_s32.alignment;
        context.generator.type_def_s32.alignment = 1;
    }
    if d.name == "Third" {
        rename_buffer[0] = #char "X";
        context.generator.type_def_s32.alignment = original_alignment;
    }
    d.decl_flags |= .OMIT_FROM_OUTPUT;
    return .STOP;
}

exercise :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    assert(write_entire_file("omitted.h", #string HEADER
typedef int First, Second, Third, Fourth, Fifth, Sixth, Seventh, Eighth;
typedef int (*Read)(void), (*Write)(int), (*Flush)(void), (*Close)(void);
HEADER
    ));
    g: Generator;
    array_add(*g.options.source_files, "omitted.h");
    defer array_free(g.options.source_files);
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    defer release_generation_operation(*s);
    init_generator_types(*s);
    push_context context {
        context.generator = *g;
        assert(parse_source_files(*s));
        name_declarations(*s);
        // A later pass may install a visitor after parsing.
        g.options.visitor = omit;
        assert(visit_declarations(*s) && s.success);
        assert(held.output_name == "T");
        held = null;
        assert(external_type_owner(*s, find_by_c_name(*s, "First")) != null);
        assert(!external_type_owner(*s, find_by_c_name(*s, "Second")));
        assert(external_type_owner(*s, find_by_c_name(*s, "Third")) != null);
        assert(external_type_owner(*s, find_by_c_name(*s, "Close")) != null);
        // Allow several full walks for the saved edits, not one per omission.
        if #compile_time assert(s.frozen_declaration_visits < 6 * g.global_scope.members.count);
    }
}

#run exercise();
main :: () { exercise(); }
