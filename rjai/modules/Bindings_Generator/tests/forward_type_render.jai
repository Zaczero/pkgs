#import "Basic";
#load "module.jai";

main :: () {
    generator: Generator;
    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    records: Prepared_C_Record_Builder;
    record: Struct;
    record.kind = .STRUCT;
    record.name = "Opaque";
    record.output_name = record.name;
    record.decl_flags = .IS_FORWARD_DECLARATION;
    pointee, pointer: CType;
    pointee.type_of_struct = *record;
    pointer.pointer_to = *pointee;
    // A named but detached declaration does not make a printable pointee.
    push_context,defer_pop context;
    context.generator = *generator;
    assert(get_type_name(*pointer) == "*void");
    array_add(*generator.global_scope.members, cast(*Declaration) *record);
    defer array_free(generator.global_scope.members);
    bindings: Current_Bindings;
    built := current_global_bindings_build(*generation, *bindings);
    defer current_bindings_dispose(*bindings);
    assert(built.succeeded);
    assert(type_name_in_view(*pointer, *bindings) == "*Opaque");
    builder: String_Builder;
    defer free_buffers(*builder);
    state := operation_type_print_state(*generation, *bindings, records = *records);
    defer dispose_type_print_state(*state);
    print_type_to_builder_with_state(*builder, *pointer, null, *state);
    assert(builder_to_string(*builder) == "*Opaque");
    assert(generation.success && !state.failed && !builder.failed);
    assert(records.records_in_order.count == 0);
    print("named forward pointer types render without record bodies\n");
}
