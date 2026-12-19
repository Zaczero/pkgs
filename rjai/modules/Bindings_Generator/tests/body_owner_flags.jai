#import "Basic";
#load "module.jai";

main :: () {
    generator: Generator;
    generator.global_scope.members.allocator = context.allocator;
    defer array_free(generator.global_scope.members);
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    record: Struct;
    record.kind = .STRUCT;
    record.name = "Record";
    record.output_name = record.name;
    record.decl_flags = .IS_ANONYMOUS;
    type: CType;
    type.type_of_struct = *record;
    alias: Typedef;
    alias.kind = .TYPEDEF;
    alias.name = "Alias";
    alias.output_name = alias.name;
    alias.type = *type;
    array_add(*generator.global_scope.members, cast(*Declaration) *record, cast(*Declaration) *alias);
    bindings: Current_Bindings;
    built := current_bindings_build(*bindings, generator.global_scope.members, context.allocator, *generator);
    assert(built.succeeded);
    defer current_bindings_dispose(*bindings);
    plan: Prepared_C_Record;
    plan.record = *record;
    assert(retained_record_body_owner(*bindings, *record) == cast(*Declaration) *alias);
    assert(existing_record_body_owner(*generation, *bindings, *plan, null) == cast(*Declaration) *alias);
    for flags: Typedef.Typedef_Flags.[.ISA, .DISTINCT, .ISA | .DISTINCT] {
        alias.flags = flags;
        assert(retained_record_body_owner(*bindings, *record) == null);
        assert(existing_record_body_owner(*generation, *bindings, *plan, null) == null);
    }
    alias.flags = 0;
    record.decl_flags = 0;
    assert(retained_record_body_owner(*bindings, *record) == cast(*Declaration) *record);
    assert(existing_record_body_owner(*generation, *bindings, *plan, null) == cast(*Declaration) *record);
    print("record body owners preserve typedef flag eligibility\n");
}
