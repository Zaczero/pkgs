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
    generation.owned_strings.allocator = context.allocator;
    defer {
        for generation.owned_strings free(it.data, generation.allocator);
        array_free(generation.owned_strings);
    }
    record: Struct;
    record.kind = .STRUCT;
    record.decl_flags = .IS_ANONYMOUS;
    plan: Prepared_C_Record;
    plan.record = *record;
    type: CType;
    type.type_of_struct = *record;

    hidden: Typedef;
    hidden.kind = .TYPEDEF;
    hidden.type = *type;
    hidden.output_name = "Hidden_Type";
    hidden.decl_flags = .OMIT_FROM_OUTPUT;
    array_add(*generator.global_scope.members, cast(*Declaration) *hidden);
    assert(record_check_type_owner(*generation, *plan, null) == "");

    namespace: Namespace;
    namespace.kind = .NAMESPACE;
    namespace.declarations.allocator = context.allocator;
    defer array_free(namespace.declarations);
    alias: Typedef;
    alias.kind = .TYPEDEF;
    alias.type = *type;
    alias.output_name = "Group.Visible_Type";
    array_add(*namespace.declarations, cast(*Declaration) *alias);
    array_add(*generator.global_scope.members, cast(*Declaration) *namespace);
    assert(record_check_type_owner(*generation, *plan, null) == "Group.Visible_Type");
    alias.decl_flags = .OMIT_FROM_OUTPUT;
    assert(record_check_type_owner(*generation, *plan, null) == "");

    variable: Declaration;
    variable.kind = .DECLARATION;
    variable.type = *type;
    variable.output_name = "object";
    variable.foreign_name = "foreign_object";
    array_add(*generator.global_scope.members, *variable);
    generator.options.omit_global_declarations = false;
    assert(record_check_type_owner(*generation, *plan, null) == "type_of(object)");
    generator.options.omit_global_declarations = true;
    assert(record_check_type_owner(*generation, *plan, null) == "");
    print("record checks resolve printed declaration roots\n");
}
