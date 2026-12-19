#load "../module.jai";

Placement_Case :: enum { MOVE; MISSING; DUPLICATE; CYCLE; NO_RECORD; SHRINK; }

Placement_Edit :: struct {
    backing: Allocator;
    prepared: *Prepared_C_Record;
    target: *Declaration;
    scenario: Placement_Case;
    scope: *Scope;
    done: bool;
}

edit_after_staging :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    edit := cast(*Placement_Edit) data;
    // All owners and names exist when the candidate array is allocated.
    if mode == .ALLOCATE && !edit.done && edit.prepared.body_owner_name {
        edit.done = true;
        record := edit.prepared.record;
        if edit.scenario == .CYCLE record.parent = cast(*Declaration) record;
        else if edit.scenario == .NO_RECORD record.type.type_of_struct = null;
        else record.parent = edit.target;
        if edit.scenario == .SHRINK edit.scope.members.count -= 1;
    }
    return edit.backing.proc(mode, size, old_size, memory, edit.backing.data);
}

#run main();

main :: () {
    check_placement(.MOVE);
    check_placement(.SHRINK);
    check_placement(.MISSING);
    // Two insertions for the first root would exactly mask the missing two.
    check_placement(.DUPLICATE);
    check_placement(.CYCLE);
    check_placement(.NO_RECORD);
    print("body owner placement passed\n");
}

check_placement :: (scenario: Placement_Case) {
    generator: Generator;
    generation: Generator_State;
    generation.generator = *generator;
    generation.success = true;
    defer {
        for generation.owned_strings free(it.data);
        array_free(generation.owned_strings);
    }
    roots: [2] Struct;
    for * roots it.kind = .STRUCT;
    first := cast(*Declaration) *roots[0];
    last := cast(*Declaration) *roots[1];
    defer array_free(generator.global_scope.members);
    array_add(*generator.global_scope.members, first);
    if scenario == .DUPLICATE array_add(*generator.global_scope.members, first);
    else if scenario != .MISSING array_add(*generator.global_scope.members, last);
    bindings: Current_Bindings;
    built := current_bindings_build(*bindings, generator.global_scope.members, context.allocator, *generator);
    assert(built.succeeded);
    defer current_bindings_dispose(*bindings);

    records: Prepared_C_Record_Builder;
    defer array_free(records.records_in_order);
    children: [4] Struct;
    types: [4] CType;
    plans: [4] Prepared_C_Record;
    for * children {
        it.kind = .STRUCT;
        it.decl_flags = .IS_ANONYMOUS;
        it.parent = cast(*Declaration) *roots[it_index % 2];
        it.type = *types[it_index];
        it.type.type_of_struct = it;
        prepared := *plans[it_index];
        prepared.record = it;
        prepared.layout_valid = true;
        prepared.requires_body_owner = true;
        array_add(*records.records_in_order, prepared);
    }
    children[0].parent = last;
    edit := Placement_Edit.{
        backing = context.allocator,
        prepared = *plans[0],
        target = first,
        scenario = scenario,
        scope = *generator.global_scope,
    };
    generation.allocator = .{proc = edit_after_staging, data = *edit};
    draft: Generation_Draft;
    init_generation_draft(*generation, *draft);
    defer dispose_generation_draft(*generation, *draft);
    ok := stage_record_body_owners(*generation, *bindings, *records, *draft);
    assert(edit.done && ok == (scenario == .MOVE) && generation.success == ok);
    if !ok return;
    members := draft.candidate_members;
    assert(members.count == 6);
    assert(members[0] == plans[2].body_owner && members[1] == plans[0].body_owner && members[2] == first);
    assert(members[3] == plans[3].body_owner && members[4] == plans[1].body_owner && members[5] == last);
}
