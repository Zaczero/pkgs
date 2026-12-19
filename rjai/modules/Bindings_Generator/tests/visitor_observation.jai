// Run the same unrestricted edits in the interpreter and native code.
#load "../module.jai";

copy_from_c :: (dest: *void, src: *void, n: u64) -> *void #foreign libc "memcpy";

label: [2]u8;
saved, replacement: *Declaration;
literal: Literal;
root: *Scope;

edit :: (d: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if d.name == "First" saved = d;
    if d.name == "Second" {
        saved.output_name = .{1, label.data};
        saved.expression = cast(*Expression) *literal;
        return .STOP;
    }
    if d.name == "Third" {
        label[0] = #char "X";
        label[1] = #char "Y";
        assert(saved.output_name == "R" && literal.raw_value == "7");
        // Same count and backing, no edits to the newly linked declaration.
        root.members[0] = replacement;
    }
    if d.name == "Fourth" {
        label[0] = #char "Z";
        assert(replacement.name == "X");
        from: string = .{1, label.data};
        copy_from_c(*replacement.output_name, *from, size_of(string));
    }
    if d.name == "Fifth" label[0] = #char "!";
    return .RECURSE;
}

// Selecting from the generator need not mean it is installed in context.
select_for_emission :: (func: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration {
    args: [..] *Declaration;
    for type.arguments array_add(*args, it);
    if func.name == "C" && saved.output_name == "T" {
        bytes[0] = #char "X";
        assert(saved.output_name == "T");
    }
    if mode == .INNER_WRAPPER_CALL {
        copy := New(Declaration);
        copy.* = args[0].*;
        copy.output_name = tprint("%_inner", copy.name);
        args[0] = copy;
        // A saved edit can accompany formatting even when the result
        // itself is wholly detached from the global declarations.
        saved.comment.text = .{1, bytes.data};
        if saved.expression {
            assert(saved.expression.kind == .LITERAL);
            (cast(*Literal) saved.expression).raw_value = saved.comment.text;
        }
    }
    if func.name == "D" {
        // A detached result still needs text custody, even if its producer
        // only wrote fresh allocations.
        copy := New(Declaration);
        copy.* = args[0].*;
        copy.output_name = .{1, label.data};
        args[0] = copy;
    }
    if func.name == "Edit" {
        saved.name = "After";
        saved.output_name = .{1, label.data};
    }
    if func.name == "Revisit" {
        label[0] = #char "X";
        assert(saved.output_name == "K");
    }
    return args;
}

selector_logs: s64;
selector_logger :: (message: string, data: *void, info: Log_Info) {
    selector_logs += 1;
    if selector_logs == 1 saved.comment.text = "logged";
}

add_selector_function :: (g: *Generator, name: string, attach_parent: bool) -> *Function {
    f := New(Function);
    f.kind = .FUNCTION;
    f.name = name;
    f.output_name = name;
    f.library_index = 0;
    f.type = New(CType);
    t := New(Function_Type);
    f.type.type_of_function = t;
    t.return_type = g.type_def_void;
    arg := New(Declaration);
    arg.kind = .DECLARATION;
    if attach_parent arg.parent = cast(*Declaration) f;
    arg.name = ifx name == "C" then "Before" else "value";
    arg.type = g.type_def_s32;
    array_add(*t.arguments, arg);
    array_add(*g.global_scope.members, cast(*Declaration) f);
    return f;
}

exercise_wrapper_selection :: () {
    storage: Temporary_Storage_Paged_Alloc;
    local := context;
    local.temporary_storage = *storage.base;
    push_context,defer_pop local;
    defer reset_temporary_storage();
    g: Generator;
    g.options.get_func_args_for_printing = select_for_emission;
    array_add(*g.libraries, .{identifier = "fixture"});
    defer array_free(g.libraries);
    defer array_free(g.global_scope.members);
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    s.info.allocator = s.allocator;
    defer release_generation_operation(*s);
    init_generator_types(*s);
    for name: string.["One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight"] {
        f := add_selector_function(*g, name, true);
        f.decl_flags |= .NEEDS_ARGUMENT_WRAPPER;
    }
    // A selector can edit an existing declaration on the very temporary
    // page that it uses to format new arguments. Retain the edit too.
    saved = New(Declaration, allocator = temp);
    defer saved = null;
    saved.kind = .DECLARATION;
    saved.name = "Marker";
    saved.type = g.type_def_s32;
    text: Literal;
    saved.expression = cast(*Expression) *text;
    array_add(*g.global_scope.members, saved);
    globals: Current_Bindings;
    defer current_bindings_dispose(*globals);
    assert(settle_graph_type_dependencies(*s, final_bindings = *globals));
    before := get_temporary_storage_mark();
    bytes[0] = #char "W";
    assert(prepare_function_bodies(*s, *globals));
    mark := get_temporary_storage_mark();
    assert(mark.total_bytes_occupied > before.total_bytes_occupied);
    bytes[0] = #char "X";
    assert(saved.comment.text == "W" && text.raw_value == "W");
    for g.global_scope.members {
        if it == saved continue;
        emission := info_of(*s, it).prepared_function_emission;
        assert(emission.use_arguments[2].declaration.output_name == "value_inner");
    }
    // One initial graph walk and one per editing selector, not another
    // at the following read-only selector.
    if #compile_time assert(s.frozen_declaration_visits < 200);
}

add_selector_alias :: (g: *Generator, qualified := false) -> *Declaration, *Declaration {
    owner := New(Typedef);
    owner.kind = .TYPEDEF;
    owner.name = "Before";
    owner.output_name = owner.name;
    owner.type = g.type_def_s32;
    identifier := New(Identifier);
    identifier.kind = .IDENTIFIER;
    identifier.name = ifx qualified then "::Before" else "Before";
    alias := New(Declaration);
    alias.name = "Alias";
    alias.output_name = alias.name;
    alias.kind = .MACRO_DEFINITION;
    alias.expression = cast(*Expression) identifier;
    array_add(*g.global_scope.members, cast(*Declaration) owner, alias);
    return cast(*Declaration) owner, alias;
}

exercise_selector :: (with_logger: bool, overflow := false) {
    g: Generator;
    selector_logs = 0;
    local := context;
    if with_logger {
        g.options.log_unsupported = true;
        local.logger = selector_logger;
    }
    push_context,defer_pop local;
    g.options.get_func_args_for_printing = select_for_emission;
    array_add(*g.libraries, .{identifier = "fixture"});
    defer array_free(g.libraries);
    defer array_free(g.global_scope.members);
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    s.info.allocator = s.allocator;
    defer release_generation_operation(*s);
    init_generator_types(*s);

    saved = add_selector_alias(*g, overflow);
    defer saved = null;
    label[0] = #char "K";
    for name: string.["A", "B", "C", "D", "E", "F", "Edit", "Revisit", "G", "H", "I", "J"] {
        f := add_selector_function(*g, name, !overflow);
        if name == "B" f.decl_flags |= .NEEDS_ARGUMENT_WRAPPER;
    }
    globals: Current_Bindings;
    defer current_bindings_dispose(*globals);
    assert(settle_graph_type_dependencies(*s, final_bindings = *globals));
    // Resolving ::Before after A's selector consumes temporary storage.
    // The overflow allocator edits a saved name outside the selector; B
    // must freeze that edit before C reuses the buffer.
    storage: Temporary_Storage_Paged_Alloc;
    if overflow {
        storage.overflow_allocator = .{edit_allocator, null};
        context.temporary_storage = *storage.base;
        bytes[0] = #char "T";
        edit_on_allocation = true;
    }
    defer if overflow reset_temporary_storage();
    assert(prepare_function_bodies(*s, *globals));
    if overflow assert(!edit_on_allocation && bytes[0] == #char "X");
    // B's inner call only formats names; it must not report a missing
    // alias target. C shadows it, then the last six signatures see the
    // renamed global, so those seven notices (and logs) are real.
    assert(s.unsupported_notices == 7);
    current_bindings_dispose(*globals);
    assert(settle_graph_type_dependencies(*s, final_bindings = *globals));
    assert(validate_captured_function_uses(*s, *globals));
    assert(saved.name == "After" && saved.output_name == "K");
    if with_logger assert(selector_logs == 7 && saved.comment.text == "logged");
    else if #compile_time && !overflow assert(s.frozen_declaration_visits < 200);
}

disable_at: Arg_Print_Mode;
disable_selector :: (func: *Function, type: *Function_Type, mode: Arg_Print_Mode) -> [] *Declaration {
    if mode == disable_at {
        context.generator.options.get_func_args_for_printing = null;
        if mode == .INNER_WRAPPER_CALL saved.output_name = "";
    }
    return type.arguments;
}

// The next ordinary signature must use its own publication, not that of
// the last selector. Exercise stale rejection and stale acceptance.
exercise_disabled_selector :: (mode: Arg_Print_Mode) {
    g: Generator;
    g.options.get_func_args_for_printing = disable_selector;
    disable_at = mode;
    array_add(*g.libraries, .{identifier = "fixture"});
    defer array_free(g.libraries);
    defer array_free(g.global_scope.members);
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    s.info.allocator = s.allocator;
    defer release_generation_operation(*s);
    init_generator_types(*s);

    _, alias := add_selector_alias(*g);
    saved = alias;
    defer saved = null;

    // C shadows Before in its own signature only. B leaves it visible,
    // but its inner selector removes the macro's printable name.
    invalid := mode == .INNER_WRAPPER_CALL;
    wrapper := add_selector_function(*g, ifx invalid then "B" else "C", true);
    wrapper.decl_flags |= .NEEDS_ARGUMENT_WRAPPER;
    later := add_selector_function(*g, "Later", true);
    literal: Literal;
    literal.kind = .LITERAL;
    literal.literal_kind = .INTEGER;
    literal.raw_value = "13";
    target: Type_Cast;
    target.kind = .TYPE_CAST;
    target.type_name = alias.name;
    target.operand = cast(*Expression) *literal;
    later.type.type_of_function.arguments[0].expression = cast(*Expression) *target;

    globals: Current_Bindings;
    defer current_bindings_dispose(*globals);
    assert(settle_graph_type_dependencies(*s, final_bindings = *globals));
    local := context;
    local.generator = *g;
    selector_logs = 0;
    if invalid local.logger = selector_logger;
    push_context,defer_pop local;
    accepted := prepare_function_bodies(*s, *globals);
    assert(!g.options.get_func_args_for_printing);
    assert(accepted == !invalid);
    if invalid assert(selector_logs == 1 && s.unsupported_notices == 1);
    else assert(info_of(*s, alias).macro_publication == .PUBLISHED_TYPE);
}

// The receiver leads back to the record and hence all its methods. The
// methods aren't C name lookup roots, but their arguments have frozen text.
exercise_method_selection :: (with_selector: bool) {
    g: Generator;
    if with_selector g.options.get_func_args_for_printing = select_for_emission;
    array_add(*g.libraries, .{identifier = "fixture"});
    defer array_free(g.libraries);
    defer array_free(g.global_scope.members);
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    s.info.allocator = s.allocator;
    s.c_integer_profile.char_bits = 8;
    s.c_integer_profile.pointer_width = 64;
    s.c_integer_profile.pointer_alignment = 8;
    defer release_generation_operation(*s);
    init_generator_types(*s);

    owner: Struct;
    owner.kind = .STRUCT;
    owner.name = "Window";
    owner.output_name = owner.name;
    defer array_free(owner.declarations);
    record: CType;
    owner.type = *record;
    record.type_of_struct = *owner;
    record.size = 4;
    record.alignment = 4;
    field: Declaration;
    field.kind = .DECLARATION;
    field.name = "width";
    field.output_name = field.name;
    field.type = g.type_def_s32;
    field.parent = cast(*Declaration) *owner;
    array_add(*owner.declarations, *field);
    receiver: CType;
    receiver.pointer_to = *record;
    receiver.size = 8;
    receiver.alignment = 8;
    indirect := receiver;
    indirect.pointer_to = *receiver;
    array_add(*g.global_scope.members, cast(*Declaration) *owner);
    for 0..15 {
        f := New(Function);
        f.kind = .FUNCTION;
        f.parent = cast(*Declaration) *owner;
        f.name = "Draw";
        f.output_name = f.name;
        f.library_index = 0;
        f.type = New(CType);
        t := New(Function_Type);
        f.type.type_of_function = t;
        t.return_type = g.type_def_void;
        arg := New(Declaration);
        arg.kind = .DECLARATION;
        arg.parent = cast(*Declaration) f;
        arg.name = "self";
        arg.type = *receiver;
        if !with_selector {
            // Only the first signature captures a body by value. Alternate
            // direct and indirect pointers to exercise both admission paths.
            if it == 0 t.return_type = *record;
            if it % 2 == 1 arg.type = *indirect;
        }
        array_add(*t.arguments, arg);
        array_add(*owner.declarations, cast(*Declaration) f);
    }
    globals: Current_Bindings;
    defer current_bindings_dispose(*globals);
    assert(settle_graph_type_dependencies(*s, final_bindings = *globals));
    before := s.prepared_records.count;
    may_reenter := draft_can_call_user_code(*s);
    assert(prepare_function_bodies(*s, *globals));
    if #compile_time assert(s.frozen_declaration_visits < 100);
    if !with_selector && !may_reenter assert(s.prepared_records.count <= before + 2);

    // Admission shares one pointee layout; the by-value capture is separate.
    current_bindings_dispose(*globals);
    assert(settle_graph_type_dependencies(*s, final_bindings = *globals));
    before = s.prepared_records.count;
    may_reenter = draft_can_call_user_code(*s);
    assert(validate_captured_function_uses(*s, *globals, may_reenter));
    if !may_reenter assert(s.prepared_records.count <= before + (ifx with_selector then 1 else 2));
}

exercise :: () {
    exercise_method_selection(true);
    exercise_method_selection(false);
    exercise_wrapper_selection();
    exercise_selector(false);
    exercise_selector(true);
    exercise_selector(false, overflow = true);
    exercise_disabled_selector(.FOREIGN_DECLARATION);
    exercise_disabled_selector(.OUTER_WRAPPER);
    exercise_disabled_selector(.INNER_WRAPPER_CALL);
    g: Generator;
    g.options.visitor = edit;
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    s.info.allocator = s.allocator;
    defer release_generation_operation(*s);
    root = *g.global_scope;
    defer array_free(g.global_scope.members);
    a, b, c, d, e: Declaration;
    a.name = "First";
    b.name = "Second";
    c.name = "Third";
    d.name = "Fourth";
    e.name = "Fifth";
    array_add(*g.global_scope.members, *a, *b, *c, *d, *e);
    label[0] = #char "R";
    label[1] = #char "7";
    literal.raw_value = .{1, label.data+1};
    replacement = New(Declaration);
    replacement.name = .{1, label.data};
    visited := visit_declarations(*s);
    assert(visited && s.success);
    assert(replacement.output_name == "Z");
    saved = null;
    replacement = null;
    literal.raw_value = "";
    root = null;
}

// A fresh type edge reaches an existing recursive type. The
// second edit must be frozen before the same buffer is recycled again.
bytes: [1]u8;
detached: *Struct;
edit_on_allocation: bool;

edit_allocator :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if edit_on_allocation && (mode == .ALLOCATE || mode == .RESIZE) {
        edit_on_allocation = false;
        saved.output_name = .{1, bytes.data};
    }
    return default_allocator_proc(mode, size, old_size, memory, data);
}

replace_type :: (d: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if d.name == "B" {
        bytes[0] = #char "T";
        t := New(CType);
        t.unsupported_spelling = .{1, bytes.data};
        t.pointer_to = saved.type;
        d.type = t;
        edit_on_allocation = true;
    } else if d.name == "C" {
        bytes[0] = #char "A";
        d.output_name = .{1, bytes.data};
    } else if d.name == "D" {
        // B replaced the only edge to this record. A change tag is not
        // proof that its text still belongs to the graph.
        detached.output_name = .{1, bytes.data};
    } else if d.name != "A" {
        // As when matching a typedef to an enum, each callback edits
        // another root, not the declaration being visited.
        bytes[0] = #char "!";
        if d.name != "E" assert(saved.comment.text == "R");
        bytes[0] = #char "R";
        saved.comment.text = .{1, bytes.data};
    }
    return .RECURSE;
}

exercise_incremental :: (custom_allocator: bool) {
    g: Generator;
    g.options.visitor = replace_type;
    s: Generator_State;
    s.generator = *g;
    s.allocator = context.allocator;
    if custom_allocator s.allocator = .{edit_allocator, null};
    s.info.allocator = s.allocator;
    defer release_generation_operation(*s);
    defer array_free(g.global_scope.members);
    shared := New(CType);
    shared.pointer_to = shared;
    for name: string.["A", "B", "C", "D", "E", "F", "G", "H"] {
        d := New(Declaration);
        d.name = name;
        d.type = shared;
        d.kind = .DECLARATION;
        array_add(*g.global_scope.members, d);
    }
    saved = g.global_scope.members[0];
    detached_record: Struct;
    detached = *detached_record;
    detached.kind = .STRUCT;
    initial: CType;
    initial.type_of_struct = detached;
    g.global_scope.members[1].type = *initial;
    edit_on_allocation = false;
    visited := visit_declarations(*s);
    assert(visited && s.success);
    assert(g.global_scope.members[1].type.unsupported_spelling == "T");
    assert(g.global_scope.members[2].output_name == "A");
    assert(detached.output_name.data == bytes.data);
    detached = null;
    if custom_allocator {
        assert(saved.output_name == "T");
    } else if #compile_time {
        // Bound actual work without depending on the exact number of
        // conservative invalidations when an input first becomes ready.
        assert(s.frozen_declaration_visits < 32);
    }
    saved = null;
    edit_on_allocation = false;
}

#run {
    exercise();
    exercise_incremental(false);
    exercise_incremental(true);
    print("callback edits retained\n");
}
main :: () {
    exercise();
    exercise_incremental(false);
    exercise_incremental(true);
    print("callback edits retained\n");
}
