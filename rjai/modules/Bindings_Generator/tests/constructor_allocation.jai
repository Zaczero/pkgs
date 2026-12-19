// Construction, source-input, and allocation-ownership controls for the
// generator's private graph boundary.
// Loading the module here avoids adding a public testing API.
#load "../module.jai";

Receipt :: struct {
    address: *void;
    live: bool;
}

Fault_Heap :: struct {
    backing: Allocator;
    receipts: [4096] Receipt;
    receipt_count: s64;
    attempts: s64;
    fail_at: s64;
    failures: s64;
    errors: s64;
    wrong_free: bool;
}

fault_allocator :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void {
    heap := cast(*Fault_Heap) allocator_data;
    if mode == .ALLOCATE || mode == .RESIZE {
        heap.attempts += 1;
        if heap.fail_at && heap.attempts == heap.fail_at {
            heap.failures += 1;
            return null;
        }
        result := heap.backing.proc(mode, size, old_size, old_memory, heap.backing.data);
        assert(result != null);
        if mode == .RESIZE && old_memory retire_receipt(heap, old_memory);
        assert(heap.receipt_count < heap.receipts.count);
        heap.receipts[heap.receipt_count] = .{result, true};
        heap.receipt_count += 1;
        return result;
    }
    if mode == .FREE && old_memory retire_receipt(heap, old_memory);
    return heap.backing.proc(mode, size, old_size, old_memory, heap.backing.data);
}

retire_receipt :: (heap: *Fault_Heap, address: *void) {
    for *heap.receipts {
        if it.live && it.address == address {
            it.live = false;
            return;
        }
    }
    heap.wrong_free = true;
}

is_live :: (heap: *Fault_Heap, address: *void) -> bool {
    for heap.receipts if it.live && it.address == address return true;
    return false;
}

live_count :: (heap: *Fault_Heap) -> s64 {
    count: s64;
    for heap.receipts if it.live count += 1;
    return count;
}

release_caller_heap :: (heap: *Fault_Heap) {
    assert(!heap.wrong_free);
    for *heap.receipts {
        if it.live {
            heap.backing.proc(.FREE, 0, 0, it.address, heap.backing.data);
            it.live = false;
        }
    }
    assert(live_count(heap) == 0);
}

mark_private :: (heap: *Fault_Heap, marks: *[4096]bool, address: *void) {
    if !address return;
    for receipt, index: heap.receipts {
        if receipt.live && receipt.address == address {
            marks.*[index] = true;
            return;
        }
    }
    assert(false, "private storage was not allocated by the captured owner");
}

mark_private_name_map :: (heap: *Fault_Heap, marks: *[4096]bool, map: *Name_Map) {
    mark_private(heap, marks, map.keys.data);
    mark_private(heap, marks, map.values.data);
    mark_private(heap, marks, map.occupied.data);
}

mark_private_custody :: (heap: *Fault_Heap, marks: *[4096]bool, node: *Graph_String_Custody) {
    if !node return;
    mark_private(heap, marks, node);
    mark_private_custody(heap, marks, node.left);
    mark_private_custody(heap, marks, node.right);
}

mark_private_address_map :: (heap: *Fault_Heap, marks: *[4096]bool, map: *Address_Map) {
    mark_private(heap, marks, map.keys.data);
    mark_private(heap, marks, map.values.data);
}

record_error :: (message: string, data: *void, info: Log_Info) {
    heap := cast(*Fault_Heap) data;
    if info.common_flags & .ERROR {
        heap.errors += 1;
        assert(begins_with(message, "Bindings_Generator:"));
    }
}

assert_stopped :: (operation: *Generator_State, heap: *Fault_Heap) {
    assert(!operation.success);
    assert(heap.failures == 1 && heap.errors == 1);
    before := heap.attempts;
    assert(!new_graph_object(operation, CType));
    assert(!pointer_type(operation, operation.generator.type_def_s32));
    assert(!new_graph_object(operation, Literal));
    report_error(operation, "Bindings_Generator: second failure must not replace the first.");
    assert(heap.attempts == before && heap.errors == 1);
}

test_canonical_new_failure_and_success :: () {
    failed_heap: Fault_Heap;
    failed_heap.backing = context.allocator;
    failed_heap.fail_at = 1;
    defer release_caller_heap(*failed_heap);
    failed_generator: Generator;
    failed_operation: Generator_State;
    failed_operation.generator = *failed_generator;
    failed_operation.allocator = .{fault_allocator, *failed_heap};
    push_context context {
        context.logger = record_error;
        context.logger_data = *failed_heap;
        init_generator_types(*failed_operation);
        assert_stopped(*failed_operation, *failed_heap);
        assert(failed_heap.attempts == 1);
    }
    release_generation_operation(*failed_operation);
    assert(!failed_heap.wrong_free);

    success_heap: Fault_Heap;
    success_heap.backing = context.allocator;
    defer release_caller_heap(*success_heap);
    owner := Allocator.{fault_allocator, *success_heap};
    generator: Generator;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = owner;
    push_context context {
        context.logger = record_error;
        context.logger_data = *success_heap;
        // Ambient allocation differs: constructors must use their owner.
        init_generator_types(*operation);
        assert(operation.success && success_heap.errors == 0);
        assert(generator.type_def_void.size == 0);
        assert(generator.type_def_bool.size == 1);
        assert(generator.type_def_s32.number_flags == (Number_Flags._32BIT | .SIGNED));
        assert(generator.type_def_float64.size == 8);
        assert(generator.type_def_jai_string.size == 16);
        assert(generator.type_def_va_list.unsupported_spelling == "va_list");
        assert(success_heap.attempts > 0);
    }
    release_generation_operation(*operation);
    assert(!operation.graph_text_custody && !success_heap.wrong_free);
    assert(is_live(*success_heap, generator.type_def_s32));
}

// Terminal text must outlive the private operation only on successful
// publication. Neither the old callback value nor its backing is ours.
test_draft_literal_transfer :: (publish: bool) {
    heap: Fault_Heap;
    heap.backing = context.allocator;
    defer release_caller_heap(*heap);
    operation: Generator_State;
    operation.allocator = .{fault_allocator, *heap};
    draft: Generation_Draft;
    init_generation_draft(*operation, *draft);
    previous: Literal;
    previous.raw_value = "7";
    declaration: Declaration;
    declaration.expression = cast(*Expression) *previous;
    byte: u8 = #char "9";
    assert(stage_macro_scalar_literal(*operation, *declaration, .INTEGER, .{1, *byte}, *draft));
    byte = #char "0";
    assert(declaration.expression == cast(*Expression) *previous);
    if publish publish_generation_draft(*operation, *draft);
    dispose_generation_draft(*operation, *draft);
    release_generation_operation(*operation);
    assert(previous.raw_value == "7");
    if publish {
        literal := cast(*Literal) declaration.expression;
        assert(is_live(*heap, literal) && is_live(*heap, literal.raw_value.data));
        assert(literal.raw_value == "9");
    } else {
        assert(declaration.expression == cast(*Expression) *previous);
        assert(live_count(*heap) == 0);
    }
}

test_comment_transfer :: () {
    // Reject the text allocation and then its custody record independently.
    for fail_at: 0..2 {
        heap: Fault_Heap;
        heap.backing = context.allocator;
        heap.fail_at = fail_at;
        defer release_caller_heap(*heap);
        generator: Generator;
        operation: Generator_State;
        operation.generator = *generator;
        operation.allocator = .{fault_allocator, *heap};
        push_context context {
            context.logger = record_error;
            context.logger_data = *heap;
            text := clean_comment(*operation, " \tfirst \r\n\t next\t\r\n  \r\n\t\rkeep\n");
            if fail_at {
                assert_stopped(*operation, *heap);
                assert(!text && !operation.graph_text_custody && !live_count(*heap));
            } else {
                assert(operation.success && text == " \tfirst\nnext\n\n\rkeep\n");
                assert(is_live(*heap, text.data));
                // Saved graph edits, including a final empty line, print verbatim.
                text[2] = #char "F";
                builder: String_Builder;
                defer free_buffers(*builder);
                print_comment(*operation, *builder, .{text}, "  ");
                output := builder_to_string(*builder);
                defer free(output.data);
                assert(output == "   \tFirst\n  next\n  \n  \rkeep\n  \n");
            }
            release_generation_operation(*operation);
            if !fail_at assert(is_live(*heap, text.data));
        }
    }
}

test_source_input_reuses_its_immutable_demand :: () {
    heap: Fault_Heap;
    heap.backing = context.allocator;
    defer release_caller_heap(*heap);
    generator: Generator;
    declaration: Declaration;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = .{fault_allocator, *heap};
    operation.owned_strings.allocator = operation.allocator;
    operation.evaluation_sources.allocator = operation.allocator;
    operation.parsed_demands.allocator = operation.allocator;
    operation.info.allocator = operation.allocator;
    operation.parse.source_tokens.allocator = operation.allocator;
    operation.c_integer_profile.char_bits = 8;
    operation.c_integer_profile.signed_int_type = .{
        rank = .INT, rank_known = true, width = 32, is_signed = true,
    };
    operation.c_integer_profile.unsigned_int_type = .{
        rank = .INT, rank_known = true, width = 32,
    };
    operation.c_integer_profile.signed_long_long_type = .{
        rank = .LONG_LONG, rank_known = true, width = 64, is_signed = true,
    };
    operation.c_integer_profile.unsigned_long_long_type = .{
        rank = .LONG_LONG, rank_known = true, width = 64,
    };

    tokens := Macro_Token.[
        .{kind = .Literal, text = "1"},
        .{kind = .Punctuation, text = "+"},
        .{kind = .Literal, text = "2"},
    ];
    info := register_declaration(*operation, *declaration);
    info.source_tokens = append_c_source_tokens(*operation, tokens);
    info.has_source_input = true;
    info.source_context.integer_profile = *operation.c_integer_profile;
    info.source_context.file_name = "source-input.h";
    info.source_context.semantic_owner = *declaration;
    assert(operation.parse.source_tokens.count == tokens.count);
    assert(operation.parse.source_tokens.data != tokens.data);
    for tokens {
        assert(operation.parse.source_tokens[it_index].kind == it.kind);
        assert(operation.parse.source_tokens[it_index].text == it.text);
    }

    bindings: Current_Bindings;
    binding_result := current_bindings_build(
        *bindings, generator.global_scope.members, operation.allocator,
        *generator,
    );
    assert(binding_result.succeeded);
    first := evaluate_c_source_initializer(*operation, *declaration, *bindings);
    assert(first.status == .VALUE && first.value.bits == 3);
    demand := first.parsed_demand;
    assert(demand && info.source_demand == demand);
    assert(demand.source_signature == first.source_signature);
    assert(demand.root.value < demand.nodes.count);
    assert(demand.nodes.count == demand.node_types.count);
    assert(cast(*void) demand.nodes.data != cast(*void) operation.parse.source_tokens.data);
    assert(demand.nodes[0].text.data != operation.parse.source_tokens[0].text.data);
    root := demand.nodes[demand.root.value];
    assert(root.kind == .BINARY && root.text == "+");
    assert(root.left.value < demand.nodes.count && root.right.value < demand.nodes.count);
    assert(demand.nodes[root.left.value].text == "1");
    assert(demand.nodes[root.right.value].text == "2");

    source_token_storage := operation.parse.source_tokens.data;
    demand_was_live := is_live(*heap, demand);
    tokens_were_live := is_live(*heap, source_token_storage);
    second := evaluate_c_source_initializer(*operation, *declaration, *bindings);
    assert(second.status == .VALUE && second.value.bits == 3);
    assert(second.parsed_demand == demand);

    // An initializer's value can stay constant while its captured meaning changes.
    declaration.output_name = "renamed";
    renamed := evaluate_c_source_initializer(*operation, *declaration, *bindings);
    assert(renamed.status == .VALUE && renamed.value.bits == 3);
    assert(renamed.source_signature != first.source_signature);
    assert(demand.nodes[root.left.value].text == "1");

    // Force overflow storage for the signature of a closed expression.
    view := c_parsed_demand_read_view(demand);
    file: [STRING_BUILDER_BUFFER_SIZE]u8;
    view.source_context.file_name = .{file.count, file.data};
    heap.fail_at = heap.attempts + 1;
    push_context context {
        context.logger = record_error;
        context.logger_data = *heap;
        signature := c_parsed_demand_semantic_signature(*operation, "", tokens, view);
        assert(!signature);
        assert_stopped(*operation, *heap);
    }

    current_bindings_dispose(*bindings);
    release_generation_operation(*operation);
    assert(!heap.wrong_free);
    assert(demand_was_live && tokens_were_live);
    assert(!is_live(*heap, demand) && !is_live(*heap, source_token_storage));
}

test_source_policy_orders_constructed_and_multiple_pragmas :: () {
    heap: Fault_Heap;
    heap.backing = context.allocator;
    defer release_caller_heap(*heap);
    generator: Generator;
    generator.options.os = .LINUX;
    generator.options.cpu = .X64;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = .{fault_allocator, *heap};
    operation.owned_strings.allocator = operation.allocator;
    operation.cursor_lists.allocator = operation.allocator;
    operation.parse.macro_definitions.allocator = operation.allocator;
    operation.parse.macro_definition_by_name.allocator = operation.allocator;
    operation.parse.effective_macros.allocator = operation.allocator;
    operation.parse.effective_macro_by_name.allocator = operation.allocator;
    operation.parse.source_tokens.allocator = operation.allocator;
    operation.parse.source_policy_files.allocator = operation.allocator;
    operation.parse.source_policy_by_file.allocator = operation.allocator;

    loaded, load_error := load_libclang();
    assert(loaded, load_error);
    operation.index = clang_createIndex(0, 0);
    assert(operation.index != null);
    filename := "/__jai_bindings_source_policy_controls.c";
    source := #string SOURCE
#define PRAGMA_TEXT_FAST "clang fp contract(fast)"
#define POLICY_PAIR _Pragma(PRAGMA_TEXT_FAST) _Pragma("clang fp push")
void policy(void) {
    _Pragma("clang\f fp contract(on)") _Pragma("clang fp contract(off)")
    POLICY_PAIR
    _Pragma("clang fp pop")
    _Pragma("clang diagnostic push")
    _Pragma("clang diagnostic pop")
    _Pragma("vendor_unrecognized_policy")
}
        SOURCE;
    unsaved: CXUnsavedFile;
    unsaved.Filename = operation_c_string(*operation, filename);
    unsaved.Contents = operation_c_string(*operation, source);
    unsaved.Length = cast(u64) source.count;
    args: [..] *u8;
    args.allocator = operation.allocator;
    array_add(*args, operation_c_string(*operation, "-x"));
    array_add(*args, operation_c_string(*operation, "c"));
    array_add(*args, operation_c_string(*operation, "-std=c11"));
    assert(operation.success && unsaved.Filename && unsaved.Contents);
    operation.parse.unit = clang_parseTranslationUnit(
        operation.index, unsaved.Filename, args.data, cast(s32) args.count,
        *unsaved, 1,
        cast(u32) CXTranslationUnit_DetailedPreprocessingRecord,
    );
    array_free(args);
    assert(operation.parse.unit != null);
    operation.parse.main_file_name = copy_operation_string(*operation, filename);
    assert(operation.success);

    roots: [..] string;
    roots.allocator = operation.allocator;
    defer array_free(roots);
    assert(capture_source_execution_policy(*operation, *roots));
    saw_fast_text := false;
    for roots {
        if it == "PRAGMA_TEXT_FAST" saw_fast_text = true;
    }
    assert(saw_fast_text);

    reparse_status := clang_reparseTranslationUnit(
        operation.parse.unit,
        1,
        *unsaved,
        clang_defaultReparseOptions(operation.parse.unit),
    );
    assert(reparse_status == 0);
    assert(source_policy_rebind_files(*operation));
    assert(collect_macro_definitions(
        *operation, children_of(*operation, clang_getTranslationUnitCursor(operation.parse.unit)),
    ));

    for name: string.["PRAGMA_TEXT_FAST"] {
        definition := cast(*Macro_Definition_Input) map_find(
            *operation.parse.macro_definition_by_name, name,
        );
        assert(definition && !definition.function_like);
        macro: Effective_Macro;
        macro.name = name;
        macro.cursor = definition.cursor;
        macro.user_definition = definition.user_definition;
        array_add(*operation.parse.effective_macros, macro);
    }
    for * operation.parse.effective_macros {
        if !map_set(*operation.parse.effective_macro_by_name, it.name, it) {
            assert(false, "could not index source-policy test macros");
        }
    }
    assert(capture_effective_macro_tokens(*operation));
    assert(source_policy_resolve_pragma_operators(*operation));
    assert(source_policy_mark_expanded_pragma_macros(
        *operation, clang_getTranslationUnitCursor(operation.parse.unit),
    ));

    assert(operation.parse.source_policy_files.count == 1);
    policy_file := operation.parse.source_policy_files[0];
    // Clang exposes the direct operators as macro expansions with no
    // definition. Their scanned effects (including no-ops) are definitive.
    assert(policy_file.directives.count == 6);
    for i: 0..4 {
        assert(!policy_file.directives[i].fp_unknown);
        assert(!policy_file.directives[i].charset_unknown);
    }
    unknown := policy_file.directives[5];
    assert(unknown.fp_unknown && unknown.charset_unknown);
    assert((policy_file.directives[0].fp_set & .FP_CONTRACT) == .FP_CONTRACT);
    assert((policy_file.directives[1].fp_clear & .FP_CONTRACT) == .FP_CONTRACT);
    assert((policy_file.directives[2].fp_set & .FP_CONTRACT) == .FP_CONTRACT);
    assert(policy_file.directives[3].fp_push);
    assert(policy_file.directives[4].fp_pop);
    known := source_policy_state_at_file(*operation, policy_file, unknown.offset);
    assert(!known.fp_unknown && !known.charset_unknown);
    assert((known.fp_flags & .FP_CONTRACT) == .FP_CONTRACT);
    final_state := source_policy_state_at_file(*operation, policy_file, U32_MAX);
    assert(final_state.fp_unknown && final_state.charset_unknown);

    release_generation_operation(*operation);
    assert(!heap.wrong_free);
}

test_pointer_allocation_and_append :: () {
    for failed_position: 0..1 {
        heap: Fault_Heap;
        heap.backing = context.allocator;
        heap.fail_at = failed_position;
        defer release_caller_heap(*heap);
        generator: Generator;
        scalar: CType;
        scalar.size = 4;
        operation: Generator_State;
        operation.generator = *generator;
        operation.allocator = .{fault_allocator, *heap};
        operation.c_integer_profile.char_bits = 8;
        operation.c_integer_profile.pointer_width = 64;
        operation.c_integer_profile.pointer_alignment = 8;
        pointers: [..] *CType;
        push_context context {
            context.logger = record_error;
            context.logger_data = *heap;
            pointer := pointer_type(*operation, *scalar);
            if failed_position {
                assert(!pointer && pointers.count == 0);
                assert_stopped(*operation, *heap);
            } else {
                assert(pointer && pointer.pointer_to == *scalar);
                add_graph_items(*operation, *pointers, pointer);
                assert(pointers.count == 1 && pointers[0] == pointer);
                assert(pointer.pointer_to == *scalar && pointer.size == 8);
                assert(pointers.allocator.proc == fault_allocator && pointers.allocator.data == *heap);
            }
        }
        release_generation_operation(*operation);
        if pointers.count assert(is_live(*heap, pointers[0]));
        array_free(pointers);
        assert(!heap.wrong_free);
    }
}

test_authored_jai_integer_atoms :: () {
    // Jai integer atoms use Jai literal syntax rather than C suffix rules.
    generation: Generator_State;
    generation.c_integer_profile.signed_long_long_type = C_Integer_Type.{
        rank = .LONG_LONG, rank_known = true, width = 64, is_signed = true,
    };
    generation.c_integer_profile.unsigned_long_long_type = C_Integer_Type.{
        rank = .LONG_LONG, rank_known = true, width = 64,
    };
    signed_context := *generation.c_integer_profile.signed_long_long_type;
    unsigned_context := *generation.c_integer_profile.unsigned_long_long_type;

    leading_zero := parse_authored_integer_atom(*generation, "012", signed_context);
    assert(leading_zero.status == .VALUE && leading_zero.value.bits == 12);
    maximum_u64 := parse_authored_integer_atom(
        *generation, "18446744073709551615", unsigned_context,
    );
    assert(maximum_u64.status == .VALUE && maximum_u64.value.bits == U64_MAX);
    binary_separators := parse_authored_integer_atom(
        *generation, "0b10_11", unsigned_context,
    );
    assert(binary_separators.status == .VALUE && binary_separators.value.bits == 11);
    signed_minimum := parse_authored_integer_atom(
        *generation, "(-9223372036854775807 - 1)", signed_context,
    );
    assert(signed_minimum.status == .VALUE
        && c_integer_signed_value(signed_minimum.value) == S64_MIN);
    c_suffix := parse_authored_integer_atom(*generation, "5UL", unsigned_context);
    assert(c_suffix.status == .INVALID);
}

test_callback_raw_value_cannot_exceed_owned_storage :: () {
    generator: Generator;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = context.allocator;
    operation.info.allocator = operation.allocator;
    generator.global_scope.members.allocator = operation.allocator;
    heap: Fault_Heap;
    heap.backing = context.allocator;

    literal := new_graph_object(*operation, Literal);
    macro := new_graph_object(*operation, Declaration);
    assert(literal && macro);
    assert(set_graph_raw_value(*operation, literal, "abc"));
    literal.raw_value.count += 1;
    macro.kind = .MACRO_DEFINITION;
    macro.expression = cast(*Expression) literal;
    add_graph_items(*operation, *generator.global_scope.members, macro);

    callback_context := context;
    callback_context.logger = record_error;
    callback_context.logger_data = *heap;
    push_context callback_context {
        assert(!freeze_callback_literal_text(*operation));
    }
    assert(!operation.success && heap.errors == 1);
    raw := literal.raw_value;
    release_generation_operation(*operation);
    free(raw.data, context.allocator);
    free(literal, context.allocator);
    free(macro, context.allocator);
    array_free(generator.global_scope.members);
    assert(!heap.wrong_free);
}

test_library_construction :: () {
    heap: Fault_Heap;
    heap.backing = context.allocator;
    defer release_caller_heap(*heap);
    generator: Generator;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = .{fault_allocator, *heap};
    operation.owned_strings.allocator = operation.allocator;
    operation.library_symbols.allocator = operation.allocator;
    library: Library;
    library.filename = "37-constructor-allocation-absent";
    push_context context {
        context.logger = record_error;
        context.logger_data = *heap;
        add_library(*operation, *library, .[], false);
        assert(operation.success && heap.errors == 0);
        assert(generator.libraries.count == 1 && operation.library_symbols.count == 1);
        assert(generator.libraries[0].identifier == "_37_constructor_allocation_absent");
        assert(!generator.libraries[0].path);
    }
    release_generation_operation(*operation);
    assert(is_live(*heap, generator.libraries.data));
    assert(is_live(*heap, generator.libraries[0].identifier.data));
    assert(!heap.wrong_free);
}

seen_record, seen_enum, seen_function, seen_array, seen_pointer, seen_macro: bool;

record_constructed :: (decl: *Declaration, parent: *Declaration) -> Declaration_Visit_Result {
    if decl.name == "Fault_Record" {
        seen_record = true;
        record := cast(*Struct) decl;
        assert(record.declarations.count == 2);
        assert(record.declarations[0].type.array_num_elements == 3);
        assert(record.declarations[1].type.pointer_to != null);
        seen_array = true;
        seen_pointer = true;
    }
    if decl.name == "Fault_Enum" {
        seen_enum = true;
        assert((cast(*Enum) decl).enumerates.count == 2);
    }
    if decl.name == "fault_function" {
        seen_function = true;
        assert(decl.type.type_of_function.arguments.count == 2);
    }
    if decl.name == "FAULT_EXPRESSION" seen_macro = true;
    return .RECURSE;
}

test_reached_constructors :: () {
    options: Generate_Bindings_Options;
    array_add(*options.source_files, "include/constructor_allocation.h");
    defer array_free(options.source_files);
    options.add_generator_command = false;
    options.generate_library_declarations = false;
    options.generate_compile_time_struct_checks = false;
    options.strip_flags = 0;
    // Warm the process-owned include cache outside the fault domain.
    get_default_system_include_paths();
    loaded, error := load_libclang();
    assert(loaded, error);
    canonical_heap: Fault_Heap;
    canonical_heap.backing = context.allocator;
    defer release_caller_heap(*canonical_heap);
    canonical_generator: Generator;
    canonical_operation: Generator_State;
    canonical_operation.generator = *canonical_generator;
    canonical_operation.allocator = .{fault_allocator, *canonical_heap};
    init_generator_types(*canonical_operation);
    assert(canonical_operation.success);
    {
        heap: Fault_Heap;
        heap.backing = context.allocator;
        defer release_caller_heap(*heap);
        seen_record = false;
        seen_enum = false;
        seen_function = false;
        seen_array = false;
        seen_pointer = false;
        seen_macro = false;
        sentinel: Generator;
        generator := canonical_generator;
        generator.options = options;
        operation: Generator_State;
        operation.generator = *generator;
        operation.allocator = .{fault_allocator, *heap};
        operation.owned_strings.allocator = operation.allocator;
        operation.cursor_lists.allocator = operation.allocator;
        operation.parse.macros.allocator = operation.allocator;
        push_context context {
            context.generator = *sentinel;
            context.allocator = operation.allocator;
            context.logger = record_error;
            context.logger_data = *heap;
            ok := parse_source_files(*operation);
            assert(context.generator == *sentinel);
            assert(ok && operation.success && heap.errors == 0);
            for generator.global_scope.members {
                record_constructed(it, null);
                assert(is_live(*heap, it));
            }
            assert(seen_record && seen_enum && seen_function && seen_array && seen_pointer && seen_macro);
            expected_unit = operation.parse.unit;
            expected_index = operation.index;
            disposed_unit = false;
            disposed_index = false;
            private_marks: [4096]bool;
            live_before: [4096]bool;
            for receipt, index: heap.receipts live_before[index] = receipt.live;
            for operation.owned_strings mark_private(*heap, *private_marks, it.data);
            mark_private(*heap, *private_marks, operation.owned_strings.data);
            for operation.cursor_lists mark_private(*heap, *private_marks, it.data);
            mark_private(*heap, *private_marks, operation.cursor_lists.data);
            mark_private(*heap, *private_marks, operation.parse.macros.data);
            mark_private(*heap, *private_marks, operation.parse.macro_definitions.data);
            mark_private(*heap, *private_marks, operation.parse.effective_macros.data);
            mark_private(*heap, *private_marks, operation.parse.source_tokens.data);
            mark_private(*heap, *private_marks, operation.parse.float_lexical_queries.data);
            mark_private(*heap, *private_marks, operation.parse.source_policy_files.data);
            mark_private(*heap, *private_marks, operation.parse.source_types.rows.data);
            mark_private(*heap, *private_marks, operation.parse.source_types.enum_values.data);
            mark_private(*heap, *private_marks, operation.parse.source_types.values.data);
            for demand: operation.parsed_demands {
                mark_private(*heap, *private_marks, demand);
                mark_private(*heap, *private_marks, demand.nodes.data);
                mark_private(*heap, *private_marks, demand.node_types.data);
            }
            mark_private(*heap, *private_marks, operation.parsed_demands.data);
            mark_private(*heap, *private_marks, operation.evaluation_sources.data);
            mark_private(*heap, *private_marks, operation.private_pointer_types.data);
            mark_private(*heap, *private_marks, operation.library_symbols.data);
            for policy_file: operation.parse.source_policy_files {
                mark_private(*heap, *private_marks, policy_file);
                mark_private(*heap, *private_marks, policy_file.skipped_ranges.data);
                mark_private(*heap, *private_marks, policy_file.directives.data);
                mark_private(*heap, *private_marks, policy_file.includes.data);
                mark_private(*heap, *private_marks, policy_file.history.data);
                mark_private(*heap, *private_marks, policy_file.pragma_operators.data);
                mark_private(*heap, *private_marks, policy_file.pragma_macros.data);
            }
            for symbol_map: operation.library_symbols
                mark_private_name_map(*heap, *private_marks, *symbol_map);
            for operation.info.keys {
                if !it continue;
                info := cast(*Declaration_Info) operation.info.values[it_index];
                mark_private(*heap, *private_marks, info);
                snapshot := info.source_projection_snapshot;
                if snapshot {
                    mark_private(*heap, *private_marks, snapshot);
                    mark_private(*heap, *private_marks, snapshot.nodes.data);
                    mark_private(*heap, *private_marks, snapshot.children.data);
                    mark_private_address_map(*heap, *private_marks, *snapshot.by_expression);
                }
            }
            mark_private(*heap, *private_marks, operation.info.keys.data);
            mark_private(*heap, *private_marks, operation.info.values.data);
            mark_private(*heap, *private_marks, operation.parse.placed.keys.data);
            mark_private(*heap, *private_marks, operation.parse.placed.values.data);
            mark_private_address_map(*heap, *private_marks, *operation.parse.source_policy_by_file);
            mark_private_address_map(*heap, *private_marks, *operation.parse.placed);
            mark_private_name_map(*heap, *private_marks, *operation.parse.source_types.by_qualified_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.source_types.by_tag_qualified_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.source_types.enum_values_by_qualified_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.source_types.pending_values_by_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.source_types.values_by_qualified_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.macro_definition_by_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.effective_macro_by_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.float_query_by_token);
            mark_private_custody(*heap, *private_marks, operation.graph_text_custody);
            mark_private_name_map(*heap, *private_marks, *operation.parse.by_usr);
            mark_private_name_map(*heap, *private_marks, *operation.parse.by_c_name);
            mark_private_name_map(*heap, *private_marks, *operation.parse.claimed_comments);
            // Observe disposal of the retained unit and index, not transient
            // profile queries which parse_source_files has already released.
            real_dispose_unit = clang_disposeTranslationUnit;
            real_dispose_index = clang_disposeIndex;
            clang_disposeTranslationUnit = observe_dispose_unit;
            clang_disposeIndex = observe_dispose_index;
            defer {
                clang_disposeTranslationUnit = real_dispose_unit;
                clang_disposeIndex = real_dispose_index;
            }
            cleanup_context = context;
            release_generation_operation(*operation);
            assert(disposed_unit == (expected_unit != null));
            assert(disposed_index == (expected_index != null));
            // Public graph backing survives; private ledger backing does not.
            if generator.global_scope.members.count {
                assert(is_live(*heap, generator.global_scope.members.data));
            }
            for receipt, index: heap.receipts {
                if private_marks[index] assert(!receipt.live);
                else assert(receipt.live == live_before[index]);
            }
            assert(!heap.wrong_free);
        }
    }
}

real_dispose_unit: type_of(clang_disposeTranslationUnit);
real_dispose_index: type_of(clang_disposeIndex);
expected_unit: CXTranslationUnit;
expected_index: CXIndex;
disposed_unit, disposed_index: bool;
cleanup_context: Context;

observe_dispose_unit :: (unit: CXTranslationUnit) #c_call {
    push_context cleanup_context {
        assert(unit == expected_unit && !disposed_unit && !disposed_index);
        disposed_unit = true;
        real_dispose_unit(unit);
    }
}

observe_dispose_index :: (index: CXIndex) #c_call {
    push_context cleanup_context {
        assert(index == expected_index && !disposed_index);
        assert(!expected_unit || disposed_unit);
        disposed_index = true;
        real_dispose_index(index);
    }
}

test_public_startup_first_allocation_failure :: () {
    options: Generate_Bindings_Options;
    options.visitor = record_constructed;
    heap: Fault_Heap;
    heap.backing = context.allocator;
    heap.fail_at = 1;
    defer release_caller_heap(*heap);
    seen_record = false;
    seen_enum = false;
    seen_function = false;
    seen_macro = false;
    sentinel: Generator;
    push_context context {
        context.allocator = .{fault_allocator, *heap};
        context.generator = *sentinel;
        context.logger = record_error;
        context.logger_data = *heap;
        output, ok := generate_bindings(options, log_results = false);
        assert(!ok && heap.failures == 1 && heap.errors == 1);
        assert(heap.attempts == 1);
        assert(context.generator == *sentinel);
        assert(builder_string_length(*output) == 0);
        assert(!seen_record && !seen_enum && !seen_function && !seen_macro);
        free_buffers(*output);
        assert(!heap.wrong_free);
    }
}

main :: () {
    test_canonical_new_failure_and_success();
    test_comment_transfer();
    test_draft_literal_transfer(false);
    test_draft_literal_transfer(true);
    test_public_startup_first_allocation_failure();
    test_source_input_reuses_its_immutable_demand();
    test_source_policy_orders_constructed_and_multiple_pragmas();
    test_pointer_allocation_and_append();
    test_authored_jai_integer_atoms();
    test_callback_raw_value_cannot_exceed_owned_storage();
    test_library_construction();
    test_reached_constructors();
    print("constructor allocation controls passed\n");
}
