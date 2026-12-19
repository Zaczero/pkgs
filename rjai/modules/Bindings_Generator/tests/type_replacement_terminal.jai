#import "Basic";
#import "Bindings_Generator";

Type_Replacement_Terminal_Receipt :: struct {
    address: *void;
    live: bool;
}

Type_Replacement_Terminal_Control :: struct {
    backing:                Allocator;
    ambient_after_callback: Allocator;
    selected:               *Declaration;
    original_type:          *CType;
    original_flags:         Declaration_Flags;
    attempts:               s64;
    fail_at:                s64;
    allocations:            [8] Type_Replacement_Terminal_Receipt;
    allocation_count:       s64;
    live_allocations:       s64;
    change_context_allocator: bool;
    cleanup_reported:       bool;
    wrong_free:             bool;
}

type_replacement_terminal_allocator :: (
    mode: Allocator_Mode,
    size: s64,
    old_size: s64,
    old_memory: *void,
    data: *void
) -> *void {
    control := cast(*Type_Replacement_Terminal_Control) data;
    if mode == .ALLOCATE {
        control.attempts += 1;
        if control.change_context_allocator {
            context.allocator = control.ambient_after_callback;
        }
        if control.attempts == control.fail_at {
            if control.selected.type == control.original_type
                && control.selected.decl_flags == control.original_flags
            {
                write_string("replacement original declaration observed before partial refusal\n", to_standard_error = true);
            } else {
                write_string("replacement declaration changed before refusal\n", to_standard_error = true);
            }
            return null;
        }
        memory := control.backing.proc(mode, size, old_size, old_memory, control.backing.data);
        if !memory return null;
        if control.allocation_count >= control.allocations.count {
            control.backing.proc(.FREE, 0, 0, memory, control.backing.data);
            return null;
        }
        control.allocations[control.allocation_count] = .{address = memory, live = true};
        control.allocation_count += 1;
        control.live_allocations += 1;
        return memory;
    }
    if mode == .FREE {
        for *control.allocations {
            if it.live && it.address == old_memory {
                it.live = false;
                control.live_allocations -= 1;
                memory := control.backing.proc(mode, size, old_size, old_memory, control.backing.data);
                if control.live_allocations == 0 && !control.cleanup_reported {
                    control.cleanup_reported = true;
                    write_string("replacement allocations released through the owner\n", to_standard_error = true);
                }
                return memory;
            }
        }
        control.wrong_free = true;
        write_string("replacement cleanup used the wrong allocator\n", to_standard_error = true);
        return null;
    }
    return control.backing.proc(mode, size, old_size, old_memory, control.backing.data);
}

type_replacement_terminal_logger :: (message: string, data: *void, info: Log_Info) {
    allocation := alloc(1);
    if allocation free(allocation);
    write_string("replacement error logger called\n", to_standard_error = true);
}

main :: () {
    arguments := get_command_line_arguments();
    if !arguments.count exit(2);
    mode := arguments[arguments.count-1];

    backing: CType;
    backing.size = 4;
    backing.alignment = 4;
    backing.number_flags = ._32BIT;

    enum_decl: Enum;
    enum_decl.kind = .ENUM;
    enum_decl.name = "Replacement_Mode";
    enum_decl.type = *backing;

    generator: Generator;
    generator.global_scope.members.allocator = context.allocator;
    array_add(*generator.global_scope.members, cast(*Declaration) *enum_decl);
    context.generator = *generator;

    leaf: CType;
    leaf.size = 4;
    leaf.alignment = 4;
    leaf.number_flags = ._32BIT;
    array: CType;
    array.array_element_type = *leaf;
    array.array_num_elements = 3;
    array.size = 12;
    array.alignment = 4;
    pointer: CType;
    pointer.pointer_to = *array;
    pointer.size = 8;
    pointer.alignment = 8;
    selected: Declaration;
    selected.type = *pointer;
    selected.decl_flags = .OMIT_FROM_OUTPUT;

    control: Type_Replacement_Terminal_Control;
    control.backing = context.allocator;
    control.ambient_after_callback = context.default_allocator;
    control.selected = *selected;
    control.original_type = selected.type;
    control.original_flags = selected.decl_flags;
    control.fail_at = 4;
    control.change_context_allocator = true;
    context.allocator = .{type_replacement_terminal_allocator, *control};
    context.logger = type_replacement_terminal_logger;
    context.logger_data = null;

    if mode == "missing-generator" {
        context.generator = null;
        change_type_to_enum(*selected, "Replacement_Mode");
    } else if mode == "name-refusal" {
        change_type_to_enum(*selected, "Replacement_Mode");
    } else if mode == "pointer-refusal" {
        change_type_to_enum(*selected, *enum_decl);
    } else {
        exit(2);
    }

    write_string("replacement unexpectedly succeeded\n");
    exit(0);
}
