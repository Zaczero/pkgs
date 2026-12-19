#scope_export;

#import "Basic";
#import "String";

Argument_Flags :: enum_flags u32 {
    SHOW_HELP_ON_ERROR     :: 0x1;
    ALIGN_HELP             :: 0x2;
    FREE_ARGUMENTS_ALLOWED :: 0x4;
}

Default_Argument_Flags :: Argument_Flags.ALIGN_HELP
    | Argument_Flags.FREE_ARGUMENTS_ALLOWED;

#scope_module

Command_Line_Presence :: struct($T: Type)
#modify {
    return command_line_validate_options(T);
}
{
    #insert -> string {
        info := cast(*Type_Info_Struct) type_info(T);
        builder: String_Builder;
        for member: info.members {
            if member.flags & .CONSTANT continue;
            print(*builder, "%: bool;\n", member.name);
        }
        return builder_to_string(*builder);
    }
}

Command_Line_Owned_String :: struct {
    value: string;
    destination_offset: s64;
}

Command_Line_Parse_Outcome :: enum {
    SUCCESS;
    FAILURE;
    HELP;
}

command_line_validate_options :: ($T: Type) -> bool, string #no_context {
    info := type_info(T);
    if info.type != .STRUCT {
        return false, "Command_Line options must be a struct";
    }

    struct_info := cast(*Type_Info_Struct) info;
    if struct_info.status_flags & .INCOMPLETE {
        return false, "Command_Line options struct must be complete";
    }
    if struct_info.textual_flags & .UNION {
        return false, "Command_Line options cannot be a union";
    }

    for member_index: 0..struct_info.members.count-1 {
        member := struct_info.members[member_index];
        if member.flags & .CONSTANT continue;

        if command_line_equal_nocase_no_context(member.name, "help") {
            return false, "Command_Line option name 'help' is reserved";
        }

        member_type := member.type;
        if member_type == null {
            return false, "Command_Line option member has no type information";
        }
        if member_type.type == .INTEGER {
            if member_type.runtime_size != 1 && member_type.runtime_size != 2
                && member_type.runtime_size != 4 && member_type.runtime_size != 8
            {
                return false, "Command_Line integer options must be 8, 16, 32, or 64 bits";
            }
        } else if member_type.type == .FLOAT {
            if member_type.runtime_size != 4 && member_type.runtime_size != 8 {
                return false, "Command_Line float options must be float32 or float64";
            }
        } else if member_type.type == .ENUM {
            enum_info := cast(*Type_Info_Enum) member_type;
            enum_size := enum_info.internal_type.runtime_size;
            if enum_size != 1 && enum_size != 2 && enum_size != 4 && enum_size != 8 {
                return false, "Command_Line enum options must use an 8, 16, 32, or 64 bit integer type";
            }
        } else if member_type.type != .BOOL && member_type.type != .STRING {
            return false, "Command_Line options support only bool, string, integer, float, and enum fields";
        }

        for other_index: member_index+1..struct_info.members.count-1 {
            other := struct_info.members[other_index];
            if other.flags & .CONSTANT continue;
            if other.name == member.name {
                return false, "Command_Line option names must be unique";
            }
            // Every supplied option owns its field independently. Aliased
            // storage could invalidate an earlier option's string ownership.
            if other.type != null && member.offset_in_bytes < other.offset_in_bytes + other.type.runtime_size
               && other.offset_in_bytes < member.offset_in_bytes + member_type.runtime_size {
                return false, "Command_Line option fields must not overlap";
            }
        }
    }

    return true, "";
}

command_line_equal_nocase_no_context :: (a: string, b: string) -> bool #no_context {
    if a.count != b.count return false;
    for index: 0..a.count-1 {
        left := cast(int) a[index];
        right := cast(int) b[index];
        if left >= 65 && left <= 90 left += 32;
        if right >= 65 && right <= 90 right += 32;
        if left != right return false;
    }
    return true;
}

Default_Help_Triggers :: string.["help", "HELP", "?"];

#scope_export

parse_arguments :: ($T: Type, flags: Argument_Flags = Default_Argument_Flags)
    -> success: bool, result: T, is_set: Command_Line_Presence(T), free_arguments: [..] string
{
    allocator := context.allocator;
    arguments, arguments_acquired := command_line_copy_process_arguments(allocator);
    outcome, result, is_set, free_arguments, defaults :=
        command_line_parse(T, flags, arguments, allocator, arguments_acquired);
    free(arguments.data, allocator);

    if outcome == .HELP {
        command_line_render_help(
            T, flags, .[], *defaults, command_line_presence_info(T),
            to_standard_error = false
        );
        exit(0);
    }
    return outcome == .SUCCESS, result, is_set, free_arguments;
}

parse_arguments :: ($T: Type, flags: Argument_Flags = Default_Argument_Flags, args: [] string)
    -> success: bool, result: T, is_set: Command_Line_Presence(T), free_arguments: [..] string
{
    allocator := context.allocator;
    outcome, result, is_set, free_arguments, defaults :=
        command_line_parse(T, flags, args, allocator);

    if outcome == .HELP {
        command_line_render_help(
            T, flags, .[], *defaults, command_line_presence_info(T),
            to_standard_error = false
        );
        exit(0);
    }
    return outcome == .SUCCESS, result, is_set, free_arguments;
}

// help_triggers lists bare names to advertise, not parser settings. Pass an
// empty list to omit the built-in row. Both lists are borrowed for this call.
show_help :: (
    $T: Type, flags: Argument_Flags, extra_help: [] string = .[],
    help_triggers: [] string = Default_Help_Triggers
) {
    presence_info := command_line_presence_info(T);
    defaults: T;
    command_line_render_help(
        T, flags, extra_help, *defaults, presence_info, to_standard_error = false,
        help_triggers = help_triggers
    );
}

#scope_module

command_line_presence_info :: ($T: Type) -> *Type_Info_Struct {
    return cast(*Type_Info_Struct) type_info(Command_Line_Presence(T));
}

command_line_copy_process_arguments :: (allocator: Allocator) -> [] string, bool {
    args := __process_arguments();
    if args.count <= 1 return .[], true;
    if args.data == null return .[], false;

    result := NewArray(args.count - 1, string, initialized = false, allocator = allocator);
    if result.data == null return .[], false;

    for index: 0..result.count-1 result[index] = to_string(args[index + 1]);
    return result, true;
}

command_line_parse :: (
    $T: Type,
    flags: Argument_Flags,
    arguments: [] string,
    allocator: Allocator,
    arguments_acquired: bool = true
) -> Command_Line_Parse_Outcome, T, Command_Line_Presence(T), [..] string, T
{
    result: T;
    defaults := result;
    is_set: Command_Line_Presence(T);
    memset(*is_set, 0, size_of(type_of(is_set)));
    info := cast(*Type_Info_Struct) type_info(T);
    presence_info := command_line_presence_info(T);

    free_arguments: [..] string;
    free_arguments.allocator = allocator;
    owned_strings: [..] Command_Line_Owned_String;
    owned_strings.allocator = allocator;

    parse_outcome := Command_Line_Parse_Outcome.SUCCESS;
    parse_options := true;
    argument_index: s64 = 0;

    // Each owned-string record and positional result consumes an input token.
    if !arguments_acquired {
        log_error("Command_Line: could not acquire process arguments");
        parse_outcome = .FAILURE;
    }

    while parse_outcome == .SUCCESS && argument_index < arguments.count {
        argument := arguments[argument_index];

        if parse_options && argument == "--" {
            parse_options = false;
            argument_index += 1;
            continue;
        }

        if parse_options && command_line_is_help(argument) {
            parse_outcome = .HELP;
            break;
        }

        if !parse_options || argument.count == 0
            || argument[0] != #char "-" || argument == "-"
        {
            if !(flags & .FREE_ARGUMENTS_ALLOWED) {
                log_error("Command_Line: positional argument '%' is not allowed", argument);
                parse_outcome = .FAILURE;
                break;
            }

            if !command_line_prepare_array(
                *free_arguments, arguments.count, allocator
            ) {
                log_error("Command_Line: could not register positional argument '%'", argument);
                parse_outcome = .FAILURE;
                break;
            }

            copied := copy_string(argument, allocator);
            if argument.count > 0 && (copied.data == null || copied.count != argument.count) {
                log_error("Command_Line: could not allocate positional argument '%'", argument);
                parse_outcome = .FAILURE;
                break;
            }

            if copied.data != null {
                if !command_line_prepare_array(
                    *owned_strings, arguments.count, allocator
                ) {
                    free(copied, allocator);
                    log_error("Command_Line: could not register positional argument '%'", argument);
                    parse_outcome = .FAILURE;
                    break;
                }
                assert(owned_strings.count < owned_strings.allocated);
                owned_strings.data[owned_strings.count] =
                    .{value = copied, destination_offset = -1};
                owned_strings.count += 1;
            }

            assert(free_arguments.count < free_arguments.allocated);
            free_arguments.data[free_arguments.count] = copied;
            free_arguments.count += 1;
            argument_index += 1;
            continue;
        }

        option := argument;
        option.data += 1;
        option.count -= 1;
        if option.count > 0 && option[0] == #char "-" {
            option.data += 1;
            option.count -= 1;
        }
        if option.count == 0 {
            log_error("Command_Line: malformed option '%': option name is empty", argument);
            parse_outcome = .FAILURE;
            break;
        }

        value: string;
        has_inline_value := false;
        equals_index: s64 = -1;
        for i: 0..option.count-1 {
            if option[i] == #char "=" {
                equals_index = i;
                break;
            }
        }

        option_name := option;
        if equals_index >= 0 {
            option_name.count = equals_index;
            value = option;
            value.data += equals_index + 1;
            value.count -= equals_index + 1;
            has_inline_value = true;
        }
        if option_name.count == 0 {
            log_error("Command_Line: malformed option '%': option name is empty", argument);
            parse_outcome = .FAILURE;
            break;
        }

        member: *Type_Info_Struct_Member;
        for *info.members {
            if it.name == option_name && !(it.flags & .CONSTANT) {
                member = it;
                break;
            }
        }
        if member == null {
            log_error("Command_Line: unknown option '%'", argument);
            parse_outcome = .FAILURE;
            break;
        }

        member_type := member.type;
        destination := cast(*u8) *result + member.offset_in_bytes;
        needs_value_parse := false;
        if member_type.type == .BOOL {
            if has_inline_value {
                needs_value_parse = true;
            } else if argument_index + 1 < arguments.count
                && command_line_is_boolean(arguments[argument_index + 1])
            {
                argument_index += 1;
                value = arguments[argument_index];
                needs_value_parse = true;
            } else {
                bool_destination := cast(*bool) destination;
                bool_destination.* = true;
            }
        } else {
            if !has_inline_value {
                if argument_index + 1 >= arguments.count {
                    log_error("Command_Line: option '%' is missing a value", option_name);
                    parse_outcome = .FAILURE;
                    break;
                }
                argument_index += 1;
                value = arguments[argument_index];
            }
            needs_value_parse = true;
        }

        if needs_value_parse {
            value_success := true;
            if member_type.type == .STRING {
                copied := copy_string(value, allocator);
                if value.count > 0 && (copied.data == null || copied.count != value.count) {
                    value_success = false;
                } else if !command_line_set_owned_string(
                    *owned_strings, member.offset_in_bytes, copied,
                    arguments.count, allocator
                ) {
                    if copied.data != null free(copied, allocator);
                    value_success = false;
                } else {
                    string_destination := cast(*string) destination;
                    string_destination.* = copied;
                }
            } else {
                value_success = command_line_parse_value(destination, member_type, value);
            }

            if !value_success {
                if member_type.type == .STRING {
                    log_error("Command_Line: could not allocate value for option '%'", option_name);
                } else {
                    log_error("Command_Line: invalid value '%' for option '%'", value, option_name);
                }
                parse_outcome = .FAILURE;
                break;
            }
        }

        presence_member, presence_offset := get_field(presence_info, member.name);
        assert(presence_member != null);
        presence_destination := cast(*bool) (cast(*u8) *is_set + presence_offset);
        presence_destination.* = true;
        argument_index += 1;
    }

    if parse_outcome == .FAILURE {
        command_line_release_owned(owned_strings, allocator);
        array_free(free_arguments);
        free_arguments = .{};
        memset(*result, 0, size_of(T));
        memset(*is_set, 0, size_of(type_of(is_set)));
        if flags & .SHOW_HELP_ON_ERROR {
            command_line_render_help(
                T, flags, .[], *defaults, presence_info, to_standard_error = true
            );
        }
        return .FAILURE, result, is_set, free_arguments, defaults;
    }

    if parse_outcome == .HELP {
        command_line_release_owned(owned_strings, allocator);
        array_free(free_arguments);
        free_arguments = .{};
        memset(*result, 0, size_of(T));
        memset(*is_set, 0, size_of(type_of(is_set)));
        return .HELP, result, is_set, free_arguments, defaults;
    }

    array_free(owned_strings);
    return .SUCCESS, result, is_set, free_arguments, defaults;
}

command_line_is_help :: (argument: string) -> bool {
    option := argument;
    if option.count == 0 || option[0] != #char "-" return false;
    option.data += 1;
    option.count -= 1;
    if option.count > 0 && option[0] == #char "-" {
        option.data += 1;
        option.count -= 1;
    }
    return equal_nocase(option, "help") || option == "?";
}

command_line_is_boolean :: (value: string) -> bool {
    return equal_nocase(value, "true") || equal_nocase(value, "false")
        || equal_nocase(value, "yes") || equal_nocase(value, "no")
        || value == "1" || value == "0";
}

command_line_set_owned_string :: (
    owned_strings: *[..] Command_Line_Owned_String,
    destination_offset: s64,
    copied: string,
    maximum_items: s64,
    allocator: Allocator
) -> bool {
    if owned_strings.count > 0 {
        for owned_index: 0..owned_strings.count-1 {
            if owned_strings.data[owned_index].destination_offset == destination_offset {
                old := owned_strings.data[owned_index].value;
                if old.data != null free(old, allocator);
                if copied.data != null {
                    owned_strings.data[owned_index].value = copied;
                } else {
                    index: s64 = owned_index;
                    while index + 1 < owned_strings.count {
                        owned_strings.data[index] = owned_strings.data[index + 1];
                        index += 1;
                    }
                    owned_strings.count -= 1;
                }
                return true;
            }
        }
    }

    if copied.data == null return true;
    if !command_line_prepare_array(owned_strings, maximum_items, allocator) return false;
    assert(owned_strings.count < owned_strings.allocated);
    owned_strings.data[owned_strings.count] =
        .{value = copied, destination_offset = destination_offset};
    owned_strings.count += 1;
    return true;
}

command_line_prepare_array :: (array: *[..]$T, capacity: s64, allocator: Allocator) -> bool {
    if array.data != null return true;
    if capacity <= 0 return false;

    storage := NewArray(capacity, T, initialized = false, allocator = allocator);
    if storage.data == null return false;
    array.data = storage.data;
    array.allocated = storage.count;
    array.allocator = allocator;
    return true;
}

command_line_release_owned :: (owned_strings: [..] Command_Line_Owned_String, allocator: Allocator) {
    for owned_strings {
        if it.value.data != null free(it.value, allocator);
    }
    array_free(owned_strings);
}

command_line_parse_value :: (destination: *u8, info: *Type_Info, value: string) -> bool {
    if info == null return false;
    if info.type == {
        case .BOOL;
            bool_value := cast(*bool) destination;
            if equal_nocase(value, "true") || equal_nocase(value, "yes") || value == "1" {
                bool_value.* = true;
                return true;
            }
            if equal_nocase(value, "false") || equal_nocase(value, "no") || value == "0" {
                bool_value.* = false;
                return true;
            }
            return false;

        case .INTEGER;
            integer_info := cast(*Type_Info_Integer) info;
            if integer_info.signed {
                parsed, valid := command_line_parse_signed(value);
                if !valid return false;
                return command_line_store_signed(destination, integer_info.runtime_size, parsed);
            }
            parsed, valid := command_line_parse_unsigned(value);
            if !valid return false;
            return command_line_store_unsigned(destination, integer_info.runtime_size, parsed);

        case .FLOAT;
            parsed, valid := String.string_to_float64_strict(value);
            if !valid return false;
            if info.runtime_size == 4 {
                narrowed := cast(float32) parsed;
                if narrowed > FLOAT32_MAX || narrowed < -FLOAT32_MAX return false;
                float_destination := cast(*float32) destination;
                float_destination.* = narrowed;
            } else {
                float_destination := cast(*float64) destination;
                float_destination.* = parsed;
            }
            return true;

        case .ENUM;
            enum_info := cast(*Type_Info_Enum) info;
            for enum_name: enum_info.names {
                if enum_name != "_" && equal_nocase(enum_name, value) {
                    enum_value := enum_info.values[it_index];
                    internal_info := cast(*Type_Info_Integer) enum_info.internal_type;
                    if internal_info.signed {
                        return command_line_store_signed(
                            destination, internal_info.runtime_size, enum_value
                        );
                    }
                    return command_line_store_unsigned(
                        destination, internal_info.runtime_size, cast,no_check(u64) enum_value
                    );
                }
            }
            return false;
    }
    return false;
}

command_line_parse_unsigned :: (value: string) -> u64, bool {
    if value.count == 0 return 0, false;
    index: s64 = 0;
    if value[0] == #char "+" index = 1;
    if index == value.count return 0, false;

    result: u64;
    while index < value.count {
        digit_as_int := cast(int) value[index] - 48;
        if digit_as_int < 0 || digit_as_int > 9 return 0, false;
        digit := cast(u64) digit_as_int;
        if result > (18446744073709551615 - digit) / 10 return 0, false;
        result = result * 10 + digit;
        index += 1;
    }
    return result, true;
}

command_line_parse_signed :: (value: string) -> s64, bool {
    if value.count == 0 return 0, false;
    index: s64 = 0;
    negative := false;
    if value[0] == #char "-" {
        negative = true;
        index = 1;
    } else if value[0] == #char "+" {
        index = 1;
    }
    if index == value.count return 0, false;

    result: u64;
    while index < value.count {
        digit_as_int := cast(int) value[index] - 48;
        if digit_as_int < 0 || digit_as_int > 9 return 0, false;
        digit := cast(u64) digit_as_int;
        if result > (9223372036854775808 - digit) / 10 return 0, false;
        result = result * 10 + digit;
        index += 1;
    }

    if negative {
        if result > 9223372036854775808 return 0, false;
        if result == 9223372036854775808 return -9223372036854775808, true;
        return -cast(s64) result, true;
    }
    if result > 9223372036854775807 return 0, false;
    return cast(s64) result, true;
}

command_line_store_signed :: (destination: *u8, size: s64, value: s64) -> bool {
    low: s64;
    high: s64;
    if size == 1 {
        low = -128;
        high = 127;
    } else if size == 2 {
        low = -32768;
        high = 32767;
    } else if size == 4 {
        low = -2147483648;
        high = 2147483647;
    } else {
        low = -9223372036854775808;
        high = 9223372036854775807;
    }
    if value < low || value > high return false;

    if size == 1 {
        typed_destination := cast(*s8) destination;
        typed_destination.* = cast(s8) value;
    } else if size == 2 {
        typed_destination := cast(*s16) destination;
        typed_destination.* = cast(s16) value;
    } else if size == 4 {
        typed_destination := cast(*s32) destination;
        typed_destination.* = cast(s32) value;
    } else {
        typed_destination := cast(*s64) destination;
        typed_destination.* = value;
    }
    return true;
}

command_line_store_unsigned :: (destination: *u8, size: s64, value: u64) -> bool {
    high: u64;
    if size == 1 {
        high = 255;
    } else if size == 2 {
        high = 65535;
    } else if size == 4 {
        high = 4294967295;
    } else {
        high = 18446744073709551615;
    }
    if value > high return false;

    if size == 1 {
        typed_destination := cast(*u8) destination;
        typed_destination.* = cast(u8) value;
    } else if size == 2 {
        typed_destination := cast(*u16) destination;
        typed_destination.* = cast(u16) value;
    } else if size == 4 {
        typed_destination := cast(*u32) destination;
        typed_destination.* = cast(u32) value;
    } else {
        typed_destination := cast(*u64) destination;
        typed_destination.* = value;
    }
    return true;
}

command_line_render_help :: (
    $T: Type,
    flags: Argument_Flags,
    extra_help: [] string,
    defaults: *T,
    presence_info: *Type_Info_Struct,
    to_standard_error: bool,
    help_triggers: [] string = Default_Help_Triggers
) {
    info := cast(*Type_Info_Struct) type_info(T);
    allocator := context.allocator;
    builder: String_Builder;
    builder.allocator = allocator;
    init_string_builder(*builder);

    for paragraph: extra_help {
        append(*builder, paragraph);
        if paragraph.count == 0 || paragraph[paragraph.count - 1] != #char "\n" {
            append(*builder, #char "\n");
        }
    }

    before_triggers := builder_string_length(*builder);
    for trigger, index: help_triggers {
        if index > 0 append(*builder, ", ");
        append(*builder, "--");
        append(*builder, trigger);
    }
    trigger_width := builder_string_length(*builder) - before_triggers;
    longest_option := trigger_width;
    for presence_member: presence_info.members {
        member, _ := get_field(info, presence_member.name);
        usage_length := command_line_help_usage_length(member.name, member.type);
        if usage_length > longest_option longest_option = usage_length;
    }

    if help_triggers.count > 0 {
        command_line_append_help_gap(*builder, flags, longest_option, trigger_width);
        append(*builder, "Show this help and exit successfully\n");
    }
    for presence_member: presence_info.members {
        member, _ := get_field(info, presence_member.name);
        append(*builder, "--");
        append(*builder, member.name);
        if member.type.type == .BOOL {
            append(*builder, " [=bool]");
        } else {
            append(*builder, " <");
            append(*builder, command_line_option_type_name(member.type));
            append(*builder, ">");
        }
        width := command_line_help_usage_length(member.name, member.type);
        command_line_append_help_gap(*builder, flags, longest_option, width);
        append(*builder, "[");
        command_line_append_default(*builder, member.type, cast(*u8) defaults + member.offset_in_bytes);
        append(*builder, "] ");
        description := command_line_member_description(member);
        if description append(*builder, description);
        append(*builder, #char "\n");
    }

    if builder.failed {
        free_buffers(*builder);
        write_string("Command_Line: unable to allocate help output\n", to_standard_error = true);
        return;
    }

    write_builder(*builder, do_reset = false, to_standard_error = to_standard_error);
    free_buffers(*builder);
}

command_line_help_usage_length :: (name: string, info: *Type_Info) -> s64 {
    result := 2 + name.count;
    if info.type == .BOOL {
        result += 8; // " [=bool]"
    } else {
        type_name := command_line_option_type_name(info);
        result += 3 + type_name.count; // " <type>"
    }
    return result;
}

command_line_append_help_gap :: (
    builder: *String_Builder, flags: Argument_Flags, longest_option: s64, width: s64
) {
    padding := ifx flags & .ALIGN_HELP then longest_option - width + 2 else 2;
    command_line_append_padding(builder, padding);
}

command_line_append_default :: (builder: *String_Builder, info: *Type_Info, value: *u8) {
    if info.type == .BOOL {
        print(builder, "default=%", (cast(*bool) value).*);
    } else if info.type == .STRING {
        print(builder, "default=\"%\"", (cast(*string) value).*);
    } else if info.type == .INTEGER {
        integer_info := cast(*Type_Info_Integer) info;
        if integer_info.signed {
            if info.runtime_size == 1 {
                print(builder, "default=%", cast(s64) (cast(*s8) value).*);
            } else if info.runtime_size == 2 {
                print(builder, "default=%", cast(s64) (cast(*s16) value).*);
            } else if info.runtime_size == 4 {
                print(builder, "default=%", cast(s64) (cast(*s32) value).*);
            } else {
                print(builder, "default=%", (cast(*s64) value).*);
            }
        } else {
            if info.runtime_size == 1 {
                print(builder, "default=%", cast(u64) (cast(*u8) value).*);
            } else if info.runtime_size == 2 {
                print(builder, "default=%", cast(u64) (cast(*u16) value).*);
            } else if info.runtime_size == 4 {
                print(builder, "default=%", cast(u64) (cast(*u32) value).*);
            } else {
                print(builder, "default=%", (cast(*u64) value).*);
            }
        }
    } else if info.type == .FLOAT {
        if info.runtime_size == 4 {
            print(builder, "default=%", (cast(*float32) value).*);
        } else {
            print(builder, "default=%", (cast(*float64) value).*);
        }
    } else if info.type == .ENUM {
        enum_info := cast(*Type_Info_Enum) info;
        enum_value := command_line_read_enum_value(enum_info, value);
        enum_name := command_line_enum_value_name(enum_info, enum_value);
        if enum_name {
            print(builder, "default=%", enum_name);
        } else if enum_info.internal_type.signed {
            print(builder, "default=%", enum_value);
        } else {
            print(builder, "default=%", cast,no_check(u64) enum_value);
        }
    }
}

command_line_option_type_name :: (info: *Type_Info) -> string {
    if info.type == .BOOL return "bool";
    if info.type == .STRING return "string";
    if info.type == .FLOAT {
        if info.runtime_size == 4 return "float32";
        return "float64";
    }
    if info.type == .ENUM {
        enum_info := cast(*Type_Info_Enum) info;
        return enum_info.name;
    }
    if info.type == .INTEGER {
        integer_info := cast(*Type_Info_Integer) info;
        if integer_info.signed {
            if info.runtime_size == 1 return "s8";
            if info.runtime_size == 2 return "s16";
            if info.runtime_size == 4 return "s32";
            return "s64";
        }
        if info.runtime_size == 1 return "u8";
        if info.runtime_size == 2 return "u16";
        if info.runtime_size == 4 return "u32";
        return "u64";
    }
    return "value";
}

command_line_read_enum_value :: (info: *Type_Info_Enum, value: *u8) -> s64 {
    integer_info := info.internal_type;
    if integer_info.signed {
        if integer_info.runtime_size == 1 return cast(s64) (cast(*s8) value).*;
        if integer_info.runtime_size == 2 return cast(s64) (cast(*s16) value).*;
        if integer_info.runtime_size == 4 return cast(s64) (cast(*s32) value).*;
        return (cast(*s64) value).*;
    }
    if integer_info.runtime_size == 1 return cast(s64) (cast(*u8) value).*;
    if integer_info.runtime_size == 2 return cast(s64) (cast(*u16) value).*;
    if integer_info.runtime_size == 4 return cast(s64) (cast(*u32) value).*;
    return cast,no_check(s64) (cast(*u64) value).*;
}

command_line_enum_value_name :: (info: *Type_Info_Enum, value: s64) -> string {
    for candidate: info.values {
        if candidate == value && info.names[it_index] != "_" return info.names[it_index];
    }
    return "";
}

command_line_member_description :: (member: *Type_Info_Struct_Member) -> string {
    for note: member.notes {
        if note.count > 0 && note[0] == #char "?" {
            return slice(note, 1, note.count - 1);
        }
    }
    return "";
}

command_line_append_padding :: (builder: *String_Builder, count: s64) {
    index: s64 = 0;
    while index < count {
        append(builder, #char " ");
        index += 1;
    }
}
