#import "Basic";

#scope_file;
Compiler :: #import "Compiler";

#scope_export;

Print_Vars_Config :: struct {
    control_flags: enum_flags u32 {
        PRINT_NAME :: 1;
        PRINT_VALUE :: 2;
        PRINT_TYPE :: 4;
    } = .PRINT_NAME | .PRINT_VALUE | .PRINT_TYPE;
    before_name := "";
    after_name := " = ";
    before_value := "";
    after_value := " (";
    before_type := "";
    after_type := ")";
    line_separator := "\n";
    name_indentation: Indentation = .LEFT_JUSTIFIED;
    value_indentation: Indentation = .LEFT_JUSTIFIED;

    Indentation :: enum u8 {
        NONE :: 0;
        LEFT_JUSTIFIED :: 1;
        RIGHT_JUSTIFIED :: 2;
    }
}

print_vars :: ($args: ..Code) #expand {
    output: String_Builder;
    output.allocator = context.allocator;
    defer free_buffers(*output);

    #if args.count > 0 prepare_rows(*output, Print_Vars_Config.{}, args);
    if output.failed return;
    // Empty packs still print this LF.
    append(*output, #char "\n");
    if !output.failed write_builder(*output);
}

print_vars_helper :: (builder: *String_Builder, config: Print_Vars_Config,
                      $args: []Code) #expand {
    output: String_Builder;
    output.allocator = context.allocator;
    defer free_buffers(*output);

    #if args.count > 0 prepare_rows(*output, config, args);
    if output.failed {
        // Failure policy: retain completed effects, but do not append
        // a table when its private preparation could not finish.
        builder.failed = true;
        return;
    }
    if !builder.failed append(builder, *output);
}

#scope_file;

prepare_rows :: (output: *String_Builder, config: Print_Vars_Config,
                 $args: []Code) #expand {
    N :: args.count;
    backing_owner := context.allocator;
    output.allocator = backing_owner;

    // The label comes from the same captured Code that supplies the value.
    labels: [N]string;

    values: [N]string;
    types: [N]Type;
    scratch: String_Builder;
    scratch.allocator = backing_owner;
    defer {
        free_buffers(*scratch);
        index := 0;
        while index < N {
            if values[index].data free(values[index], backing_owner);
            index += 1;
        }
    }

    // Each actual is evaluated and formatted before the later width
    // and flag-gated row pass, including calls whose flags are zero.
    #insert #run prepare_values_source(args.count);

    if output.failed return;
    // empty-pack behavior: this helper emits no rows; print_vars adds
    // its separate final LF.
    name_width: s64 = 0;
    value_width: s64 = 0;
    index := 0;
    while index < N {
        if labels[index].count > name_width name_width = labels[index].count;
        if values[index].count > value_width value_width = values[index].count;
        index += 1;
    }

    index = 0;
    while index < N {
        print_vars_row(output, config, labels[index], values[index], types[index],
                       name_width, value_width);
        if output.failed return;
        index += 1;
    }
}

print_vars_label :: (args: []Code, index: int) -> string {
    arg := args[index];
    return Compiler.code_to_string(arg);
}

prepare_values_source :: (count: int) -> string {
    generated: String_Builder;
    index := 0;
    while index < count {
        print_to_builder(*generated,
            "if !output.failed {\n"
            "    labels[%1] = #run print_vars_label(args, %1);\n"
            "    value_%1 := #insert args[%1];\n"
            "    types[%1] = type_of(value_%1);\n"
            "    if print_to_builder(*scratch, \"\%\", value_%1) && !scratch.failed {\n"
            "        required_%1 := builder_string_length(*scratch);\n"
            "        values[%1] = builder_to_string(*scratch,, allocator = backing_owner);\n"
            "        if required_%1 > 0 && values[%1].data == null output.failed = true;\n"
            "    } else output.failed = true;\n"
            "}\n",
            index);
        index += 1;
    }
    return builder_to_string(*generated);
}

print_vars_row :: (output: *String_Builder, config: Print_Vars_Config,
                   name, value: string, value_type: Type,
                   name_width, value_width: s64) {
    if config.control_flags & .PRINT_NAME {
        append(output, config.before_name);
        append_indented(output, name, name_width, config.name_indentation);
        append(output, config.after_name);
    }
    if config.control_flags & .PRINT_VALUE {
        append(output, config.before_value);
        append_indented(output, value, value_width, config.value_indentation);
        append(output, config.after_value);
    }
    if config.control_flags & .PRINT_TYPE {
        print_to_builder(output, "%1%2%3",
                         config.before_type, value_type, config.after_type);
    }
    // Unknown flag bits select no fields, but every row keeps its separator.
    append(output, config.line_separator);
}

// Only the three declared indentation values add padding; unknown
// values behave like NONE.
append_indented :: (builder: *String_Builder, value: string, width: s64,
                    indentation: Print_Vars_Config.Indentation) {
    padding := width - value.count;
    if padding > 0 && indentation == .RIGHT_JUSTIFIED {
        for 0..padding-1 append(builder, #char " ");
    }
    append(builder, value);
    if padding > 0 && indentation == .LEFT_JUSTIFIED {
        for 0..padding-1 append(builder, #char " ");
    }
}
